//! `harmion:content` capability provider backed by the node-local
//! `harmion-client` connection and per-instance read/write filters.

use std::collections::{BTreeMap, BTreeSet};

use async_trait::async_trait;
use harmion_client::protocol::batch::{BatchOperation, MAX_BATCH_OPERATIONS, SaveBatch};
use harmion_client::protocol::domain::{Change, ContentId, Field, UpdateId, Value};
use harmion_client::protocol::query::{Condition, QueryCursor};
use harmion_client::protocol::search::SearchCursor;
use harmion_client::protocol::{
    self, Command, EditToken, FieldSelection, MAX_EDIT_TOKEN_BYTES, MAX_ORIGINAL_BYTES,
    MAX_RECORD_BYTES, ReadView, RequestId, SaveRequest,
};
use systemw_runtime::{
    ContentBatchItemResult, ContentBatchOperation, ContentBatchResult, ContentConflictView,
    ContentError, ContentField, ContentFieldValue, ContentProvider, ContentQueryPage,
    ContentReadView, ContentSaveCommand, ContentSaveResult, ContentSearchPage, ContentValue,
};

use crate::condition::decode_condition_json;
use crate::config::HarmionConfig;
use crate::convert::{
    conflict_view_to_dto, field_from_dto, read_view_to_dto, read_view_to_dto_optional,
    save_result_to_dto, search_field_to_domain, search_page_to_dto, value_from_dto,
};
use crate::manager::{HarmionManager, ManagerError};

const MAX_QUERY_PAGES: usize = 64;

/// Per-instance `harmion:content` provider.
#[derive(Clone)]
pub struct HarmionContentProvider {
    manager: HarmionManager,
    config: HarmionConfig,
}

impl HarmionContentProvider {
    /// Creates a provider for one instance's validated configuration.
    pub fn new(manager: HarmionManager, config: HarmionConfig) -> Self {
        Self { manager, config }
    }

    fn filter_condition(&self, condition: &Condition) -> Result<(), ContentError> {
        if self.config.allows_condition(condition) {
            Ok(())
        } else {
            Err(ContentError::Forbidden)
        }
    }

    fn ensure_encoded_size(
        encoded: Result<Vec<u8>, protocol::CodecError>,
    ) -> Result<(), ContentError> {
        let bytes = encoded.map_err(|_| ContentError::InvalidRequest)?;
        if bytes.len() > MAX_RECORD_BYTES {
            Err(ContentError::ResponseTooLarge)
        } else {
            Ok(())
        }
    }

    async fn fetch_read_view(&self, id: ContentId) -> Result<ReadView, ContentError> {
        self.manager
            .run(move |client| async move { client.get_view_read_only(id).await })
            .await
            .map_err(map_manager_error)
    }

    fn check_condition_json(&self, condition_json: &str) -> Result<Condition, ContentError> {
        let condition =
            decode_condition_json(condition_json).map_err(|_| ContentError::InvalidRequest)?;
        self.filter_condition(&condition)?;
        Ok(condition)
    }

    async fn collect_query_pages(
        &self,
        first: QueryFirst,
        limit: u32,
        edit_tokens: bool,
    ) -> Result<ContentQueryPage, ContentError> {
        let mut first = Some(first);
        let mut cursor: Option<QueryCursor> = None;
        let mut collected = Vec::new();
        for _ in 0..MAX_QUERY_PAGES {
            if collected.len() >= limit as usize {
                break;
            }
            let remaining = limit - collected.len() as u32;
            let page = match first.take() {
                Some(QueryFirst::Start(condition)) => {
                    let condition = condition.clone();
                    self.manager
                        .run(move |client| {
                            let condition = condition.clone();
                            async move {
                                if edit_tokens {
                                    client.query_views(condition, remaining).await
                                } else {
                                    client.query_views_read_only(condition, remaining).await
                                }
                            }
                        })
                        .await
                        .map_err(map_manager_error)?
                }
                Some(QueryFirst::Next(next)) => self
                    .manager
                    .run(move |client| async move {
                        if edit_tokens {
                            client.query_views_next(next, remaining).await
                        } else {
                            client.query_views_next_read_only(next, remaining).await
                        }
                    })
                    .await
                    .map_err(map_manager_error)?,
                None => {
                    let next = cursor.ok_or(ContentError::InvalidRequest)?;
                    self.manager
                        .run(move |client| async move {
                            if edit_tokens {
                                client.query_views_next(next, remaining).await
                            } else {
                                client.query_views_next_read_only(next, remaining).await
                            }
                        })
                        .await
                        .map_err(map_manager_error)?
                }
            };
            let raw_len = page.items.len();
            let mut allowed = 0usize;
            for view in page.items {
                if let Some(mut view) = read_view_to_dto_optional(&view, &self.config)? {
                    if !edit_tokens {
                        view.edit_token.clear();
                    }
                    collected.push(view);
                    allowed += 1;
                }
            }
            cursor = page.next;
            if cursor.is_none() || collected.len() >= limit as usize || allowed == raw_len {
                break;
            }
        }
        Ok(ContentQueryPage {
            items: collected,
            next: cursor.map(|cursor| cursor.0.to_vec()),
        })
    }

    async fn item_visible(&self, id: &[u8]) -> Result<bool, ContentError> {
        let id = parse_content_id(id)?;
        let view = match self.fetch_read_view(id).await {
            Ok(view) => view,
            Err(ContentError::NotFound | ContentError::Forbidden) => return Ok(false),
            Err(error) => return Err(error),
        };
        Ok(self.config.allows_read_kinds(&view.content.kinds))
    }

    async fn collect_search_pages(
        &self,
        first: SearchFirst,
        limit: u32,
    ) -> Result<ContentSearchPage, ContentError> {
        let mut first = Some(first);
        let mut cursor: Option<SearchCursor> = None;
        let mut items = Vec::new();
        let mut template_source = None;
        let mut template_coverage = None;
        let mut template_semantic = None;
        let check_kinds = self.config.read_kinds.is_some();
        for _ in 0..MAX_QUERY_PAGES {
            let remaining = limit.saturating_sub(items.len() as u32);
            if remaining == 0 {
                break;
            }
            let page = match first.take() {
                Some(SearchFirst::Start {
                    text,
                    fields,
                    condition,
                }) => {
                    let condition = condition.clone();
                    self.manager
                        .run(move |client| {
                            let text = text.clone();
                            let fields = fields.clone();
                            let condition = condition.clone();
                            async move {
                                client
                                    .search(&text, fields.as_deref(), condition, remaining)
                                    .await
                            }
                        })
                        .await
                        .map_err(map_manager_error)?
                }
                Some(SearchFirst::Next(next)) => self
                    .manager
                    .run(move |client| async move { client.search_next(next, remaining).await })
                    .await
                    .map_err(map_manager_error)?,
                None => {
                    let next = cursor.ok_or(ContentError::InvalidRequest)?;
                    self.manager
                        .run(move |client| async move { client.search_next(next, remaining).await })
                        .await
                        .map_err(map_manager_error)?
                }
            };
            template_source = Some(page.source);
            template_coverage = Some(page.coverage);
            template_semantic = Some(page.semantic);
            let raw_len = page.items.len();
            let mut page_dto = search_page_to_dto(page);
            for item in &mut page_dto.items {
                item.fields.retain(|field| match &field.field {
                    ContentField::Attribute { namespace, .. } => {
                        self.config.allows_read_namespace(namespace)
                    }
                    ContentField::Body | ContentField::Kind(_) => true,
                });
            }
            let mut allowed_count = 0usize;
            let mut kept = Vec::new();
            for item in std::mem::take(&mut page_dto.items) {
                let visible = if check_kinds {
                    self.item_visible(&item.id).await?
                } else {
                    true
                };
                if visible {
                    kept.push(item);
                    allowed_count += 1;
                }
            }
            items.extend(kept);
            cursor = page_dto.next.map(|cursor| {
                let mut bytes = [0u8; 32];
                bytes.copy_from_slice(&cursor);
                SearchCursor(bytes)
            });
            if cursor.is_none() || items.len() >= limit as usize || allowed_count == raw_len {
                break;
            }
        }
        let source = template_source.unwrap_or(protocol::search::SearchSource::Node);
        let coverage = template_coverage.unwrap_or(protocol::search::SearchCoverage::All);
        let semantic =
            template_semantic.unwrap_or(protocol::search::SearchSemanticState::Unavailable);
        let source = search_page_to_dto(protocol::search::SearchPage {
            items: Vec::new(),
            next: None,
            source,
            coverage,
            semantic,
        });
        Ok(ContentSearchPage {
            items,
            next: cursor.map(|cursor| cursor.0.to_vec()),
            source: source.source,
            coverage: source.coverage,
            semantic: source.semantic,
        })
    }

    fn check_write_namespaces(&self, command: &ContentSaveCommand) -> Result<(), ContentError> {
        if self.config.write_namespaces.is_none() {
            return Ok(());
        }
        for field in command_fields(command) {
            if let ContentField::Attribute { namespace, .. } = &field
                && !self.config.allows_write_namespace(namespace)
            {
                return Err(ContentError::Forbidden);
            }
        }
        Ok(())
    }

    async fn check_write(
        &self,
        content_id: ContentId,
        command: &ContentSaveCommand,
    ) -> Result<(), ContentError> {
        self.check_write_namespaces(command)?;
        if self.config.write_kinds.is_none() {
            return Ok(());
        }
        let current = match command {
            ContentSaveCommand::Create(_) => BTreeSet::new(),
            _ => self.fetch_read_view(content_id).await?.content.kinds,
        };
        check_write_kinds(&self.config, &current, command)
    }
}

fn check_write_kinds(
    config: &HarmionConfig,
    current: &BTreeSet<String>,
    command: &ContentSaveCommand,
) -> Result<(), ContentError> {
    // A restricted writer may only mutate Content whose *existing* kind set
    // is writable. Without this check an Edit could strip a read-only kind
    // and add a writable one, modifying Content outside `write_kinds`.
    if !config.allows_write_kinds(current) {
        return Err(ContentError::Forbidden);
    }
    let mut kinds = current.clone();
    match command {
        ContentSaveCommand::Create(fields)
        | ContentSaveCommand::Edit { fields, .. }
        | ContentSaveCommand::Restore { fields, .. } => {
            apply_kind_values(
                &mut kinds,
                fields.iter().map(|entry| (&entry.field, &entry.value)),
            )?;
        }
        ContentSaveCommand::Resolve { changes, .. } => {
            apply_kind_values(
                &mut kinds,
                changes.iter().map(|entry| (&entry.field, &entry.value)),
            )?;
        }
        ContentSaveCommand::Select { selections, .. } => {
            if selections
                .iter()
                .any(|entry| matches!(entry.field, ContentField::Kind(_)))
            {
                return Err(ContentError::Forbidden);
            }
        }
        ContentSaveCommand::RestoreFrom { fields, .. } => {
            if fields
                .iter()
                .any(|entry| matches!(entry.field, ContentField::Kind(_)))
            {
                return Err(ContentError::Forbidden);
            }
        }
        ContentSaveCommand::Delete(_) | ContentSaveCommand::Keep(_) => {}
    }
    if !config.allows_write_kinds(&kinds) {
        return Err(ContentError::Forbidden);
    }
    Ok(())
}

enum QueryFirst {
    Start(Condition),
    Next(QueryCursor),
}

enum SearchFirst {
    Start {
        text: String,
        fields: Option<Vec<protocol::search::SearchField>>,
        condition: Condition,
    },
    Next(SearchCursor),
}

#[async_trait]
impl ContentProvider for HarmionContentProvider {
    async fn get(&self, id: Vec<u8>, edit_tokens: bool) -> Result<ContentReadView, ContentError> {
        let id = parse_content_id(&id)?;
        let view = self
            .manager
            .run(move |client| async move {
                if edit_tokens {
                    client.get_view(id).await
                } else {
                    client.get_view_read_only(id).await
                }
            })
            .await
            .map_err(map_manager_error)?;
        let mut dto = read_view_to_dto(&view, &self.config)?;
        if !edit_tokens {
            dto.edit_token.clear();
        }
        Ok(dto)
    }

    async fn query(
        &self,
        condition_json: String,
        limit: u32,
        edit_tokens: bool,
    ) -> Result<ContentQueryPage, ContentError> {
        validate_limit(limit)?;
        let condition = self.check_condition_json(&condition_json)?;
        Self::ensure_encoded_size(protocol::query::encode_request(
            &protocol::query::QueryRequest::Start {
                condition: condition.clone(),
                limit,
            },
        ))?;
        self.collect_query_pages(QueryFirst::Start(condition), limit, edit_tokens)
            .await
    }

    async fn query_next(
        &self,
        cursor: Vec<u8>,
        limit: u32,
        edit_tokens: bool,
    ) -> Result<ContentQueryPage, ContentError> {
        validate_limit(limit)?;
        let cursor = query_cursor(&cursor)?;
        self.collect_query_pages(QueryFirst::Next(cursor), limit, edit_tokens)
            .await
    }

    async fn search(
        &self,
        text: String,
        fields: Option<Vec<ContentField>>,
        condition_json: String,
        limit: u32,
    ) -> Result<ContentSearchPage, ContentError> {
        validate_limit(limit)?;
        let condition = self.check_condition_json(&condition_json)?;
        let fields = match fields {
            None => None,
            Some(fields) => {
                if fields.is_empty() {
                    return Err(ContentError::InvalidRequest);
                }
                let mut converted = Vec::with_capacity(fields.len());
                for field in &fields {
                    if let ContentField::Attribute { namespace, .. } = field
                        && !self.config.allows_read_namespace(namespace)
                    {
                        return Err(ContentError::Forbidden);
                    }
                    converted.push(search_field_to_domain(field)?);
                }
                Some(converted)
            }
        };
        Self::ensure_encoded_size(protocol::search::encode_request(
            &protocol::search::SearchRequest::Start {
                text: text.clone(),
                fields: fields.clone(),
                condition: condition.clone(),
                limit,
            },
        ))?;
        self.collect_search_pages(
            SearchFirst::Start {
                text,
                fields,
                condition,
            },
            limit,
        )
        .await
    }

    async fn search_next(
        &self,
        cursor: Vec<u8>,
        limit: u32,
    ) -> Result<ContentSearchPage, ContentError> {
        validate_limit(limit)?;
        let cursor = search_cursor(&cursor)?;
        self.collect_search_pages(SearchFirst::Next(cursor), limit)
            .await
    }

    async fn save(
        &self,
        request_id: Vec<u8>,
        content_id: Vec<u8>,
        command: ContentSaveCommand,
    ) -> Result<ContentSaveResult, ContentError> {
        let request_id = parse_request_id(&request_id)?;
        let content_id = parse_content_id(&content_id)?;
        self.check_write(content_id, &command).await?;
        let command = command_to_wire(command)?;
        let request = SaveRequest {
            request_id,
            content_id,
            command,
        };
        Self::ensure_encoded_size(protocol::encode_save_request(&request))?;
        let result = self
            .manager
            .run(move |client| {
                let request = request.clone();
                async move { client.save_result(&request).await }
            })
            .await
            .map_err(map_manager_error)?;
        save_result_to_dto(&result, &self.config)
    }

    async fn save_batch(
        &self,
        request_id: Vec<u8>,
        operations: Vec<ContentBatchOperation>,
    ) -> Result<ContentBatchResult, ContentError> {
        let request_id = parse_request_id(&request_id)?;
        if operations.is_empty() || operations.len() > MAX_BATCH_OPERATIONS {
            return Err(ContentError::InvalidRequest);
        }
        let mut seen = BTreeSet::new();
        let mut wire_operations = Vec::with_capacity(operations.len());
        for operation in operations {
            let content_id = parse_content_id(&operation.content_id)?;
            if !seen.insert(content_id) {
                return Err(ContentError::InvalidRequest);
            }
            if !matches!(
                operation.command,
                ContentSaveCommand::Create(_)
                    | ContentSaveCommand::Edit { .. }
                    | ContentSaveCommand::Delete(_)
            ) {
                return Err(ContentError::InvalidRequest);
            }
            self.check_write(content_id, &operation.command).await?;
            wire_operations.push(BatchOperation {
                content_id,
                command: command_to_wire(operation.command)?,
            });
        }
        let batch = SaveBatch {
            request_id,
            operations: wire_operations,
        };
        Self::ensure_encoded_size(protocol::batch::encode_save_batch(&batch))?;
        let supported = self
            .manager
            .run(|client| async move { client.supports_save_batch().await })
            .await
            .map_err(map_manager_error)?;
        if !supported {
            return Err(ContentError::Unsupported);
        }
        let value = self
            .manager
            .run(move |client| {
                let batch = batch.clone();
                async move { client.save_batch(&batch).await }
            })
            .await
            .map_err(map_manager_error)?;
        parse_batch_receipt(&value, seen.len())
    }

    async fn get_conflicts(
        &self,
        id: Vec<u8>,
        edit_tokens: bool,
    ) -> Result<ContentConflictView, ContentError> {
        let id = parse_content_id(&id)?;
        let conflict = self
            .manager
            .run(move |client| async move { client.conflicts(id).await })
            .await
            .map_err(map_manager_error)?;
        let mut dto = conflict_view_to_dto(&conflict, &self.config)?;
        if !edit_tokens {
            // Harmion always returns edit tokens for conflicts; display-only
            // callers explicitly receive an empty token.
            dto.view.edit_token.clear();
        }
        Ok(dto)
    }

    async fn original_prepare(
        &self,
        content_id: Vec<u8>,
        file_name: String,
        media_type: String,
        bytes: Vec<u8>,
    ) -> Result<Vec<u8>, ContentError> {
        let id = parse_content_id(&content_id)?;
        if self.config.write_kinds.is_some() {
            let kinds = BTreeSet::from(["attachment".to_owned(), "wiki".to_owned()]);
            if !self.config.allows_write_kinds(&kinds) {
                return Err(ContentError::Forbidden);
            }
        }
        if self.config.write_namespaces.is_some()
            && !self.config.allows_write_namespace("attachment")
        {
            return Err(ContentError::Forbidden);
        }
        if file_name.is_empty()
            || file_name.len() > 1024
            || media_type.is_empty()
            || media_type.len() > 128
            || !media_type.starts_with("image/")
            || bytes.len() > MAX_ORIGINAL_BYTES
        {
            return Err(ContentError::InvalidRequest);
        }
        let mut body = Vec::with_capacity(36 + file_name.len() + media_type.len() + bytes.len());
        body.extend_from_slice(&id.0);
        body.extend_from_slice(&(file_name.len() as u16).to_be_bytes());
        body.extend_from_slice(&(media_type.len() as u16).to_be_bytes());
        body.extend_from_slice(file_name.as_bytes());
        body.extend_from_slice(media_type.as_bytes());
        body.extend_from_slice(&bytes);
        let value = self
            .manager
            .run(move |client| {
                let body = body.clone();
                async move { client.call("original-prepare", &body).await }
            })
            .await
            .map_err(map_manager_error)?;
        let descriptor = value
            .get("descriptor")
            .and_then(serde_json::Value::as_str)
            .ok_or(ContentError::Unavailable)?;
        protocol::unhex_bytes(descriptor, MAX_RECORD_BYTES)
            .map_err(|_| ContentError::InvalidRequest)
    }

    async fn original_commit(
        &self,
        request_id: Vec<u8>,
        content_id: Vec<u8>,
        descriptors: Vec<Vec<u8>>,
        command: ContentSaveCommand,
    ) -> Result<ContentSaveResult, ContentError> {
        let request_id = parse_request_id(&request_id)?;
        let content_id = parse_content_id(&content_id)?;
        if descriptors.is_empty() || descriptors.len() > 128 {
            return Err(ContentError::InvalidRequest);
        }
        if !matches!(
            command,
            ContentSaveCommand::Create(_) | ContentSaveCommand::Edit { .. }
        ) {
            return Err(ContentError::InvalidRequest);
        }
        let write_filtered =
            self.config.write_kinds.is_some() || self.config.write_namespaces.is_some();
        if write_filtered {
            for descriptor in &descriptors {
                let decoded = protocol::decode_save_request(descriptor)
                    .map_err(|_| ContentError::InvalidRequest)?;
                let Command::Create { fields } = &decoded.command else {
                    return Err(ContentError::InvalidRequest);
                };
                if let Some(namespaces) = &self.config.write_namespaces {
                    for field in fields.keys() {
                        if let Field::Attribute { namespace, .. } = field
                            && !namespaces.iter().any(|entry| entry == namespace)
                        {
                            return Err(ContentError::Forbidden);
                        }
                    }
                }
                if let Some(allowed_kinds) = &self.config.write_kinds {
                    let mut kinds = BTreeSet::new();
                    for (field, value) in fields {
                        if let (Field::Kind(name), Value::Kind(true)) = (field, value) {
                            kinds.insert(name.clone());
                        } else if let (Field::Kind(_), Value::Kind(false)) = (field, value) {
                        } else if matches!(field, Field::Kind(_)) {
                            return Err(ContentError::InvalidRequest);
                        }
                    }
                    if !kinds
                        .iter()
                        .all(|kind| allowed_kinds.iter().any(|entry| entry == kind))
                    {
                        return Err(ContentError::Forbidden);
                    }
                }
            }
        }
        self.check_write(content_id, &command).await?;
        let page = command_to_wire(command)?;
        let page_request = SaveRequest {
            request_id,
            content_id,
            command: page,
        };
        let page_bytes = protocol::encode_save_request(&page_request)
            .map_err(|_| ContentError::InvalidRequest)?;
        let mut body = Vec::new();
        body.extend_from_slice(&(descriptors.len() as u16).to_be_bytes());
        for descriptor in &descriptors {
            let len = u32::try_from(descriptor.len()).map_err(|_| ContentError::InvalidRequest)?;
            body.extend_from_slice(&len.to_be_bytes());
            body.extend_from_slice(descriptor);
        }
        body.extend_from_slice(&page_bytes);
        if body.len() > MAX_RECORD_BYTES {
            return Err(ContentError::ResponseTooLarge);
        }
        let value = self
            .manager
            .run(move |client| {
                let body = body.clone();
                async move { client.call("original-commit", &body).await }
            })
            .await
            .map_err(map_manager_error)?;
        let result = protocol::decode_save_result(&value).map_err(|_| ContentError::Unavailable)?;
        save_result_to_dto(&result, &self.config)
    }

    async fn original_open(&self, content_id: Vec<u8>) -> Result<Vec<u8>, ContentError> {
        let id = parse_content_id(&content_id)?;
        if self.config.read_kinds.is_some() {
            let view = self.fetch_read_view(id).await?;
            if !self.config.allows_read_kinds(&view.content.kinds) {
                return Err(ContentError::Forbidden);
            }
        }
        self.manager
            .run(move |client| async move { client.open_original(id).await })
            .await
            .map_err(map_manager_error)
    }
}

fn command_fields(command: &ContentSaveCommand) -> Vec<ContentField> {
    match command {
        ContentSaveCommand::Create(fields) | ContentSaveCommand::Edit { fields, .. } => {
            fields.iter().map(|entry| entry.field.clone()).collect()
        }
        ContentSaveCommand::Resolve { changes, .. } => {
            changes.iter().map(|entry| entry.field.clone()).collect()
        }
        ContentSaveCommand::Restore { fields, .. } => {
            fields.iter().map(|entry| entry.field.clone()).collect()
        }
        ContentSaveCommand::Select { selections, .. } => {
            selections.iter().map(|entry| entry.field.clone()).collect()
        }
        ContentSaveCommand::RestoreFrom { fields, .. } => {
            fields.iter().map(|entry| entry.field.clone()).collect()
        }
        ContentSaveCommand::Delete(_) | ContentSaveCommand::Keep(_) => Vec::new(),
    }
}

fn apply_kind_values<'a>(
    kinds: &mut BTreeSet<String>,
    values: impl Iterator<Item = (&'a ContentField, &'a ContentValue)>,
) -> Result<(), ContentError> {
    for (field, value) in values {
        match (field, value) {
            (ContentField::Kind(name), ContentValue::Kind(true)) => {
                kinds.insert(name.clone());
            }
            (ContentField::Kind(name), ContentValue::Kind(false)) => {
                kinds.remove(name);
            }
            (ContentField::Kind(_), _) | (_, ContentValue::Kind(_)) => {
                return Err(ContentError::InvalidRequest);
            }
            _ => {}
        }
    }
    Ok(())
}

fn command_to_wire(command: ContentSaveCommand) -> Result<Command, ContentError> {
    Ok(match command {
        ContentSaveCommand::Create(fields) => Command::Create {
            fields: field_value_map(fields)?,
        },
        ContentSaveCommand::Edit { token, fields } => Command::Edit {
            token: edit_token(token)?,
            fields: field_value_map(fields)?,
        },
        ContentSaveCommand::Resolve { token, changes } => {
            let mut map = BTreeMap::new();
            for change in changes {
                let field = field_from_dto(change.field);
                let value = value_from_dto(change.value)?;
                let replaces = parse_update_id_set(change.replaces)?;
                if map.insert(field, Change { value, replaces }).is_some() {
                    return Err(ContentError::InvalidRequest);
                }
            }
            Command::Resolve {
                token: edit_token(token)?,
                changes: map,
            }
        }
        ContentSaveCommand::Delete(token) => Command::Delete {
            token: edit_token(token)?,
        },
        ContentSaveCommand::Keep(token) => Command::Keep {
            token: edit_token(token)?,
        },
        ContentSaveCommand::Restore { token, fields } => Command::Restore {
            token: edit_token(token)?,
            fields: field_value_map(fields)?,
        },
        ContentSaveCommand::Select { token, selections } => {
            let mut map = BTreeMap::new();
            for selection in selections {
                let field = field_from_dto(selection.field);
                let version = parse_update_id(&selection.version)?;
                let replaces = parse_update_id_set(selection.replaces)?;
                if map
                    .insert(field, FieldSelection { version, replaces })
                    .is_some()
                {
                    return Err(ContentError::InvalidRequest);
                }
            }
            Command::Select {
                token: edit_token(token)?,
                selections: map,
            }
        }
        ContentSaveCommand::RestoreFrom {
            token,
            body,
            fields,
        } => {
            let mut map = BTreeMap::new();
            for entry in fields {
                let field = field_from_dto(entry.field);
                if field == Field::Body {
                    return Err(ContentError::InvalidRequest);
                }
                if map
                    .insert(field, parse_update_id(&entry.version)?)
                    .is_some()
                {
                    return Err(ContentError::InvalidRequest);
                }
            }
            Command::RestoreFrom {
                token: edit_token(token)?,
                body,
                fields: map,
            }
        }
    })
}

fn field_value_map(fields: Vec<ContentFieldValue>) -> Result<BTreeMap<Field, Value>, ContentError> {
    let mut map = BTreeMap::new();
    for entry in fields {
        let field = field_from_dto(entry.field);
        let value = value_from_dto(entry.value)?;
        if map.insert(field, value).is_some() {
            return Err(ContentError::InvalidRequest);
        }
    }
    Ok(map)
}

fn edit_token(bytes: Vec<u8>) -> Result<EditToken, ContentError> {
    if bytes.is_empty() || bytes.len() > MAX_EDIT_TOKEN_BYTES {
        return Err(ContentError::InvalidRequest);
    }
    Ok(EditToken(bytes))
}

fn parse_update_id(bytes: &[u8]) -> Result<UpdateId, ContentError> {
    let bytes: [u8; 32] = bytes.try_into().map_err(|_| ContentError::InvalidRequest)?;
    Ok(UpdateId(bytes))
}

fn parse_update_id_set(values: Vec<Vec<u8>>) -> Result<BTreeSet<UpdateId>, ContentError> {
    values.iter().map(|value| parse_update_id(value)).collect()
}

fn parse_content_id(bytes: &[u8]) -> Result<ContentId, ContentError> {
    let bytes: [u8; 32] = bytes.try_into().map_err(|_| ContentError::InvalidRequest)?;
    Ok(ContentId(bytes))
}

fn parse_request_id(bytes: &[u8]) -> Result<RequestId, ContentError> {
    let bytes: [u8; 32] = bytes.try_into().map_err(|_| ContentError::InvalidRequest)?;
    Ok(RequestId(bytes))
}

fn query_cursor(bytes: &[u8]) -> Result<QueryCursor, ContentError> {
    let bytes: [u8; 32] = bytes.try_into().map_err(|_| ContentError::CursorExpired)?;
    Ok(QueryCursor(bytes))
}

fn search_cursor(bytes: &[u8]) -> Result<SearchCursor, ContentError> {
    let bytes: [u8; 32] = bytes.try_into().map_err(|_| ContentError::CursorExpired)?;
    Ok(SearchCursor(bytes))
}

fn validate_limit(limit: u32) -> Result<(), ContentError> {
    if (1..=32).contains(&limit) {
        Ok(())
    } else {
        Err(ContentError::InvalidRequest)
    }
}

fn parse_batch_receipt(
    value: &serde_json::Value,
    expected: usize,
) -> Result<ContentBatchResult, ContentError> {
    if value.get("saved").and_then(serde_json::Value::as_bool) != Some(true) {
        return Err(ContentError::Unavailable);
    }
    let results = value
        .get("results")
        .and_then(serde_json::Value::as_array)
        .ok_or(ContentError::Unavailable)?;
    if results.len() != expected {
        return Err(ContentError::Unavailable);
    }
    let mut parsed = Vec::with_capacity(results.len());
    for item in results {
        let update_id = item
            .get("update_id")
            .and_then(serde_json::Value::as_str)
            .and_then(|text| protocol::unhex::<32>(text).ok())
            .ok_or(ContentError::Unavailable)?;
        let edit_token = item
            .get("edit_token")
            .and_then(serde_json::Value::as_str)
            .and_then(|text| protocol::unhex_bytes(text, MAX_EDIT_TOKEN_BYTES).ok())
            .filter(|token| !token.is_empty())
            .ok_or(ContentError::Unavailable)?;
        parsed.push(ContentBatchItemResult {
            update_id: update_id.to_vec(),
            edit_token,
        });
    }
    Ok(ContentBatchResult {
        saved: true,
        results: parsed,
    })
}

/// Maps manager errors into the stable WIT error categories.
pub fn map_manager_error(error: ManagerError) -> ContentError {
    match error {
        ManagerError::NotConnected => ContentError::Unauthenticated,
        ManagerError::ReauthRequired(_) | ManagerError::ConnectionMismatch => {
            ContentError::ReauthRequired
        }
        ManagerError::Api { status, code } => map_api_error(status, code.as_deref()),
        ManagerError::Transport(_) => ContentError::Unavailable,
        ManagerError::Timeout => ContentError::Timeout,
        ManagerError::InvalidRequest(_) => ContentError::InvalidRequest,
        ManagerError::InvalidResponse | ManagerError::Storage(_) => ContentError::Unavailable,
    }
}

fn map_api_error(status: u16, code: Option<&str>) -> ContentError {
    if status == 413 {
        return ContentError::ResponseTooLarge;
    }
    if let Some(code) = code {
        match code {
            "unsupported" => return ContentError::Unsupported,
            "token_expired" => return ContentError::TokenExpired,
            "query_expired" | "search_expired" => return ContentError::CursorExpired,
            "unauthenticated" | "token_invalid" => return ContentError::ReauthRequired,
            "forbidden" => return ContentError::Forbidden,
            "not_found" | "peer_retired" => return ContentError::NotFound,
            "invalid_request"
            | "invalid_body"
            | "invalid_read_mode"
            | "invalid_field_value"
            | "invalid_owner_headers"
            | "invalid_websocket_upgrade" => return ContentError::InvalidRequest,
            "batch_conflict" | "request_id_reuse" | "membership_conflict" => {
                return ContentError::Conflict;
            }
            "record_too_large" | "response_too_large" => {
                return ContentError::ResponseTooLarge;
            }
            "capacity"
            | "query_capacity"
            | "search_capacity"
            | "search_too_broad"
            | "subscription_capacity"
            | "oauth_capacity"
            | "peer_capacity"
            | "frontier_capacity" => {
                return ContentError::Capacity;
            }
            "search_unavailable"
            | "peer_unavailable"
            | "internal_error"
            | "connection_denied"
            | "connection_expired"
            | "connection_capacity" => return ContentError::Unavailable,
            _ => {}
        }
    }
    match status {
        400 | 422 => ContentError::InvalidRequest,
        401 => ContentError::ReauthRequired,
        403 => ContentError::Forbidden,
        404 => ContentError::NotFound,
        409 => ContentError::Conflict,
        410 => ContentError::TokenExpired,
        413 => ContentError::ResponseTooLarge,
        429 => ContentError::Capacity,
        _ => ContentError::Unavailable,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_categories_are_stable_and_do_not_carry_bodies() {
        assert_eq!(
            map_manager_error(ManagerError::NotConnected),
            ContentError::Unauthenticated
        );
        assert_eq!(
            map_manager_error(ManagerError::ReauthRequired("expired".into())),
            ContentError::ReauthRequired
        );
        assert_eq!(
            map_manager_error(ManagerError::Api {
                status: 410,
                code: Some("token_expired".into()),
            }),
            ContentError::TokenExpired
        );
        assert_eq!(
            map_manager_error(ManagerError::Api {
                status: 409,
                code: Some("batch_conflict".into()),
            }),
            ContentError::Conflict
        );
        assert_eq!(
            map_manager_error(ManagerError::Api {
                status: 429,
                code: Some("subscription_capacity".into()),
            }),
            ContentError::Capacity
        );
        assert_eq!(
            map_manager_error(ManagerError::Api {
                status: 501,
                code: Some("unsupported".into()),
            }),
            ContentError::Unsupported
        );
        assert_eq!(
            map_manager_error(ManagerError::Api {
                status: 413,
                code: Some("invalid_body".into()),
            }),
            ContentError::ResponseTooLarge
        );
        assert_eq!(
            map_manager_error(ManagerError::Timeout),
            ContentError::Timeout
        );
    }

    #[test]
    fn command_conversion_rejects_invalid_field_combinations() {
        let command = ContentSaveCommand::Create(vec![ContentFieldValue {
            field: ContentField::Kind("mote".into()),
            value: ContentValue::Body("wrong".into()),
        }]);
        // Encoding rejects mismatched field/value pairs through the protocol
        // layer (or earlier validation in the provider when filters apply).
        let wire = command_to_wire(command);
        assert!(wire.is_ok());
        let request = SaveRequest {
            request_id: RequestId([1; 32]),
            content_id: ContentId([2; 32]),
            command: wire.unwrap(),
        };
        assert!(protocol::encode_save_request(&request).is_err());
    }

    #[test]
    fn create_command_preserves_body_and_kind_fields() {
        let command = ContentSaveCommand::Create(vec![
            ContentFieldValue {
                field: ContentField::Body,
                value: ContentValue::Body("hello".into()),
            },
            ContentFieldValue {
                field: ContentField::Kind("mote".into()),
                value: ContentValue::Kind(true),
            },
        ]);
        let wire = command_to_wire(command).unwrap();
        let Command::Create { fields } = wire else {
            panic!("expected create");
        };
        assert_eq!(fields.get(&Field::Body), Some(&Value::Body("hello".into())));
        assert_eq!(
            fields.get(&Field::Kind("mote".into())),
            Some(&Value::Kind(true))
        );
    }

    #[test]
    fn batch_receipt_parses_update_ids_and_variable_edit_tokens() {
        let value = serde_json::json!({
            "saved": true,
            "results": [{
                "update_id": "11".repeat(32),
                "edit_token": "22".repeat(48),
            }]
        });
        let parsed = parse_batch_receipt(&value, 1).unwrap();
        assert!(parsed.saved);
        assert_eq!(parsed.results[0].update_id, vec![0x11; 32]);
        assert_eq!(parsed.results[0].edit_token, vec![0x22; 48]);
    }

    #[test]
    fn write_kind_simulation_tracks_create_and_edit_changes() {
        let mut kinds = BTreeSet::new();
        apply_kind_values(
            &mut kinds,
            [
                (&ContentField::Kind("a".into()), &ContentValue::Kind(true)),
                (&ContentField::Kind("b".into()), &ContentValue::Kind(true)),
            ]
            .into_iter(),
        )
        .unwrap();
        assert_eq!(kinds, BTreeSet::from(["a".to_owned(), "b".to_owned()]));
        apply_kind_values(
            &mut kinds,
            [(&ContentField::Kind("a".into()), &ContentValue::Kind(false))].into_iter(),
        )
        .unwrap();
        assert_eq!(kinds, BTreeSet::from(["b".to_owned()]));
        assert!(
            apply_kind_values(
                &mut kinds,
                [(&ContentField::Kind("b".into()), &ContentValue::Absent)].into_iter()
            )
            .is_err()
        );
    }

    #[test]
    fn write_kinds_blocks_rebranding_read_only_content() {
        let config = HarmionConfig::parse("write_kinds = [\"mote-summary\"]\n").unwrap();
        let current = BTreeSet::from(["mote".to_owned()]);
        let command = ContentSaveCommand::Edit {
            token: vec![1; 48],
            fields: vec![
                ContentFieldValue {
                    field: ContentField::Kind("mote".into()),
                    value: ContentValue::Kind(false),
                },
                ContentFieldValue {
                    field: ContentField::Kind("mote-summary".into()),
                    value: ContentValue::Kind(true),
                },
                ContentFieldValue {
                    field: ContentField::Body,
                    value: ContentValue::Body("tampered".into()),
                },
            ],
        };
        assert_eq!(
            check_write_kinds(&config, &current, &command),
            Err(ContentError::Forbidden)
        );
        let create = ContentSaveCommand::Create(vec![ContentFieldValue {
            field: ContentField::Kind("mote-summary".into()),
            value: ContentValue::Kind(true),
        }]);
        assert_eq!(
            check_write_kinds(&config, &BTreeSet::new(), &create),
            Ok(())
        );
    }
}
