//! Host-side WIT bindings for `harmion:content` and conversions for the
//! `harmion:subscribe` trigger. Everything here is private to the runtime;
//! extensions only implement [`crate::ContentProvider`].

use std::future::Future;

use crate::bindings::{harmion_content, harmion_subscribe};
use crate::content::{
    ContentAttribute, ContentBatchItemResult, ContentBatchOperation, ContentBatchResult,
    ContentConflictCandidate, ContentConflictView, ContentError, ContentField,
    ContentFieldCandidates, ContentFieldChange, ContentFieldSelection, ContentFieldValue,
    ContentFieldVersion, ContentQueryPage, ContentReadView, ContentSaveCommand, ContentSaveResult,
    ContentSearchCoverage, ContentSearchItem, ContentSearchItemField, ContentSearchPage,
    ContentSearchSemantic, ContentSearchSource, ContentValue, SubscribeEvent,
};
use crate::host::HostState;

macro_rules! content_conversions {
    () => {
        use super::*;

        pub(crate) fn error_to_wit(error: ContentError) -> root::Error {
            match error {
                ContentError::Unauthenticated => root::Error::Unauthenticated,
                ContentError::ReauthRequired => root::Error::ReauthRequired,
                ContentError::Forbidden => root::Error::Forbidden,
                ContentError::NotFound => root::Error::NotFound,
                ContentError::InvalidRequest => root::Error::InvalidRequest,
                ContentError::TokenExpired => root::Error::TokenExpired,
                ContentError::CursorExpired => root::Error::CursorExpired,
                ContentError::Conflict => root::Error::Conflict,
                ContentError::ResponseTooLarge => root::Error::ResponseTooLarge,
                ContentError::Capacity => root::Error::Capacity,
                ContentError::Unavailable => root::Error::Unavailable,
                ContentError::Timeout => root::Error::Timeout,
                ContentError::Unsupported => root::Error::Unsupported,
            }
        }

        pub(crate) fn field_to_wit(field: ContentField) -> root::Field {
            match field {
                ContentField::Body => root::Field::Body,
                ContentField::Attribute { namespace, key } => {
                    root::Field::Attribute((namespace, key))
                }
                ContentField::Kind(name) => root::Field::Kind(name),
            }
        }

        pub(crate) fn field_from_wit(field: root::Field) -> ContentField {
            match field {
                root::Field::Body => ContentField::Body,
                root::Field::Attribute((namespace, key)) => {
                    ContentField::Attribute { namespace, key }
                }
                root::Field::Kind(name) => ContentField::Kind(name),
            }
        }

        pub(crate) fn value_to_wit(value: ContentValue) -> root::Value {
            match value {
                ContentValue::Body(text) => root::Value::Body(text),
                ContentValue::Attribute(json) => root::Value::Attribute(json),
                ContentValue::Absent => root::Value::Absent,
                ContentValue::Kind(flag) => root::Value::Kind(flag),
            }
        }

        pub(crate) fn value_from_wit(value: root::Value) -> ContentValue {
            match value {
                root::Value::Body(text) => ContentValue::Body(text),
                root::Value::Attribute(json) => ContentValue::Attribute(json),
                root::Value::Absent => ContentValue::Absent,
                root::Value::Kind(flag) => ContentValue::Kind(flag),
            }
        }

        pub(crate) fn field_value_to_wit(value: ContentFieldValue) -> root::FieldValue {
            root::FieldValue {
                field: field_to_wit(value.field),
                value: value_to_wit(value.value),
            }
        }

        pub(crate) fn field_change_to_wit(value: ContentFieldChange) -> root::FieldChange {
            root::FieldChange {
                field: field_to_wit(value.field),
                value: value_to_wit(value.value),
                replaces: value.replaces,
            }
        }

        pub(crate) fn field_selection_to_wit(value: ContentFieldSelection) -> root::FieldSelection {
            root::FieldSelection {
                field: field_to_wit(value.field),
                version: value.version,
                replaces: value.replaces,
            }
        }

        pub(crate) fn field_version_to_wit(value: ContentFieldVersion) -> root::FieldVersion {
            root::FieldVersion {
                field: field_to_wit(value.field),
                version: value.version,
            }
        }

        pub(crate) fn save_command_to_wit(command: ContentSaveCommand) -> root::SaveCommand {
            match command {
                ContentSaveCommand::Create(fields) => {
                    root::SaveCommand::Create(fields.into_iter().map(field_value_to_wit).collect())
                }
                ContentSaveCommand::Edit { token, fields } => {
                    root::SaveCommand::Edit(root::EditRequest {
                        token,
                        fields: fields.into_iter().map(field_value_to_wit).collect(),
                    })
                }
                ContentSaveCommand::Resolve { token, changes } => {
                    root::SaveCommand::Resolve(root::ResolveRequest {
                        token,
                        changes: changes.into_iter().map(field_change_to_wit).collect(),
                    })
                }
                ContentSaveCommand::Delete(token) => root::SaveCommand::Delete(token),
                ContentSaveCommand::Keep(token) => root::SaveCommand::Keep(token),
                ContentSaveCommand::Restore { token, fields } => {
                    root::SaveCommand::Restore(root::RestoreRequest {
                        token,
                        fields: fields.into_iter().map(field_value_to_wit).collect(),
                    })
                }
                ContentSaveCommand::Select { token, selections } => {
                    root::SaveCommand::Select(root::SelectRequest {
                        token,
                        selections: selections.into_iter().map(field_selection_to_wit).collect(),
                    })
                }
                ContentSaveCommand::RestoreFrom {
                    token,
                    body,
                    fields,
                } => root::SaveCommand::RestoreFrom(root::RestoreFromRequest {
                    token,
                    body,
                    fields: fields.into_iter().map(field_version_to_wit).collect(),
                }),
            }
        }

        pub(crate) fn read_view_from_wit(view: root::ReadView) -> ContentReadView {
            ContentReadView {
                id: view.id,
                body: view.body,
                attributes: view
                    .attributes
                    .into_iter()
                    .map(|attribute| ContentAttribute {
                        namespace: attribute.namespace,
                        key: attribute.key,
                        value_json: attribute.value_json,
                    })
                    .collect(),
                kinds: view.kinds,
                edit_token: view.edit_token,
                created_at: view.created_at,
                updated_at: view.updated_at,
                body_update_id: view.body_update_id,
                conflicts: view.conflicts.into_iter().map(field_from_wit).collect(),
                deletion_conflict: view.deletion_conflict,
            }
        }

        pub(crate) fn read_view_to_wit(view: ContentReadView) -> root::ReadView {
            root::ReadView {
                id: view.id,
                body: view.body,
                attributes: view
                    .attributes
                    .into_iter()
                    .map(|attribute| root::Attribute {
                        namespace: attribute.namespace,
                        key: attribute.key,
                        value_json: attribute.value_json,
                    })
                    .collect(),
                kinds: view.kinds,
                edit_token: view.edit_token,
                created_at: view.created_at,
                updated_at: view.updated_at,
                body_update_id: view.body_update_id,
                conflicts: view.conflicts.into_iter().map(field_to_wit).collect(),
                deletion_conflict: view.deletion_conflict,
            }
        }

        pub(crate) fn save_result_from_wit(view: root::SaveResult) -> ContentSaveResult {
            ContentSaveResult {
                update_id: view.update_id,
                edit_token: view.edit_token,
                created_at: view.created_at,
                updated_at: view.updated_at,
                conflicts: view.conflicts.into_iter().map(field_from_wit).collect(),
                deletion_conflict: view.deletion_conflict,
                view: view.view.map(read_view_from_wit),
                view_error: view.view_error,
                conflicts_omitted: view.conflicts_omitted,
            }
        }

        pub(crate) fn batch_result_from_wit(view: root::BatchResult) -> ContentBatchResult {
            ContentBatchResult {
                saved: view.saved,
                results: view
                    .results
                    .into_iter()
                    .map(|item| ContentBatchItemResult {
                        update_id: item.update_id,
                        edit_token: item.edit_token,
                    })
                    .collect(),
            }
        }

        pub(crate) fn save_result_to_wit(view: ContentSaveResult) -> root::SaveResult {
            root::SaveResult {
                update_id: view.update_id,
                edit_token: view.edit_token,
                created_at: view.created_at,
                updated_at: view.updated_at,
                conflicts: view.conflicts.into_iter().map(field_to_wit).collect(),
                deletion_conflict: view.deletion_conflict,
                view: view.view.map(read_view_to_wit),
                view_error: view.view_error,
                conflicts_omitted: view.conflicts_omitted,
            }
        }

        pub(crate) fn batch_result_to_wit(view: ContentBatchResult) -> root::BatchResult {
            root::BatchResult {
                saved: view.saved,
                results: view
                    .results
                    .into_iter()
                    .map(|item| root::BatchItemResult {
                        update_id: item.update_id,
                        edit_token: item.edit_token,
                    })
                    .collect(),
            }
        }

        pub(crate) fn conflict_view_to_wit(view: ContentConflictView) -> root::ConflictView {
            root::ConflictView {
                view: read_view_to_wit(view.view),
                candidates: view
                    .candidates
                    .into_iter()
                    .map(|field| root::FieldCandidates {
                        field: field_to_wit(field.field),
                        candidates: field
                            .candidates
                            .into_iter()
                            .map(|candidate| root::ConflictCandidate {
                                value: value_to_wit(candidate.value),
                                versions: candidate.versions,
                            })
                            .collect(),
                    })
                    .collect(),
                deleted: view.deleted,
            }
        }

        pub(crate) fn search_page_to_wit(view: ContentSearchPage) -> root::SearchPage {
            root::SearchPage {
                items: view
                    .items
                    .into_iter()
                    .map(|item| root::SearchItem {
                        id: item.id,
                        fields: item
                            .fields
                            .into_iter()
                            .map(|field| root::SearchItemField {
                                field: field_to_wit(field.field),
                                matched: field.matched,
                                excerpt: field.excerpt,
                            })
                            .collect(),
                    })
                    .collect(),
                next: view.next,
                source: match view.source {
                    ContentSearchSource::Node => root::SearchSource::Node,
                },
                coverage: match view.coverage {
                    ContentSearchCoverage::All => root::SearchCoverage::All,
                },
                semantic: match view.semantic {
                    ContentSearchSemantic::Unavailable => root::SearchSemantic::Unavailable,
                    ContentSearchSemantic::Building => root::SearchSemantic::Building,
                    ContentSearchSemantic::Ready => root::SearchSemantic::Ready,
                },
            }
        }

        pub(crate) fn query_page_from_wit(view: root::QueryPage) -> ContentQueryPage {
            ContentQueryPage {
                items: view.items.into_iter().map(read_view_from_wit).collect(),
                next: view.next,
            }
        }

        pub(crate) fn conflict_view_from_wit(view: root::ConflictView) -> ContentConflictView {
            ContentConflictView {
                view: read_view_from_wit(view.view),
                candidates: view
                    .candidates
                    .into_iter()
                    .map(|field| ContentFieldCandidates {
                        field: field_from_wit(field.field),
                        candidates: field
                            .candidates
                            .into_iter()
                            .map(|candidate| ContentConflictCandidate {
                                value: value_from_wit(candidate.value),
                                versions: candidate.versions,
                            })
                            .collect(),
                    })
                    .collect(),
                deleted: view.deleted,
            }
        }

        pub(crate) fn search_page_from_wit(view: root::SearchPage) -> ContentSearchPage {
            ContentSearchPage {
                items: view
                    .items
                    .into_iter()
                    .map(|item| ContentSearchItem {
                        id: item.id,
                        fields: item
                            .fields
                            .into_iter()
                            .map(|field| ContentSearchItemField {
                                field: field_from_wit(field.field),
                                matched: field.matched,
                                excerpt: field.excerpt,
                            })
                            .collect(),
                    })
                    .collect(),
                next: view.next,
                source: match view.source {
                    root::SearchSource::Node => ContentSearchSource::Node,
                },
                coverage: match view.coverage {
                    root::SearchCoverage::All => ContentSearchCoverage::All,
                },
                semantic: match view.semantic {
                    root::SearchSemantic::Unavailable => ContentSearchSemantic::Unavailable,
                    root::SearchSemantic::Building => ContentSearchSemantic::Building,
                    root::SearchSemantic::Ready => ContentSearchSemantic::Ready,
                },
            }
        }
    };
}

#[allow(dead_code)]
mod content_conversion {
    use crate::bindings::harmion_content::harmion::content::content as root;
    content_conversions!();
}

#[allow(dead_code)]
mod subscribe_conversion {
    use crate::bindings::harmion_subscribe::harmion::content::content as root;
    content_conversions!();
}

use harmion_content::harmion::content::content as ContentWit;

impl ContentWit::Host for HostState {}

impl ContentWit::HostWithStore<HostState> for HostState {
    fn get(
        accessor: &wasmtime::component::Accessor<HostState, Self>,
        id: Vec<u8>,
        edit_tokens: bool,
    ) -> impl Future<Output = Result<ContentWit::ReadView, ContentWit::Error>> + Send {
        let provider = accessor.with(|mut access| access.get().content_provider.clone());
        async move {
            let provider = provider.ok_or(ContentWit::Error::Unavailable)?;
            provider
                .get(id, edit_tokens)
                .await
                .map(content_conversion::read_view_to_wit)
                .map_err(content_conversion::error_to_wit)
        }
    }

    fn query(
        accessor: &wasmtime::component::Accessor<HostState, Self>,
        condition_json: String,
        limit: u32,
        edit_tokens: bool,
    ) -> impl Future<Output = Result<ContentWit::QueryPage, ContentWit::Error>> + Send {
        let provider = accessor.with(|mut access| access.get().content_provider.clone());
        async move {
            let provider = provider.ok_or(ContentWit::Error::Unavailable)?;
            provider
                .query(condition_json, limit, edit_tokens)
                .await
                .map(query_page_to_wit)
                .map_err(content_conversion::error_to_wit)
        }
    }

    fn query_next(
        accessor: &wasmtime::component::Accessor<HostState, Self>,
        cursor: Vec<u8>,
        limit: u32,
        edit_tokens: bool,
    ) -> impl Future<Output = Result<ContentWit::QueryPage, ContentWit::Error>> + Send {
        let provider = accessor.with(|mut access| access.get().content_provider.clone());
        async move {
            let provider = provider.ok_or(ContentWit::Error::Unavailable)?;
            provider
                .query_next(cursor, limit, edit_tokens)
                .await
                .map(query_page_to_wit)
                .map_err(content_conversion::error_to_wit)
        }
    }

    fn search(
        accessor: &wasmtime::component::Accessor<HostState, Self>,
        text: String,
        fields: Option<Vec<ContentWit::Field>>,
        condition_json: String,
        limit: u32,
    ) -> impl Future<Output = Result<ContentWit::SearchPage, ContentWit::Error>> + Send {
        let provider = accessor.with(|mut access| access.get().content_provider.clone());
        let fields = fields.map(|fields| {
            fields
                .into_iter()
                .map(content_conversion::field_from_wit)
                .collect()
        });
        async move {
            let provider = provider.ok_or(ContentWit::Error::Unavailable)?;
            provider
                .search(text, fields, condition_json, limit)
                .await
                .map(content_conversion::search_page_to_wit)
                .map_err(content_conversion::error_to_wit)
        }
    }

    fn search_next(
        accessor: &wasmtime::component::Accessor<HostState, Self>,
        cursor: Vec<u8>,
        limit: u32,
    ) -> impl Future<Output = Result<ContentWit::SearchPage, ContentWit::Error>> + Send {
        let provider = accessor.with(|mut access| access.get().content_provider.clone());
        async move {
            let provider = provider.ok_or(ContentWit::Error::Unavailable)?;
            provider
                .search_next(cursor, limit)
                .await
                .map(content_conversion::search_page_to_wit)
                .map_err(content_conversion::error_to_wit)
        }
    }

    fn save(
        accessor: &wasmtime::component::Accessor<HostState, Self>,
        request_id: Vec<u8>,
        content_id: Vec<u8>,
        command: ContentWit::SaveCommand,
    ) -> impl Future<Output = Result<ContentWit::SaveResult, ContentWit::Error>> + Send {
        let provider = accessor.with(|mut access| access.get().content_provider.clone());
        let command = save_command_from_wit(command);
        async move {
            let provider = provider.ok_or(ContentWit::Error::Unavailable)?;
            provider
                .save(request_id, content_id, command)
                .await
                .map(content_conversion::save_result_to_wit)
                .map_err(content_conversion::error_to_wit)
        }
    }

    fn save_batch(
        accessor: &wasmtime::component::Accessor<HostState, Self>,
        request_id: Vec<u8>,
        operations: Vec<ContentWit::BatchOperation>,
    ) -> impl Future<Output = Result<ContentWit::BatchResult, ContentWit::Error>> + Send {
        let provider = accessor.with(|mut access| access.get().content_provider.clone());
        let operations = operations
            .into_iter()
            .map(|operation| ContentBatchOperation {
                content_id: operation.content_id,
                command: save_command_from_wit(operation.command),
            })
            .collect();
        async move {
            let provider = provider.ok_or(ContentWit::Error::Unavailable)?;
            provider
                .save_batch(request_id, operations)
                .await
                .map(content_conversion::batch_result_to_wit)
                .map_err(content_conversion::error_to_wit)
        }
    }

    fn get_conflicts(
        accessor: &wasmtime::component::Accessor<HostState, Self>,
        id: Vec<u8>,
        edit_tokens: bool,
    ) -> impl Future<Output = Result<ContentWit::ConflictView, ContentWit::Error>> + Send {
        let provider = accessor.with(|mut access| access.get().content_provider.clone());
        async move {
            let provider = provider.ok_or(ContentWit::Error::Unavailable)?;
            provider
                .get_conflicts(id, edit_tokens)
                .await
                .map(content_conversion::conflict_view_to_wit)
                .map_err(content_conversion::error_to_wit)
        }
    }

    fn original_prepare(
        accessor: &wasmtime::component::Accessor<HostState, Self>,
        content_id: Vec<u8>,
        file_name: String,
        media_type: String,
        bytes: Vec<u8>,
    ) -> impl Future<Output = Result<Vec<u8>, ContentWit::Error>> + Send {
        let provider = accessor.with(|mut access| access.get().content_provider.clone());
        async move {
            let provider = provider.ok_or(ContentWit::Error::Unavailable)?;
            provider
                .original_prepare(content_id, file_name, media_type, bytes)
                .await
                .map_err(content_conversion::error_to_wit)
        }
    }

    fn original_commit(
        accessor: &wasmtime::component::Accessor<HostState, Self>,
        request_id: Vec<u8>,
        content_id: Vec<u8>,
        descriptors: Vec<Vec<u8>>,
        command: ContentWit::SaveCommand,
    ) -> impl Future<Output = Result<ContentWit::SaveResult, ContentWit::Error>> + Send {
        let provider = accessor.with(|mut access| access.get().content_provider.clone());
        let command = save_command_from_wit(command);
        async move {
            let provider = provider.ok_or(ContentWit::Error::Unavailable)?;
            provider
                .original_commit(request_id, content_id, descriptors, command)
                .await
                .map(content_conversion::save_result_to_wit)
                .map_err(content_conversion::error_to_wit)
        }
    }

    fn original_open(
        accessor: &wasmtime::component::Accessor<HostState, Self>,
        content_id: Vec<u8>,
    ) -> impl Future<Output = Result<Vec<u8>, ContentWit::Error>> + Send {
        let provider = accessor.with(|mut access| access.get().content_provider.clone());
        async move {
            let provider = provider.ok_or(ContentWit::Error::Unavailable)?;
            provider
                .original_open(content_id)
                .await
                .map_err(content_conversion::error_to_wit)
        }
    }
}

fn query_page_to_wit(page: ContentQueryPage) -> ContentWit::QueryPage {
    ContentWit::QueryPage {
        items: page
            .items
            .into_iter()
            .map(content_conversion::read_view_to_wit)
            .collect(),
        next: page.next,
    }
}

fn save_command_from_wit(command: ContentWit::SaveCommand) -> ContentSaveCommand {
    match command {
        ContentWit::SaveCommand::Create(fields) => {
            ContentSaveCommand::Create(fields.into_iter().map(field_value_from_wit).collect())
        }
        ContentWit::SaveCommand::Edit(request) => ContentSaveCommand::Edit {
            token: request.token,
            fields: request
                .fields
                .into_iter()
                .map(field_value_from_wit)
                .collect(),
        },
        ContentWit::SaveCommand::Resolve(request) => ContentSaveCommand::Resolve {
            token: request.token,
            changes: request
                .changes
                .into_iter()
                .map(|change| ContentFieldChange {
                    field: content_conversion::field_from_wit(change.field),
                    value: content_conversion::value_from_wit(change.value),
                    replaces: change.replaces,
                })
                .collect(),
        },
        ContentWit::SaveCommand::Delete(token) => ContentSaveCommand::Delete(token),
        ContentWit::SaveCommand::Keep(token) => ContentSaveCommand::Keep(token),
        ContentWit::SaveCommand::Restore(request) => ContentSaveCommand::Restore {
            token: request.token,
            fields: request
                .fields
                .into_iter()
                .map(field_value_from_wit)
                .collect(),
        },
        ContentWit::SaveCommand::Select(request) => ContentSaveCommand::Select {
            token: request.token,
            selections: request
                .selections
                .into_iter()
                .map(|selection| ContentFieldSelection {
                    field: content_conversion::field_from_wit(selection.field),
                    version: selection.version,
                    replaces: selection.replaces,
                })
                .collect(),
        },
        ContentWit::SaveCommand::RestoreFrom(request) => ContentSaveCommand::RestoreFrom {
            token: request.token,
            body: request.body,
            fields: request
                .fields
                .into_iter()
                .map(|field| ContentFieldVersion {
                    field: content_conversion::field_from_wit(field.field),
                    version: field.version,
                })
                .collect(),
        },
    }
}

fn field_value_from_wit(value: ContentWit::FieldValue) -> ContentFieldValue {
    ContentFieldValue {
        field: content_conversion::field_from_wit(value.field),
        value: content_conversion::value_from_wit(value.value),
    }
}

/// Converts a DTO subscription event into the generated subscribe export type.
pub(crate) fn subscribe_event_to_wit(
    event: SubscribeEvent,
) -> harmion_subscribe::exports::harmion::subscribe::trigger::Event {
    harmion_subscribe::exports::harmion::subscribe::trigger::Event {
        snapshot: event.snapshot,
        snapshot_end: event.snapshot_end,
        reset: event.reset,
        sequence: event.sequence,
        cursor: event.cursor,
        upserts: event
            .upserts
            .into_iter()
            .map(subscribe_conversion::read_view_to_wit)
            .collect(),
        removes: event.removes,
    }
}
