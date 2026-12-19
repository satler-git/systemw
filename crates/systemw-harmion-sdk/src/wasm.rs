//! `wasm32-wasip3` guest bindings and ergonomic wrappers for
//! `harmion:content@0.1.0`.
//!
//! Components using this module must declare
//! `import harmion:content/content@0.1.0;` in their own world so the host
//! grants the capability.

use crate::{Condition, EditSession, SdkError, VersionStore};

mod bindings {
    wit_bindgen::generate!({
        path: "../../wit",
        inline: r#"
            package systemw:harmion-sdk-guest@0.1.0;

            world harmion-sdk-guest {
                import harmion:content/content@0.1.0;
                import wasi:keyvalue/store@0.2.0-draft;
            }
        "#,
        world: "harmion-sdk-guest",
        with: {
            "harmion:content/content@0.1.0": generate,
            "wasi:keyvalue/store@0.2.0-draft": generate,
        },
    });
}

pub use bindings::harmion::content::content;
use bindings::wasi::keyvalue::store as keyvalue;

pub use content::{
    Attribute, BatchItemResult, BatchOperation, BatchResult, ConflictCandidate, ConflictView,
    EditRequest, Error, Field, FieldCandidates, FieldChange, FieldSelection, FieldValue,
    FieldVersion, QueryPage, ReadView, ResolveRequest, RestoreFromRequest, RestoreRequest,
    SaveCommand, SaveResult, SearchCoverage, SearchItem, SearchItemField, SearchPage,
    SearchSemantic, SearchSource, SelectRequest, Value,
};

/// Guest KV-backed version store for subscription idempotency.
pub struct WasmVersionStore {
    bucket: keyvalue::Bucket,
}

impl WasmVersionStore {
    /// Opens the per-instance `default` KV bucket.
    pub fn open_default() -> Result<Self, SdkError> {
        let bucket = keyvalue::open("default")
            .map_err(|err| SdkError::Store(format!("open default bucket: {err:?}")))?;
        Ok(Self { bucket })
    }
}

impl VersionStore for WasmVersionStore {
    fn get_version(&self, key: &str) -> Result<Option<Vec<u8>>, SdkError> {
        self.bucket
            .get(key)
            .map_err(|err| SdkError::Store(format!("kv get: {err:?}")))
    }

    fn put_version(&mut self, key: &str, value: &[u8]) -> Result<(), SdkError> {
        self.bucket
            .set(key, value)
            .map_err(|err| SdkError::Store(format!("kv set: {err:?}")))
    }

    fn remove_version(&mut self, key: &str) -> Result<(), SdkError> {
        self.bucket
            .delete(key)
            .map_err(|err| SdkError::Store(format!("kv delete: {err:?}")))
    }
}

/// Builds an edit session from a view fetched with `edit_tokens = true`.
pub fn edit_session_from_view(view: &ReadView) -> Result<EditSession, SdkError> {
    EditSession::from_view(&view.id, &view.edit_token, view.body_update_id.as_deref())
}

impl EditSession {
    /// Builds an edit command carrying this session's token.
    pub fn edit_command(&self, fields: Vec<FieldValue>) -> SaveCommand {
        SaveCommand::Edit(EditRequest {
            token: self.token().to_vec(),
            fields,
        })
    }

    /// Builds a resolve command carrying this session's token.
    pub fn resolve_command(&self, changes: Vec<FieldChange>) -> SaveCommand {
        SaveCommand::Resolve(ResolveRequest {
            token: self.token().to_vec(),
            changes,
        })
    }

    /// Builds a delete command carrying this session's token.
    pub fn delete_command(&self) -> SaveCommand {
        SaveCommand::Delete(self.token().to_vec())
    }

    /// Builds a keep command carrying this session's token.
    pub fn keep_command(&self) -> SaveCommand {
        SaveCommand::Keep(self.token().to_vec())
    }

    /// Builds a restore command carrying this session's token.
    pub fn restore_command(&self, fields: Vec<FieldValue>) -> SaveCommand {
        SaveCommand::Restore(RestoreRequest {
            token: self.token().to_vec(),
            fields,
        })
    }

    /// Builds a candidate-selection command carrying this session's token.
    pub fn select_command(&self, selections: Vec<FieldSelection>) -> SaveCommand {
        SaveCommand::Select(SelectRequest {
            token: self.token().to_vec(),
            selections,
        })
    }

    /// Builds a restore-from command carrying this session's token.
    pub fn restore_from_command(&self, body: String, fields: Vec<FieldVersion>) -> SaveCommand {
        SaveCommand::RestoreFrom(RestoreFromRequest {
            token: self.token().to_vec(),
            body,
            fields,
        })
    }
}

/// Reads one Content (`edit_tokens = false` is display-only).
pub async fn get(id: &[u8], edit_tokens: bool) -> Result<ReadView, SdkError> {
    content::get(id.to_vec(), edit_tokens)
        .await
        .map_err(SdkError::Api)
}

/// Runs one Query with a typed AST.
pub async fn query(
    condition: &Condition,
    limit: u32,
    edit_tokens: bool,
) -> Result<QueryPage, SdkError> {
    let condition_json = condition.to_json()?;
    content::query(condition_json, limit, edit_tokens)
        .await
        .map_err(SdkError::Api)
}

/// Continues a Query.
pub async fn query_next(
    cursor: &[u8],
    limit: u32,
    edit_tokens: bool,
) -> Result<QueryPage, SdkError> {
    content::query_next(cursor.to_vec(), limit, edit_tokens)
        .await
        .map_err(SdkError::Api)
}

/// Runs one Search with a typed condition AST.
pub async fn search(
    text: &str,
    fields: Option<&[Field]>,
    condition: &Condition,
    limit: u32,
) -> Result<SearchPage, SdkError> {
    let condition_json = condition.to_json()?;
    content::search(
        text.to_owned(),
        fields.map(|fields| fields.to_vec()),
        condition_json,
        limit,
    )
    .await
    .map_err(SdkError::Api)
}

/// Continues a Search.
pub async fn search_next(cursor: &[u8], limit: u32) -> Result<SearchPage, SdkError> {
    content::search_next(cursor.to_vec(), limit)
        .await
        .map_err(SdkError::Api)
}

/// Sends one save command. Prefer [`save_with_session`] for edits.
pub async fn save(
    request_id: &[u8],
    content_id: &[u8],
    command: SaveCommand,
) -> Result<SaveResult, SdkError> {
    content::save(request_id.to_vec(), content_id.to_vec(), command)
        .await
        .map_err(SdkError::Api)
}

/// Saves with an [`EditSession`] and carries the returned edit token
/// (including when the receipt omits its view) into the next save.
pub async fn save_with_session(
    session: &mut EditSession,
    request_id: &[u8],
    command: SaveCommand,
) -> Result<SaveResult, SdkError> {
    let result = content::save(request_id.to_vec(), session.content_id().to_vec(), command)
        .await
        .map_err(SdkError::Api)?;
    let view_body_update_id = result
        .view
        .as_ref()
        .map(|view| view.body_update_id.as_deref());
    session.apply_receipt_with_view(&result.update_id, &result.edit_token, view_body_update_id)?;
    Ok(result)
}

/// Atomic batch save (create/edit/delete only).
pub async fn save_batch(
    request_id: &[u8],
    operations: Vec<BatchOperation>,
) -> Result<BatchResult, SdkError> {
    content::save_batch(request_id.to_vec(), operations)
        .await
        .map_err(SdkError::Api)
}

/// Reads conflict candidates and a resolution token.
pub async fn get_conflicts(id: &[u8], edit_tokens: bool) -> Result<ConflictView, SdkError> {
    content::get_conflicts(id.to_vec(), edit_tokens)
        .await
        .map_err(SdkError::Api)
}

/// Uploads an image original (at most 10 MiB) and returns its descriptor.
pub async fn original_prepare(
    content_id: &[u8],
    file_name: &str,
    media_type: &str,
    bytes: &[u8],
) -> Result<Vec<u8>, SdkError> {
    content::original_prepare(
        content_id.to_vec(),
        file_name.to_owned(),
        media_type.to_owned(),
        bytes.to_vec(),
    )
    .await
    .map_err(SdkError::Api)
}

/// Commits prepared image original descriptors with a page save.
pub async fn original_commit(
    request_id: &[u8],
    content_id: &[u8],
    descriptors: Vec<Vec<u8>>,
    command: SaveCommand,
) -> Result<SaveResult, SdkError> {
    content::original_commit(
        request_id.to_vec(),
        content_id.to_vec(),
        descriptors,
        command,
    )
    .await
    .map_err(SdkError::Api)
}

/// Downloads an original.
pub async fn original_open(content_id: &[u8]) -> Result<Vec<u8>, SdkError> {
    content::original_open(content_id.to_vec())
        .await
        .map_err(SdkError::Api)
}
