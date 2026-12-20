//! Provider boundary for the optional `harmion:content` capability.
//!
//! The runtime owns the WIT host bindings; an optional extension implements
//! [`ContentProvider`] through [`CapabilityRegistry::register_content_provider`].
//! These plain Rust types mirror the WIT contract without exposing Wasmtime
//! types or depending on any Harmion client crate.
//!
//! # Why this module is not behind `ext-harmion`
//!
//! Only the *host bindings* (`crate::bindings::harmion_content` /
//! `harmion_subscribe`, `crate::harmion_host`) are gated: they are what
//! statically links the concrete `harmion:*` WIT worlds into the core crate.
//! The types here are plain Rust data plus one `async_trait` trait and carry no
//! Harmion dependency. Gating them too would leave
//! [`CapabilityRegistry`] with no method at all: it would degrade into a marker
//! trait with no replacement abstraction, so an extension could not register a
//! provider even when the feature is on. Keeping the trait ungated preserves
//! the generic extension boundary while the feature gates the concrete link.
//!
//! [`CapabilityRegistry::register_content_provider`]:
//! crate::CapabilityRegistry::register_content_provider

use std::sync::Arc;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::extension::CapabilityRegistry;

/// Stable `harmion:content` error categories.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ContentError {
    /// No credential is configured.
    Unauthenticated,
    /// Owner reauthorization is required (missing/expired/revoked credential).
    ReauthRequired,
    /// The current app grant does not permit the operation.
    Forbidden,
    /// Requested Content or original does not exist or is not visible.
    NotFound,
    /// Malformed request or unsupported value.
    InvalidRequest,
    /// An edit token expired or is unknown to this node.
    TokenExpired,
    /// A query/search cursor expired.
    CursorExpired,
    /// A conflict or request-id mismatch prevented the write.
    Conflict,
    /// A response or request exceeds the configured size limit.
    ResponseTooLarge,
    /// Capacity or rate limit exceeded.
    Capacity,
    /// Harmion is unavailable.
    Unavailable,
    /// The operation timed out.
    Timeout,
    /// The node does not support the requested capability.
    Unsupported,
}

impl ContentError {
    /// Stable kebab-case code matching the WIT enum.
    pub fn code(self) -> &'static str {
        match self {
            Self::Unauthenticated => "unauthenticated",
            Self::ReauthRequired => "reauth-required",
            Self::Forbidden => "forbidden",
            Self::NotFound => "not-found",
            Self::InvalidRequest => "invalid-request",
            Self::TokenExpired => "token-expired",
            Self::CursorExpired => "cursor-expired",
            Self::Conflict => "conflict",
            Self::ResponseTooLarge => "response-too-large",
            Self::Capacity => "capacity",
            Self::Unavailable => "unavailable",
            Self::Timeout => "timeout",
            Self::Unsupported => "unsupported",
        }
    }
}

/// Content field reference.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ContentField {
    /// Normal body text.
    Body,
    /// Attribute identified by namespace and key.
    Attribute {
        /// Attribute namespace.
        namespace: String,
        /// Attribute key.
        key: String,
    },
    /// Kind membership.
    Kind(String),
}

/// A field value. Attributes use canonical JSON text for exact decimals.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ContentValue {
    /// Body text.
    Body(String),
    /// Attribute value as JSON text.
    Attribute(String),
    /// Explicitly absent attribute.
    Absent,
    /// Kind membership flag.
    Kind(bool),
}

/// One materialized attribute.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContentAttribute {
    /// Attribute namespace.
    pub namespace: String,
    /// Attribute key.
    pub key: String,
    /// Attribute value as canonical JSON text.
    pub value_json: String,
}

/// Content view returned by reads and subscription events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContentReadView {
    /// Content ID (32 bytes).
    pub id: Vec<u8>,
    /// Body text.
    pub body: String,
    /// Attributes sorted by namespace then key.
    pub attributes: Vec<ContentAttribute>,
    /// Kind names.
    pub kinds: Vec<String>,
    /// Opaque edit token (empty for display-only reads).
    pub edit_token: Vec<u8>,
    /// Creation time (Unix microseconds).
    pub created_at: i64,
    /// Last selected field change (Unix microseconds).
    pub updated_at: i64,
    /// Update ID of the selected body version (32 bytes).
    pub body_update_id: Option<Vec<u8>>,
    /// Publicly visible conflicted fields.
    pub conflicts: Vec<ContentField>,
    /// Deletion conflict flag.
    pub deletion_conflict: bool,
}

/// Field and value pair for create/edit/restore commands.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContentFieldValue {
    /// Target field.
    pub field: ContentField,
    /// New value.
    pub value: ContentValue,
}

/// Field update with explicit replaced versions (resolve command).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContentFieldChange {
    /// Target field.
    pub field: ContentField,
    /// New value.
    pub value: ContentValue,
    /// Version IDs replaced by this change.
    pub replaces: Vec<Vec<u8>>,
}

/// Explicit conflict selection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContentFieldSelection {
    /// Target field.
    pub field: ContentField,
    /// Selected version ID (32 bytes).
    pub version: Vec<u8>,
    /// Version IDs replaced by this selection.
    pub replaces: Vec<Vec<u8>>,
}

/// Field and version pair (restore-from command).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContentFieldVersion {
    /// Target field.
    pub field: ContentField,
    /// Version ID (32 bytes).
    pub version: Vec<u8>,
}

/// Save command mapped from HRQ-v1/v2.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ContentSaveCommand {
    /// Create new Content.
    Create(Vec<ContentFieldValue>),
    /// Edit using an edit token.
    Edit {
        /// Edit token.
        token: Vec<u8>,
        /// Modified fields.
        fields: Vec<ContentFieldValue>,
    },
    /// Explicit conflict resolution.
    Resolve {
        /// Edit token.
        token: Vec<u8>,
        /// Changes with explicit replaced versions.
        changes: Vec<ContentFieldChange>,
    },
    /// Delete Content using an edit token.
    Delete(Vec<u8>),
    /// Keep Content using an edit token.
    Keep(Vec<u8>),
    /// Restore deleted Content.
    Restore {
        /// Edit token.
        token: Vec<u8>,
        /// Restored fields.
        fields: Vec<ContentFieldValue>,
    },
    /// Select candidate versions.
    Select {
        /// Edit token.
        token: Vec<u8>,
        /// Selections.
        selections: Vec<ContentFieldSelection>,
    },
    /// Restore from explicit body and field versions.
    RestoreFrom {
        /// Edit token.
        token: Vec<u8>,
        /// New body text.
        body: String,
        /// Version selections.
        fields: Vec<ContentFieldVersion>,
    },
}

/// Save result and optional resulting view.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContentSaveResult {
    /// Update ID created by this save (32 bytes).
    pub update_id: Vec<u8>,
    /// Edit token for the new basis.
    pub edit_token: Vec<u8>,
    /// Creation time (Unix microseconds).
    pub created_at: i64,
    /// Last selected field change (Unix microseconds).
    pub updated_at: i64,
    /// Publicly visible conflicted fields.
    pub conflicts: Vec<ContentField>,
    /// Deletion conflict flag.
    pub deletion_conflict: bool,
    /// Saved view when it fits the response limit.
    pub view: Option<ContentReadView>,
    /// Set when the view was omitted because it exceeded the response limit.
    pub view_error: Option<String>,
    /// True when conflicts were omitted to stay within the response limit.
    pub conflicts_omitted: bool,
}

/// One operation in a `save-batch` request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContentBatchOperation {
    /// Target Content ID (32 bytes).
    pub content_id: Vec<u8>,
    /// Create, edit, or delete command.
    pub command: ContentSaveCommand,
}

/// Compact per-operation batch receipt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContentBatchItemResult {
    /// Update ID created by this operation.
    pub update_id: Vec<u8>,
    /// Edit token for the new basis.
    pub edit_token: Vec<u8>,
}

/// Atomic batch result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContentBatchResult {
    /// True when all operations were committed.
    pub saved: bool,
    /// Per-operation receipts in request order.
    pub results: Vec<ContentBatchItemResult>,
}

/// Query page.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContentQueryPage {
    /// Items in this page.
    pub items: Vec<ContentReadView>,
    /// Opaque next cursor (32 bytes).
    pub next: Option<Vec<u8>>,
}

/// One candidate value in a conflict view.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContentConflictCandidate {
    /// Candidate value.
    pub value: ContentValue,
    /// Version IDs carrying this value.
    pub versions: Vec<Vec<u8>>,
}

/// Conflict candidates for one field.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContentFieldCandidates {
    /// Conflicted field.
    pub field: ContentField,
    /// Candidate values.
    pub candidates: Vec<ContentConflictCandidate>,
}

/// Conflict detail view.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContentConflictView {
    /// Current view.
    pub view: ContentReadView,
    /// Candidates grouped by field.
    pub candidates: Vec<ContentFieldCandidates>,
    /// True when the Content is deleted.
    pub deleted: bool,
}

/// Search result field detail.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContentSearchItemField {
    /// Searched field.
    pub field: ContentField,
    /// True when at least one term matched in this field.
    pub matched: bool,
    /// Excerpt around the match, or leading visible text.
    pub excerpt: Option<String>,
}

/// One search hit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContentSearchItem {
    /// Content ID (32 bytes).
    pub id: Vec<u8>,
    /// Per-requested-field details in request order.
    pub fields: Vec<ContentSearchItemField>,
}

/// Search result source.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ContentSearchSource {
    /// Local node FTS index.
    Node,
}

/// Search coverage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ContentSearchCoverage {
    /// All visible Content in current credentials' scope on this node.
    All,
}

/// Semantic search availability.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ContentSearchSemantic {
    /// Not available.
    Unavailable,
    /// Being built.
    Building,
    /// Ready.
    Ready,
}

/// Search page.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContentSearchPage {
    /// Hits in this page.
    pub items: Vec<ContentSearchItem>,
    /// Opaque next cursor (32 bytes).
    pub next: Option<Vec<u8>>,
    /// Result source.
    pub source: ContentSearchSource,
    /// Coverage.
    pub coverage: ContentSearchCoverage,
    /// Semantic state.
    pub semantic: ContentSearchSemantic,
}

/// Host-managed subscription trigger event delivered to the guest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubscribeEvent {
    /// True for initial snapshot synchronization events.
    pub snapshot: bool,
    /// True for the final marker of a snapshot sync (possibly empty).
    pub snapshot_end: bool,
    /// True when the host lost its cursor and requests a fresh snapshot.
    pub reset: bool,
    /// Per-subscription sequence number (`0` for snapshot events).
    pub sequence: u64,
    /// Opaque resume cursor from Harmion.
    pub cursor: Vec<u8>,
    /// Upserted Content views.
    pub upserts: Vec<ContentReadView>,
    /// Removed Content IDs.
    pub removes: Vec<Vec<u8>>,
}

/// Implementation supplied by an optional extension for `harmion:content`.
#[async_trait]
pub trait ContentProvider: Send + Sync {
    /// Reads one Content. `edit_tokens = false` is display-only.
    async fn get(&self, id: Vec<u8>, edit_tokens: bool) -> Result<ContentReadView, ContentError>;

    /// Starts a typed query from a JSON condition AST.
    async fn query(
        &self,
        condition_json: String,
        limit: u32,
        edit_tokens: bool,
    ) -> Result<ContentQueryPage, ContentError>;

    /// Continues a query.
    async fn query_next(
        &self,
        cursor: Vec<u8>,
        limit: u32,
        edit_tokens: bool,
    ) -> Result<ContentQueryPage, ContentError>;

    /// Starts a search. `fields = None` uses the node default.
    async fn search(
        &self,
        text: String,
        fields: Option<Vec<ContentField>>,
        condition_json: String,
        limit: u32,
    ) -> Result<ContentSearchPage, ContentError>;

    /// Continues a search.
    async fn search_next(
        &self,
        cursor: Vec<u8>,
        limit: u32,
    ) -> Result<ContentSearchPage, ContentError>;

    /// Saves one Content operation.
    async fn save(
        &self,
        request_id: Vec<u8>,
        content_id: Vec<u8>,
        command: ContentSaveCommand,
    ) -> Result<ContentSaveResult, ContentError>;

    /// Saves an atomic batch (create/edit/delete only).
    async fn save_batch(
        &self,
        request_id: Vec<u8>,
        operations: Vec<ContentBatchOperation>,
    ) -> Result<ContentBatchResult, ContentError>;

    /// Reads conflicts for one Content.
    async fn get_conflicts(
        &self,
        id: Vec<u8>,
        edit_tokens: bool,
    ) -> Result<ContentConflictView, ContentError>;

    /// Uploads an image original and returns a descriptor.
    async fn original_prepare(
        &self,
        content_id: Vec<u8>,
        file_name: String,
        media_type: String,
        bytes: Vec<u8>,
    ) -> Result<Vec<u8>, ContentError>;

    /// Atomically commits prepared image originals with a page save.
    async fn original_commit(
        &self,
        request_id: Vec<u8>,
        content_id: Vec<u8>,
        descriptors: Vec<Vec<u8>>,
        command: ContentSaveCommand,
    ) -> Result<ContentSaveResult, ContentError>;

    /// Downloads an original by Content ID.
    async fn original_open(&self, content_id: Vec<u8>) -> Result<Vec<u8>, ContentError>;
}

/// Capability registry implementation collected by the node for one trigger
/// invocation.
#[derive(Clone, Default)]
pub struct ExtensionCapabilities {
    content_provider: Option<Arc<dyn ContentProvider>>,
}

impl ExtensionCapabilities {
    /// Creates an empty set.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registered content provider, if any.
    pub fn content_provider(&self) -> Option<Arc<dyn ContentProvider>> {
        self.content_provider.clone()
    }

    /// True when no extension capability was registered.
    pub fn is_empty(&self) -> bool {
        self.content_provider.is_none()
    }
}

impl CapabilityRegistry for ExtensionCapabilities {
    fn register_content_provider(&mut self, provider: Arc<dyn ContentProvider>) {
        self.content_provider = Some(provider);
    }
}
