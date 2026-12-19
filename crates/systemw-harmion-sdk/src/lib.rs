//! Guest-side Harmion extension SDK (systemw.md §6.3).
//!
//! This crate is a thin ergonomics layer over the WIT contracts under `wit/`:
//! a typed Query AST, edit-token carrying save state, idempotent subscription
//! processing helpers, and (`wasm32-wasip3` only) generated bindings and
//! async wrappers for `harmion:content`.

pub mod edit;
pub mod idempotency;
pub mod query;
#[cfg(target_arch = "wasm32")]
pub mod wasm;

pub use edit::{EditSession, MAX_EDIT_TOKEN_BYTES};
pub use idempotency::{Dedupe, MemoryVersionStore, VersionLedger, VersionStore};
pub use query::{AttributePredicate, Condition, OrderOperator, OrderedValue};

/// SDK error.
#[derive(Debug, thiserror::Error)]
pub enum SdkError {
    /// Condition could not be encoded or violates host limits.
    #[error("invalid condition: {0}")]
    InvalidCondition(String),
    /// Identifier or key is malformed.
    #[error("invalid id: {0}")]
    InvalidId(String),
    /// Edit token is empty, oversized, or malformed.
    #[error("invalid edit token: {0}")]
    InvalidEditToken(String),
    /// A view had no `body_update_id` and cannot be deduplicated.
    #[error("view is missing body_update_id")]
    MissingVersionId,
    /// Ordered comparison number is not a valid decimal.
    #[error("invalid decimal number `{0}`")]
    InvalidNumber(String),
    /// Guest KV persistence failed.
    #[error("version store error: {0}")]
    Store(String),
    /// Harmion host call failed (available on wasm32 guests).
    #[cfg(target_arch = "wasm32")]
    #[error("Harmion API error: {0:?}")]
    Api(wasm::content::Error),
}

#[cfg(target_arch = "wasm32")]
impl SdkError {
    /// True when the Harmion host reported `not-found` (for example `get`
    /// on a Content that has not been created yet).
    pub fn is_not_found(&self) -> bool {
        matches!(self, SdkError::Api(wasm::content::Error::NotFound))
    }
}
