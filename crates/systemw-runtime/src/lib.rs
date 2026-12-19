//! Host runtime boundary for `systemw`.
//!
//! Wasmtime 51 types are confined to this crate; no Wasmtime type appears in
//! the public API. The rest of the workspace talks to [`Runtime`],
//! [`CompiledComponent`], [`KvBuffer`], [`AlarmBuffer`], and the [`Extension`]
//! trait. Component host bindings, trigger runners, and HTTP hooks will be
//! added in the next implementation steps without widening this boundary.

pub mod alarm;
mod bindings;
pub mod content;
pub mod engine;
pub mod extension;
mod harmion_host;
mod host;
mod http_host;
pub mod http_policy;
pub mod internal_http;
pub mod kv;
pub mod run;

pub use alarm::{AlarmBuffer, AlarmError};
pub use content::{
    ContentAttribute, ContentBatchItemResult, ContentBatchOperation, ContentBatchResult,
    ContentConflictCandidate, ContentConflictView, ContentError, ContentField,
    ContentFieldCandidates, ContentFieldChange, ContentFieldSelection, ContentFieldValue,
    ContentFieldVersion, ContentProvider, ContentQueryPage, ContentReadView, ContentSaveCommand,
    ContentSaveResult, ContentSearchCoverage, ContentSearchItem, ContentSearchItemField,
    ContentSearchPage, ContentSearchSemantic, ContentSearchSource, ContentValue,
    ExtensionCapabilities, SubscribeEvent,
};
pub use engine::{CompiledComponent, ComponentInterfaces, Runtime, RuntimeConfig, RuntimeError};
pub use extension::{
    CapabilityRegistry, Extension, ExtensionConfig, ExtensionContext, ExtensionError, HealthReason,
    HealthStatus, TriggerEvent, TriggerSource,
};
pub use kv::{KeyPage, KvBuffer, KvCheckpoint, KvError, KvLimits};

pub use http_policy::{
    HttpEvent, HttpTimeouts, LeaseFence, OutgoingHttpPolicy, SecretHeaderRule, is_forbidden_ip,
};
pub use internal_http::{InternalHttpRequest, InternalHttpResponse, InternalHttpRouter};
pub use run::{
    CheckpointSink, HttpRequestData, HttpResponseData, LogRecord, RunConfig, RunOutcome,
    TriggerInvocation,
};
