//! Host runtime boundary for `systemw`.
//!
//! Wasmtime 51 types are confined to this crate; no Wasmtime type appears in
//! the public API. The rest of the workspace talks to [`Runtime`],
//! [`CompiledComponent`], [`KvBuffer`], [`AlarmBuffer`], and the [`Extension`]
//! trait. Component host bindings, trigger runners, and HTTP hooks will be
//! added in the next implementation steps without widening this boundary.

pub mod alarm;
pub mod engine;
pub mod extension;
pub mod kv;

pub use alarm::{AlarmBuffer, AlarmError};
pub use engine::{CompiledComponent, Runtime, RuntimeConfig, RuntimeError};
pub use extension::{
    CapabilityRegistry, Extension, ExtensionConfig, ExtensionContext, ExtensionError, HealthStatus,
    TriggerEvent, TriggerSource,
};
pub use kv::{KeyPage, KvBuffer, KvCheckpoint, KvError, KvLimits};
