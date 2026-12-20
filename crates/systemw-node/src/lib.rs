//! Core `systemw` node service.
//!
//! This crate wires the local store, Wasmtime runtime boundary, and cluster
//! control plane together. It owns trigger scheduling, per-instance
//! serialization, checkpoint orchestration, handoff orchestration, and
//! extension registration.

pub mod clock;
pub mod cluster_handler;
pub mod config;
mod extension_runtime;
pub mod node;
pub mod runtime_manager;
pub mod service;
pub mod trigger;

pub use config::{NodeConfig, host_node_type};
pub use node::{Node, NodeError, SQLITE_FILE_NAME};
pub use service::{NodeRunSummary, ResolvedInstance};
pub use trigger::{ConfiguredTrigger, TriggerKind, WitExportName, configured_triggers};
