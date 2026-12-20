//! Core `systemw` node service.
//!
//! This crate wires the local store, Wasmtime runtime boundary, and cluster
//! control plane together. The scaffold exposes node startup, extension
//! registration, and status reporting. Trigger scheduling, per-instance
//! serialization, checkpoint orchestration, and handoff orchestration land in
//! Steps 2–3 without changing the crate dependency direction.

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
pub use trigger::TriggerKind;
