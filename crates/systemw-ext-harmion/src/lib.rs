//! Optional Harmion integration Extension (Phase 2, systemw.md §8).
//!
//! Responsibility (one-way dependency on `systemw-runtime` and
//! `systemw-node`; core crates never depend on this crate):
//! - Capability Provider for `harmion:content`, `harmion:subscribe`,
//!   `harmion:interpreter`
//! - Trigger Source for Subscribe-driven invocations
//! - Placement/Health Check against a local `harmiond`
//! - Handoff Hook carrying the Harmion frontier state in `ext_state`
//! - Provisioning Hook verifying node-local Harmion grants and OAuth
//!   credentials (never synchronized between nodes, never returned to guests)

pub mod admin;
pub mod condition;
pub mod config;
pub mod convert;
pub mod credentials;
pub mod extension;
pub mod health;
pub mod manager;
pub mod provider;
pub mod subscribe;

pub use config::declared_wit;

/// Extension identifier used in `[ext.<id>]` and `ext_state`.
pub const EXTENSION_ID: &str = "harmion";
