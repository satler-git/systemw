//! Guest-side Harmion extension SDK (Phase 2 scaffold, systemw.md §6.3).
//!
//! Planned contents:
//! - typed Harmion Query AST builder
//! - edit-token carrying write wrappers
//! - Subscribe idempotency helper (compare processed revision ID stored in KV
//!   or attributes against the current revision ID)
//!
//! The WIT contracts under `wit/` remain the source of truth for guest
//! bindings; this crate is a thin ergonomics layer only.

/// Placeholder indicating the Phase 2 SDK is not yet implemented.
pub const PHASE: u8 = 2;
