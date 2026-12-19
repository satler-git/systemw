//! Android FFI layer and Kotlin host bridge (Phase 4 scaffold, systemw.md §2.2).
//!
//! Planned responsibility:
//! - expose node lifecycle (on-demand start, background transition, stop) over
//!   JNI/FFI for a thin Kotlin host
//! - receive OS lifecycle events (sleep / termination / network changes) and
//!   trigger graceful handoff
//! - connect to Harmion App API credentials provided by a Bound Service
//! - run Wasmtime on `aarch64-linux-android` via Cranelift JIT or Pulley
//!   (decision pending real-device spike)
//!
//! No FFI symbols are exported yet; this crate only fixes the workspace slot
//! and build artifact kind.

/// Version of the planned FFI ABI scaffold.
pub const ABI_VERSION: u32 = 0;
