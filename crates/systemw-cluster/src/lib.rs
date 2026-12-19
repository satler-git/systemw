//! Cluster control-plane boundary for `systemw` (systemw.md §7).
//!
//! ## Scaffold status
//!
//! Phase 1 only needs a single-node cluster. [`control::StandaloneControlPlane`]
//! provides an in-memory implementation of [`control::ControlPlane`] that keeps
//! the node/orchestration layers decoupled from the eventual distributed
//! implementation.
//!
//! Phase 3 will add, strictly inside this crate:
//! - Iroh transport with four ALPN channels (control / state transfer / blobs /
//!   HTTP proxy) and node membership verification beyond encryption
//! - `iroh-blobs` distribution of `.wasm` binaries and static assets
//! - an OpenRaft 0.10.2 adapter (exact pin) hiding all Raft types
//! - committed ownership/epoch/lease transitions (`commit_handoff`, `takeover`,
//!   membership changes via joint consensus), State Bundle transfer, and the
//!   draining HTTP proxy.

pub mod control;

pub use control::{ClusterError, ControlPlane, StandaloneControlPlane};
