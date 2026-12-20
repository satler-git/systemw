//! Local persistent store for `systemw` (systemw.md §2.2, §4.4, §7).
//!
//! SQLite (via `rusqlite`, bundled) is the single local durable layer:
//! - App revisions and Instance definitions (raw TOML + metadata)
//! - committed KV state with `(epoch, kv_seq)` fencing
//! - dynamic alarm reservations (Phase 1 integration)
//! - Raft control state (Phase 3)
//! - node-local encrypted Secret Store rows (encryption policy lands in Phase 1)
//!
//! Network I/O and long waits must never happen while a write transaction is
//! open (systemw.md §9): the runtime snapshots its KV delta first, this layer
//! performs one short local transaction, and only then does the node layer
//! replicate or wait for ACKs.

pub mod migrations;
pub mod store;

pub use store::{
    AppRevisionRecord, CapabilityApprovalRecord, InstanceCapabilitiesRecord, InstanceRecord,
    KvMeta, LATEST_SCHEMA_VERSION, NODE_ID_SETTING_KEY, NODE_TYPE_SETTING_KEY, Store, StoreError,
    StoredLog,
};
