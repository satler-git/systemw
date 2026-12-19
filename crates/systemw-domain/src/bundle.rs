//! State Bundle transferred during graceful handoff (systemw.md §7.2).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::{Epoch, ExtId, InstanceId, UnixMicros};

/// Complete state cut of an instance transferred from one owner to the next.
///
/// The lease (`owner`, `epoch`, `lease_until`) is control-plane state and is
/// intentionally not part of the bundle. The bundle carries the committed KV
/// cut at `epoch`, the consumed alarm state, and opaque per-Extension state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateBundle {
    /// Instance this bundle belongs to.
    pub instance_id: InstanceId,
    /// Ownership epoch at which the KV cut was produced.
    pub epoch: Epoch,
    /// Monotonic checkpoint sequence of the KV cut.
    pub kv_seq: u64,
    /// Opaque encoded KV snapshot/WAL cut (`SnapshotOrWal` in systemw.md).
    ///
    /// TODO(phase-1): replace the opaque bytes with the concrete store encoding.
    pub kv_data: Vec<u8>,
    /// Committed dynamic alarm reservation, if any.
    #[serde(default)]
    pub alarm: Option<UnixMicros>,
    /// Extension-specific state produced by `on_freeze`.
    #[serde(default)]
    pub ext_state: BTreeMap<ExtId, Vec<u8>>,
}
