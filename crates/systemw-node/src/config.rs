//! Node startup configuration.

use std::path::PathBuf;
use std::time::Duration;

use systemw_domain::{NodeId, NodeType};
use systemw_runtime::RuntimeConfig;

/// Default ownership lease TTL used by the Phase 1 standalone control plane.
pub const DEFAULT_LEASE_TTL_MICROS: u64 = 30_000_000;

/// Configuration for opening a [`crate::Node`].
#[derive(Debug, Clone)]
pub struct NodeConfig {
    /// Stable node identifier.
    pub node_id: NodeId,
    /// Coarse node type of this host.
    pub node_type: NodeType,
    /// Directory holding the SQLite store and node-local state.
    pub data_dir: PathBuf,
    /// Lease TTL for the stand-alone control plane.
    pub lease_ttl_micros: u64,
    /// Wasmtime engine policy (drain timeout, limits).
    pub runtime: RuntimeConfig,
}

impl NodeConfig {
    /// Creates a configuration with default runtime limits and lease TTL.
    pub fn new(node_id: NodeId, data_dir: impl Into<PathBuf>) -> Self {
        Self {
            node_id,
            node_type: host_node_type(),
            data_dir: data_dir.into(),
            lease_ttl_micros: DEFAULT_LEASE_TTL_MICROS,
            runtime: RuntimeConfig::default(),
        }
    }

    /// Overrides the node type (used by Android/FFI hosts and tests).
    pub fn with_node_type(mut self, node_type: NodeType) -> Self {
        self.node_type = node_type;
        self
    }

    /// Overrides the ownership lease TTL.
    pub fn with_lease_ttl_micros(mut self, lease_ttl_micros: u64) -> Self {
        self.lease_ttl_micros = lease_ttl_micros;
        self
    }

    /// Overrides runtime limits.
    pub fn with_runtime(mut self, runtime: RuntimeConfig) -> Self {
        self.runtime = runtime;
        self
    }

    /// Overrides the drain timeout used for resident (`simple`) handlers.
    pub fn with_drain_timeout(mut self, drain_timeout: Duration) -> Self {
        self.runtime.drain_timeout = drain_timeout;
        self
    }
}

/// Host-derived node type for the current target.
pub fn host_node_type() -> NodeType {
    if cfg!(target_os = "android") {
        NodeType::Android
    } else {
        NodeType::Linux
    }
}
