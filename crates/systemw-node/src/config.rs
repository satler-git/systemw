//! Node startup configuration.

use std::path::PathBuf;
use std::time::Duration;

use systemw_domain::{NodeId, NodeType};
use systemw_runtime::RuntimeConfig;
use systemw_runtime::kv::{
    DEFAULT_CHECKPOINT_WARN_AFTER, DEFAULT_CHECKPOINT_WARN_WRITES, KvCheckpointPolicy,
};

/// Default ownership lease TTL used by the Phase 1 standalone control plane.
pub const DEFAULT_LEASE_TTL_MICROS: u64 = 30_000_000;

/// Default number of consecutive dynamic-alarm failures before the host stops
/// applying the exponential backoff and falls back to a low-frequency retry
/// (systemw.md §4.7).
pub const DEFAULT_ALARM_MAX_RETRIES: u32 = 6;
/// Default first alarm retry delay (systemw.md §4.7).
pub const DEFAULT_ALARM_BACKOFF_BASE: Duration = Duration::from_secs(2);
/// Default ceiling for the alarm retry delay (systemw.md §4.7).
pub const DEFAULT_ALARM_BACKOFF_MAX: Duration = Duration::from_secs(300);

/// Default ceiling for the outgoing-HTTP connect phase of one invocation.
///
/// The invocation budget itself lives in `systemw_runtime::RuntimeConfig`; the
/// connect phase is a node-side slice of it. It is a named constant rather than
/// a `RuntimeConfig` field because `systemw-runtime` is outside this change's
/// edit scope, and a `NodeConfig` field could not reach `service.rs` without
/// adding a field to `Node` (also out of scope). The default matches the
/// previous literal exactly.
pub const DEFAULT_HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Default lower bound for the ownership-lease renewal interval.
pub const DEFAULT_LEASE_RENEW_INTERVAL_MIN: Duration = Duration::from_millis(20);
/// Default upper bound for the ownership-lease renewal interval.
pub const DEFAULT_LEASE_RENEW_INTERVAL_MAX: Duration = Duration::from_secs(5);

/// Configurable dynamic-alarm retry policy (systemw.md §4.7).
///
/// The retry budget is `max_retries` consecutive failures; the delay before
/// attempt `n` is `backoff_base * 2^(n-1)` clamped to `backoff_max`. Once the
/// budget is exhausted the host does **not** stop permanently: it keeps
/// retrying at `backoff_max` so a transient failure (for example an Extension
/// that was briefly unavailable) recovers without re-applying the instance or
/// restarting the daemon.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlarmConfig {
    /// Consecutive failures before retries fall back to `backoff_max`.
    pub max_retries: u32,
    /// Delay before the first retry.
    pub backoff_base: Duration,
    /// Maximum delay between retries (also the post-exhaustion interval).
    pub backoff_max: Duration,
}

impl Default for AlarmConfig {
    fn default() -> Self {
        Self {
            max_retries: DEFAULT_ALARM_MAX_RETRIES,
            backoff_base: DEFAULT_ALARM_BACKOFF_BASE,
            backoff_max: DEFAULT_ALARM_BACKOFF_MAX,
        }
    }
}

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
    /// Dynamic-alarm retry policy (systemw.md §4.7).
    pub alarm: AlarmConfig,
    /// Resident `simple` checkpoint-forgotten detection policy
    /// (systemw.md §9).
    pub checkpoint_policy: KvCheckpointPolicy,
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
            alarm: AlarmConfig::default(),
            checkpoint_policy: KvCheckpointPolicy {
                warn_after: DEFAULT_CHECKPOINT_WARN_AFTER,
                warn_writes: DEFAULT_CHECKPOINT_WARN_WRITES,
            },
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

    /// Overrides the dynamic-alarm retry policy.
    pub fn with_alarm_config(mut self, alarm: AlarmConfig) -> Self {
        self.alarm = alarm;
        self
    }

    /// Overrides the resident `simple` checkpoint-forgotten detection policy.
    pub fn with_checkpoint_policy(mut self, policy: KvCheckpointPolicy) -> Self {
        self.checkpoint_policy = policy;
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
