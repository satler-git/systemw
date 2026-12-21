//! Node startup and the shared service handle.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, OnceLock, RwLock, Weak};
use std::time::Duration;

use systemw_cluster::{ClusterError, ClusterNode, ControlPlane, StandaloneControlPlane};
use systemw_domain::{CommittedControl, ExtId, InstanceId, NodeId, NodeType, UnixMicros};
use systemw_protocol::admin::{ADMIN_PROTOCOL_VERSION, ExtensionHealthStatus, NodeStatus};
use systemw_runtime::kv::{KvCheckpointHealthId, KvCheckpointPolicy};
use systemw_runtime::{CompiledComponent, ComponentInterfaces, Extension, HealthStatus, Runtime};
use systemw_store::{Store, StoreError};

use crate::config::{AlarmConfig, NodeConfig};

/// SQLite database file stored under [`NodeConfig::data_dir`].
pub const SQLITE_FILE_NAME: &str = "systemw.sqlite3";
/// Persistent setting key holding the node identity (`node.id`).
///
/// Re-exported from the store, which is the single definition: the atomic
/// [`Store::init_node_identity`] writer lives there.
pub use systemw_store::NODE_ID_SETTING_KEY as NODE_ID_SETTING;
/// Persistent setting key holding the node type (`node.type`).
pub use systemw_store::NODE_TYPE_SETTING_KEY as NODE_TYPE_SETTING;

/// Default minimum residency ("cooldown") of an instance on a node before an
/// automatic, health-driven handoff may move it again (systemw.md §7.5).
///
/// The window starts when the instance is activated here after a handoff, so a
/// flapping extension cannot ping-pong the instance between nodes. Five minutes
/// is the example the specification gives; it is overridable per node through
/// [`Node::set_health_handoff_cooldown`].
pub const DEFAULT_HEALTH_HANDOFF_COOLDOWN: Duration = Duration::from_secs(300);

/// Errors from opening or operating a node.
#[derive(Debug, thiserror::Error)]
pub enum NodeError {
    /// Filesystem failure creating the data directory.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// Local store failure.
    #[error("store error: {0}")]
    Store(#[from] StoreError),
    /// Runtime initialization failure.
    #[error("runtime error: {0}")]
    Runtime(#[from] systemw_runtime::RuntimeError),
    /// The data directory belongs to a different node identity.
    #[error("data directory belongs to node `{stored}`, not configured node `{configured}`")]
    NodeIdMismatch {
        /// Persisted node identifier.
        stored: String,
        /// Configured node identifier.
        configured: String,
    },
    /// The data directory was initialized for a different node type.
    #[error("data directory was initialized for node type `{stored}`, not `{configured}`")]
    NodeTypeMismatch {
        /// Persisted node type.
        stored: String,
        /// Configured node type.
        configured: String,
    },
    /// Manifest parsing or cross-validation failed.
    #[error("manifest error: {0}")]
    Manifest(String),
    /// Referenced object does not exist.
    #[error("not found: {0}")]
    NotFound(String),
    /// Requested operation conflicts with current state.
    #[error("conflict: {0}")]
    Conflict(String),
    /// Artifact staging or verification failed.
    #[error("artifact error: {0}")]
    Artifact(String),
    /// Capability expansion requires owner approval.
    #[error("owner approval is required for the requested capabilities")]
    ApprovalRequired,
    /// The supplied approval does not match the candidate fingerprint.
    #[error("approval fingerprint does not match the candidate capability fingerprint")]
    FingerprintMismatch,
    /// Approval record is malformed (for example missing approver).
    #[error("invalid approval: {0}")]
    InvalidApproval(String),
    /// Component execution trapped or failed.
    #[error("trigger failed: {0}")]
    TriggerFailed(String),
    /// Control-plane operation failed.
    #[error("control plane error: {0}")]
    Control(String),
    /// Temporarily unavailable (for example a handoff proxy hold timeout).
    #[error("service unavailable: {0}")]
    ServiceUnavailable(String),
    /// JSON serialization of internal records failed.
    #[error("serialization error: {0}")]
    Serialization(String),
    /// A configured extension is not available/healthy for placement.
    #[error("extension `{extension}` is unavailable: {reason}")]
    ExtensionUnavailable {
        /// Extension identifier.
        extension: String,
        /// Stable machine-readable reason code (for example `reauth_required`
        /// or `harmion_unreachable`), set by the producer so consumers never
        /// have to parse it out of `reason`.
        code: String,
        /// Stable or human-readable reason (never contains secrets).
        reason: String,
    },
}

impl From<ClusterError> for NodeError {
    fn from(err: ClusterError) -> Self {
        Self::Control(err.to_string())
    }
}

/// Running node service skeleton.
///
/// `Node` owns the local store, the shared Wasmtime engine, and the committed
/// control-plane handle. Extension crates (Phase 2) register themselves via
/// [`Node::register_extension`]; core crates never depend on them.
pub struct Node {
    pub(crate) node_id: NodeId,
    pub(crate) node_type: NodeType,
    pub(crate) data_dir: PathBuf,
    pub(crate) store: Arc<Mutex<Store>>,
    pub(crate) runtime: Runtime,
    pub(crate) control: Arc<dyn ControlPlane>,
    pub(crate) extensions: RwLock<Vec<Arc<dyn Extension>>>,
    pub(crate) compiled: Mutex<HashMap<String, Arc<CompiledComponent>>>,
    pub(crate) inspected: Mutex<HashMap<String, ComponentInterfaces>>,
    pub(crate) instance_locks: Mutex<HashMap<InstanceId, Arc<tokio::sync::Mutex<()>>>>,
    pub(crate) residents:
        Mutex<HashMap<InstanceId, (Arc<AtomicBool>, tokio::task::JoinHandle<()>)>>,
    pub(crate) stopped: Mutex<HashSet<InstanceId>>,
    pub(crate) schedule_last_fired: Mutex<HashMap<(InstanceId, String), i64>>,
    pub(crate) alarm_backoff: Mutex<HashMap<InstanceId, AlarmBackoffState>>,
    /// Configurable dynamic-alarm retry policy (systemw.md §4.7).
    pub(crate) alarm_config: AlarmConfig,
    /// Resident `simple` checkpoint-forgotten detection policy (systemw.md §9).
    pub(crate) checkpoint_policy: KvCheckpointPolicy,
    /// Per-resident-instance checkpoint-health slots, inspected by `tick`.
    pub(crate) checkpoint_health: Mutex<HashMap<InstanceId, KvCheckpointHealthId>>,
    pub(crate) extension_triggers: Mutex<HashMap<InstanceId, Vec<tokio::task::JoinHandle<()>>>>,
    pub(crate) extension_reconcile_lock: Mutex<()>,
    pub(crate) internal_waits: Arc<Mutex<HashMap<InstanceId, Vec<InstanceId>>>>,
    pub(crate) self_ref: OnceLock<Weak<Node>>,
    /// Phase 3 cluster handle, attached after opens when running clustered.
    pub(crate) cluster: RwLock<Option<Arc<ClusterNode>>>,
    /// Admission gate for handoff/unhealthy migration.
    pub(crate) cluster_gate: Mutex<ClusterGate>,
    /// Per-instance activation serialization (RPC activation vs. maintenance
    /// recovery vs. duplicate requests).
    pub(crate) activation_locks: Mutex<HashMap<InstanceId, Arc<tokio::sync::Mutex<()>>>>,
    /// Optimistic local ownership overrides (isolated immediate start),
    /// reconciled with Raft when quorum returns.
    pub(crate) optimistic_owners: RwLock<HashMap<InstanceId, CommittedControl>>,
    /// Ownership lease TTL for optimistic local leases.
    pub(crate) lease_ttl_micros: u64,
    /// Minimum residency applied to automatic health-driven handoffs
    /// (systemw.md §7.5); defaults to [`DEFAULT_HEALTH_HANDOFF_COOLDOWN`].
    pub(crate) health_handoff_cooldown: Mutex<Duration>,
}

/// Per-instance admission gate used by Phase 3 handoff and health migration.
#[derive(Debug, Default)]
pub(crate) struct ClusterGate {
    /// New triggers are rejected while draining/frozen for handoff.
    pub(crate) draining: BTreeSet<InstanceId>,
    /// Local execution is released after a committed handoff.
    pub(crate) frozen: BTreeSet<InstanceId>,
    /// Local extension health is degraded and no healthy target was found.
    pub(crate) unhealthy: BTreeSet<InstanceId>,
    /// Last time a health-driven handoff was attempted while blocked.
    pub(crate) unhealthy_retry_at: HashMap<InstanceId, std::time::Instant>,
    /// Strict replication failed; local execution stays fenced until a full
    /// replica resynchronization succeeds.
    pub(crate) strict_blocked: BTreeSet<InstanceId>,
    /// Last full replica snapshot attempt.
    pub(crate) replica_sync_at: HashMap<InstanceId, std::time::Instant>,
    /// Last package distribution attempt.
    pub(crate) package_sync_at: HashMap<InstanceId, std::time::Instant>,
    /// Last strict-resync attempt while blocked.
    pub(crate) strict_resync_at: HashMap<InstanceId, std::time::Instant>,
    /// Per-instance minimum-residency deadline: an instance activated here
    /// after a handoff is not moved again by an automatic handoff before this
    /// instant (systemw.md §7.5).
    pub(crate) health_handoff_cooldown_until: HashMap<InstanceId, std::time::Instant>,
}

impl ClusterGate {
    /// Drops every per-instance entry.
    ///
    /// Removing an instance has to call this: the maps are only otherwise
    /// pruned when a condition clears or a deadline passes, so an instance that
    /// is gone would keep its id in memory forever.
    pub(crate) fn forget(&mut self, instance: &InstanceId) {
        self.draining.remove(instance);
        self.frozen.remove(instance);
        self.unhealthy.remove(instance);
        self.strict_blocked.remove(instance);
        self.unhealthy_retry_at.remove(instance);
        self.replica_sync_at.remove(instance);
        self.package_sync_at.remove(instance);
        self.strict_resync_at.remove(instance);
        self.health_handoff_cooldown_until.remove(instance);
    }
}

/// Retry state for a failed alarm handler invocation.
#[derive(Debug, Clone, Copy)]
pub(crate) struct AlarmBackoffState {
    pub(crate) attempts: u32,
    /// Next attempt time. Always set: after the configured retry budget the
    /// host keeps retrying at `backoff_max` instead of stopping permanently.
    pub(crate) next_attempt_micros: i64,
}

impl Node {
    /// Opens the data directory, runs migrations, and builds the runtime.
    ///
    /// The node identity and type are persisted in the data directory on
    /// first open and must match on every later open.
    pub fn open(config: NodeConfig) -> Result<Self, NodeError> {
        let control: Arc<dyn ControlPlane> = Arc::new(StandaloneControlPlane::new(
            config.node_id.clone(),
            config.lease_ttl_micros,
        ));
        Self::open_with_control(config, control)
    }

    /// Opens a node with an explicitly supplied control-plane implementation.
    ///
    /// Phase 3's Raft/Iroh control plane is injected here; Phase 1 uses
    /// [`Self::open`] with the stand-alone implementation.
    pub fn open_with_control(
        config: NodeConfig,
        control: Arc<dyn ControlPlane>,
    ) -> Result<Self, NodeError> {
        let existed = config.data_dir.exists();
        std::fs::create_dir_all(&config.data_dir)?;
        #[cfg(unix)]
        if !existed {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&config.data_dir, std::fs::Permissions::from_mode(0o700))?;
        }
        let store = Store::open(config.data_dir.join(SQLITE_FILE_NAME))?;
        // `node.id` and `node.type` are initialized (or verified) atomically:
        // a crash between two separate writes would otherwise let the next
        // boot adopt a different node type.
        let (stored_id, stored_type) =
            store.init_node_identity(config.node_id.as_str(), config.node_type.as_str())?;
        if stored_id != config.node_id.as_str() {
            return Err(NodeError::NodeIdMismatch {
                stored: stored_id,
                configured: config.node_id.to_string(),
            });
        }
        if stored_type != config.node_type.as_str() {
            return Err(NodeError::NodeTypeMismatch {
                stored: stored_type,
                configured: config.node_type.as_str().to_owned(),
            });
        }
        let runtime = Runtime::new(config.runtime)?;
        let lease_ttl_micros = config.lease_ttl_micros;
        let alarm_config = config.alarm;
        let checkpoint_policy = config.checkpoint_policy;
        let mut stopped_set = HashSet::new();
        for record in store.list_instances()? {
            if store
                .get_setting(&stopped_setting_key(&record.instance_id))?
                .as_deref()
                == Some("1")
            {
                stopped_set.insert(record.instance_id);
            }
        }
        Ok(Self {
            node_id: config.node_id,
            node_type: config.node_type,
            data_dir: config.data_dir,
            store: Arc::new(Mutex::new(store)),
            runtime,
            control,
            extensions: RwLock::new(Vec::new()),
            compiled: Mutex::new(HashMap::new()),
            inspected: Mutex::new(HashMap::new()),
            instance_locks: Mutex::new(HashMap::new()),
            residents: Mutex::new(HashMap::new()),
            stopped: Mutex::new(stopped_set),
            schedule_last_fired: Mutex::new(HashMap::new()),
            alarm_backoff: Mutex::new(HashMap::new()),
            alarm_config,
            checkpoint_policy,
            checkpoint_health: Mutex::new(HashMap::new()),
            extension_triggers: Mutex::new(HashMap::new()),
            extension_reconcile_lock: Mutex::new(()),
            internal_waits: Arc::new(Mutex::new(HashMap::new())),
            self_ref: OnceLock::new(),
            cluster: RwLock::new(None),
            cluster_gate: Mutex::new(ClusterGate::default()),
            activation_locks: Mutex::new(HashMap::new()),
            optimistic_owners: RwLock::new(HashMap::new()),
            lease_ttl_micros,
            health_handoff_cooldown: Mutex::new(DEFAULT_HEALTH_HANDOFF_COOLDOWN),
        })
    }

    /// Binds a weak self-reference so instances can route internal HTTP to
    /// sibling instances on this node. Must be called once after wrapping the
    /// node in `Arc`; callers without it get `DestinationNotFound` for
    /// internal mesh requests.
    pub fn bind_self(self: &Arc<Self>) {
        let _ = self.self_ref.set(Arc::downgrade(self));
    }

    /// This node's identifier.
    pub fn node_id(&self) -> &NodeId {
        &self.node_id
    }

    /// Coarse node type (host-derived unless overridden).
    /// Node-local data directory (store, CAS, staged handoff bundles).
    pub fn data_dir(&self) -> &std::path::Path {
        &self.data_dir
    }

    pub fn node_type(&self) -> NodeType {
        self.node_type
    }

    /// Runs a short, synchronous store operation under the local store lock.
    ///
    /// This is deliberately a plain synchronous call: the store is a local
    /// SQLite database, and the contract (systemw.md §9) is about the *lock*,
    /// not about which thread runs the query.
    ///
    /// Requirements on the closure:
    ///
    /// - **Never await, sleep, or do network I/O inside it.** The lock is a
    ///   `std::sync::Mutex` held for the whole closure, and the same lock is
    ///   shared with every other store caller in the process, so a network
    ///   wait here would stall all persistence (systemw.md §9).
    /// - **Keep it short.** Point reads (a setting, one instance row, one
    ///   control row) and single-row writes are the intended shape. Do not
    ///   scan unbounded tables or build large values under the lock.
    ///
    /// Known cost, and why callers do not use `spawn_blocking`: measured on
    /// this tree, point reads are ~11-16 µs and `list_instances` is ~0.4 ms for
    /// 200 instances, so they cannot stall a runtime worker; the writes that
    /// dominate (a single-row `commit_control` / `append_logs` commit with
    /// `synchronous = FULL`) cost ~2 ms, but those are already short and
    /// scattered across the trigger path rather than concentrated in a hot
    /// loop. Wrapping every call in `spawn_blocking` would also need an
    /// `Arc<Node> + 'static` at each of the 75 production call sites (this
    /// method takes `&self`), add a blocking-pool hop per query, and still
    /// serialize on the same mutex, so it would buy no throughput. If the
    /// fsync-bound writes ever need to leave the async workers, the fix is a
    /// dedicated store thread (or batched commits), not a per-call
    /// `spawn_blocking`.
    pub fn with_store<T>(&self, f: impl FnOnce(&mut Store) -> T) -> T {
        let mut guard = self
            .store
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        f(&mut guard)
    }

    /// Sets the minimum residency of an instance that arrives here through a
    /// handoff before an automatic, health-driven handoff may move it again
    /// (systemw.md §7.5).
    ///
    /// The default is [`DEFAULT_HEALTH_HANDOFF_COOLDOWN`] (5 minutes). A zero
    /// duration disables the cooldown. Manual handoffs
    /// (`systemw instance handoff`) are never suppressed. This lives on the
    /// `Node` rather than in `NodeConfig` so it can be adjusted without a
    /// restart; `NodeConfig` is the natural home once it needs to be set from
    /// the command line.
    pub fn set_health_handoff_cooldown(&self, cooldown: Duration) {
        *self
            .health_handoff_cooldown
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = cooldown;
    }

    /// Shared Wasmtime runtime boundary.
    pub fn runtime(&self) -> &Runtime {
        &self.runtime
    }

    /// Committed control-plane handle (Phase 1: stand-alone).
    pub fn control_plane(&self) -> &Arc<dyn ControlPlane> {
        &self.control
    }

    /// Attaches the running Phase 3 cluster node to this service node.
    ///
    /// The cluster must already have been passed to [`Self::open_with_control`]
    /// as the control plane.
    pub fn attach_cluster(&self, cluster: Arc<ClusterNode>) {
        *self
            .cluster
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(cluster);
    }

    /// Returns the attached cluster node, if this node runs clustered.
    pub fn cluster(&self) -> Option<Arc<ClusterNode>> {
        self.cluster
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Reason a new trigger must be rejected, if the gate is closed.
    pub(crate) fn trigger_block_reason(&self, instance_id: &InstanceId) -> Option<&'static str> {
        let gate = self
            .cluster_gate
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if gate.draining.contains(instance_id) {
            Some("instance is draining for handoff")
        } else if gate.frozen.contains(instance_id) {
            Some("instance is frozen after handoff")
        } else if gate.unhealthy.contains(instance_id) {
            Some("instance is blocked because local extension health is degraded")
        } else if gate.strict_blocked.contains(instance_id) {
            Some("instance is fenced because strict replication failed; waiting for replica resync")
        } else {
            None
        }
    }

    /// Returns the local optimistic ownership override when its local lease is
    /// still valid.
    pub(crate) fn optimistic_owner(&self, instance: &InstanceId) -> Option<CommittedControl> {
        let now = UnixMicros::new(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| u64::try_from(d.as_micros()).unwrap_or(u64::MAX))
                .unwrap_or(0),
        );
        let control = self
            .optimistic_owners
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(instance)
            .cloned()?;
        (control.owner == self.node_id && control.lease_until > now).then_some(control)
    }

    /// Returns the per-instance activation mutex, creating it on demand.
    pub(crate) fn activation_lock(&self, instance_id: &InstanceId) -> Arc<tokio::sync::Mutex<()>> {
        Arc::clone(
            self.activation_locks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .entry(instance_id.clone())
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
        )
    }

    /// Returns (creating on first use) the checkpoint-forgotten detector slot
    /// for a resident `simple` instance. The id is what travels to the host
    /// through `KvLimits`; the node keeps it to inspect the slot from `tick`.
    pub(crate) fn checkpoint_health_id(&self, instance_id: &InstanceId) -> KvCheckpointHealthId {
        let mut slots = self
            .checkpoint_health
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(id) = slots.get(instance_id) {
            return *id;
        }
        let id = systemw_runtime::kv::register_checkpoint_health(self.checkpoint_policy);
        slots.insert(instance_id.clone(), id);
        id
    }

    /// Drops the checkpoint-forgotten detector slot for an instance that no
    /// longer runs a resident task, so the process-wide registry stays bounded.
    pub(crate) fn drop_checkpoint_health(&self, instance_id: &InstanceId) {
        let id = self
            .checkpoint_health
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(instance_id);
        if let Some(id) = id {
            systemw_runtime::kv::unregister_checkpoint_health(id);
        }
    }

    /// True when this node may run triggers for the instance based on the
    /// node-local committed control record (standalone nodes always own local
    /// instances).
    pub(crate) fn locally_owns_instance(&self, instance_id: &InstanceId) -> bool {
        if self.cluster().is_none() {
            return true;
        }
        self.with_store(|store| store.load_control(instance_id))
            .ok()
            .flatten()
            .is_some_and(|control| control.owner == self.node_id)
    }

    /// Registers an enabled Extension for this node.
    pub fn register_extension(&self, extension: Arc<dyn Extension>) {
        self.extensions
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(extension);
    }

    /// Registered extensions.
    pub fn extensions(&self) -> Vec<Arc<dyn Extension>> {
        self.extensions
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Looks up a registered extension by identifier.
    pub fn extension(&self, id: &ExtId) -> Option<Arc<dyn Extension>> {
        self.extensions()
            .into_iter()
            .find(|extension| extension.id() == id)
    }

    /// Snapshot for the management API `node_status` response.
    pub fn status(&self) -> NodeStatus {
        let extensions = self.extensions();
        let extension_health = extensions
            .iter()
            .map(|extension| {
                let id = extension.id().to_string();
                match extension.health() {
                    HealthStatus::Ready => ExtensionHealthStatus {
                        extension: id,
                        status: "ready".to_owned(),
                        code: "ok".to_owned(),
                        message: None,
                    },
                    HealthStatus::Degraded(reason) => ExtensionHealthStatus {
                        extension: id,
                        status: "degraded".to_owned(),
                        code: reason.code,
                        message: Some(reason.message),
                    },
                    HealthStatus::Unavailable(reason) => ExtensionHealthStatus {
                        extension: id,
                        status: "unavailable".to_owned(),
                        code: reason.code,
                        message: Some(reason.message),
                    },
                }
            })
            .collect();
        NodeStatus {
            version: env!("CARGO_PKG_VERSION").to_owned(),
            node_id: self.node_id.clone(),
            protocol_version: ADMIN_PROTOCOL_VERSION,
            extensions: extensions
                .iter()
                .map(|extension| extension.id().to_string())
                .collect(),
            extension_health,
        }
    }
}

pub(crate) fn stopped_setting_key(instance_id: &InstanceId) -> String {
    format!("instance.stopped.{instance_id}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use systemw_domain::ExtId;
    use systemw_runtime::{HealthStatus, RuntimeConfig};

    struct FakeExtension {
        id: ExtId,
    }

    impl Extension for FakeExtension {
        fn id(&self) -> &ExtId {
            &self.id
        }

        fn health(&self) -> HealthStatus {
            HealthStatus::Ready
        }
    }

    #[test]
    fn node_opens_and_reports_status() {
        let dir = tempfile::tempdir().unwrap();
        let node_id = NodeId::new("node-a").unwrap();
        let config = NodeConfig::new(node_id.clone(), dir.path()).with_runtime(RuntimeConfig {
            drain_timeout: Duration::from_secs(5),
            ..RuntimeConfig::default()
        });
        let node = Node::open(config).unwrap();
        assert_eq!(node.node_id(), &node_id);
        assert_eq!(
            node.with_store(|store| store.schema_version().unwrap()),
            systemw_store::LATEST_SCHEMA_VERSION
        );
        assert_eq!(
            node.runtime().config().drain_timeout,
            Duration::from_secs(5)
        );

        let status = node.status();
        assert_eq!(status.node_id, node_id);
        assert_eq!(status.protocol_version, ADMIN_PROTOCOL_VERSION);
        assert!(status.extensions.is_empty());

        node.register_extension(Arc::new(FakeExtension {
            id: ExtId::parse("harmion").unwrap(),
        }));
        assert_eq!(node.status().extensions, ["harmion"]);
    }

    #[test]
    fn node_identity_and_type_are_persisted() {
        let dir = tempfile::tempdir().unwrap();
        let node_id = NodeId::new("node-a").unwrap();
        let config = || NodeConfig::new(node_id.clone(), dir.path());

        let node = Node::open(config()).unwrap();
        assert_eq!(node.node_type(), crate::config::host_node_type());
        drop(node);

        // Same identity and type reopen cleanly.
        let reopened = Node::open(config()).unwrap();
        assert_eq!(reopened.node_id(), &node_id);
        drop(reopened);

        let Err(err) = Node::open(NodeConfig::new(NodeId::new("node-b").unwrap(), dir.path()))
        else {
            panic!("reopening with a different node id must fail");
        };
        assert!(matches!(err, NodeError::NodeIdMismatch { .. }));

        let other_type = if crate::config::host_node_type() == NodeType::Linux {
            NodeType::Android
        } else {
            NodeType::Linux
        };
        let Err(err) = Node::open(config().with_node_type(other_type)) else {
            panic!("reopening with a different node type must fail");
        };
        assert!(matches!(err, NodeError::NodeTypeMismatch { .. }));
    }
}
