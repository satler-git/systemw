//! Node startup and the shared service handle.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, OnceLock, RwLock, Weak};

use systemw_cluster::{ClusterError, ControlPlane, StandaloneControlPlane};
use systemw_domain::{ExtId, InstanceId, NodeId, NodeType};
use systemw_protocol::admin::{ADMIN_PROTOCOL_VERSION, ExtensionHealthStatus, NodeStatus};
use systemw_runtime::{CompiledComponent, ComponentInterfaces, Extension, HealthStatus, Runtime};
use systemw_store::{Store, StoreError};

use crate::config::NodeConfig;

/// SQLite database file stored under [`NodeConfig::data_dir`].
pub const SQLITE_FILE_NAME: &str = "systemw.sqlite3";
/// Persistent setting key holding the node identity.
pub const NODE_ID_SETTING: &str = "node.id";
/// Persistent setting key holding the node type.
pub const NODE_TYPE_SETTING: &str = "node.type";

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
    /// JSON serialization of internal records failed.
    #[error("serialization error: {0}")]
    Serialization(String),
    /// A configured extension is not available/healthy for placement.
    #[error("extension `{extension}` is unavailable: {reason}")]
    ExtensionUnavailable {
        /// Extension identifier.
        extension: String,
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
    pub(crate) extension_triggers: Mutex<HashMap<InstanceId, Vec<tokio::task::JoinHandle<()>>>>,
    pub(crate) extension_reconcile_lock: Mutex<()>,
    pub(crate) internal_waits: Arc<Mutex<HashMap<InstanceId, Vec<InstanceId>>>>,
    pub(crate) self_ref: OnceLock<Weak<Node>>,
}

/// Retry state for a failed alarm handler invocation.
#[derive(Debug, Clone, Copy)]
pub(crate) struct AlarmBackoffState {
    pub(crate) attempts: u32,
    pub(crate) next_attempt_micros: Option<i64>,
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
        match store.get_setting(NODE_ID_SETTING)? {
            Some(stored) => {
                if stored != config.node_id.as_str() {
                    return Err(NodeError::NodeIdMismatch {
                        stored,
                        configured: config.node_id.to_string(),
                    });
                }
            }
            None => store.set_setting(NODE_ID_SETTING, config.node_id.as_str())?,
        }
        match store.get_setting(NODE_TYPE_SETTING)? {
            Some(stored) => {
                if stored != config.node_type.as_str() {
                    return Err(NodeError::NodeTypeMismatch {
                        stored,
                        configured: config.node_type.as_str().to_owned(),
                    });
                }
            }
            None => store.set_setting(NODE_TYPE_SETTING, config.node_type.as_str())?,
        }
        let runtime = Runtime::new(config.runtime)?;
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
            extension_triggers: Mutex::new(HashMap::new()),
            extension_reconcile_lock: Mutex::new(()),
            internal_waits: Arc::new(Mutex::new(HashMap::new())),
            self_ref: OnceLock::new(),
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
    pub fn node_type(&self) -> NodeType {
        self.node_type
    }

    /// Runs a short, synchronous store operation under the local store lock.
    ///
    /// Async callers must wrap this in a blocking worker
    /// (`tokio::task::spawn_blocking`) and must never hold the lock across an
    /// await or network wait (systemw.md §9).
    pub fn with_store<T>(&self, f: impl FnOnce(&mut Store) -> T) -> T {
        let mut guard = self
            .store
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        f(&mut guard)
    }

    /// Shared Wasmtime runtime boundary.
    pub fn runtime(&self) -> &Runtime {
        &self.runtime
    }

    /// Committed control-plane handle (Phase 1: stand-alone).
    pub fn control_plane(&self) -> &Arc<dyn ControlPlane> {
        &self.control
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
