//! Iroh cluster node: Raft control plane, membership, handoff, replication
//! and the draining HTTP proxy.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock, Weak};
use std::time::Duration;

use async_trait::async_trait;
use iroh::endpoint::presets;
use iroh::{Endpoint, EndpointAddr, RelayMode, SecretKey};
use iroh_blobs::BlobsProtocol;
use openraft::errors::{ClientWriteError, LinearizableReadError, RaftError};
use openraft::type_config::async_runtime::WatchReceiver;
use openraft::{BasicNode, Raft, ReadPolicy, ServerState};
use serde::{Deserialize, Serialize};
use systemw_domain::{
    ActiveMembership, AlarmUpdate, CommittedControl, ControlState, Epoch, HandoffStage, InstanceId,
    KvDelta, NodeId, UnixMicros,
};
use tokio::sync::Semaphore;

use crate::host::{Artifact, HandoffPackage, HostReadiness, NodeHost, ProxyRequest, ProxyResponse};
use crate::raft::{
    ControlCommand, ControlReply, LogStore, RaftNetworkFactory, RaftTiming, RaftWireRpc,
    StateMachineStore, TypeConfig, WireAppendResult, WireInstallSnapshot, WireSnapshotResponse,
    WireTransferLeaderResponse, WireVoteResponse, node_from_raft, raft_config, raft_id,
};
use crate::transport::{
    ALPN_CONTROL, ALPN_HTTP, ALPN_STATE, PeerDirectory, RPC_TIMEOUT, Transport, WireReply,
    encode_node_addr, endpoint_addr, ok_reply, read_frame, write_frame,
};
use crate::{ClusterError, ControlPlane};

/// QUIC application error code used to reset a bi-directional stream that is
/// refused because the node is already serving [`ClusterConfig::max_streams`]
/// streams concurrently.
///
/// Non-zero so a peer can tell an overload rejection apart from a normal
/// stream error.
const STREAM_OVERLOAD_CODE: u32 = 11;

/// QUIC application error code used to reset a stream whose request or reply
/// exceeded the bounded stream I/O timeout.
const STREAM_TIMEOUT_CODE: u32 = 12;

/// Maximum number of leader-hint redirects `join` follows before treating the
/// hint as unusable and falling back to a timed retry.
const MAX_JOIN_HINT_ATTEMPTS: u32 = 8;

/// Default cap on concurrent inbound cluster connections (see
/// [`ClusterConfig::max_connections`]).
const DEFAULT_MAX_CONNECTIONS: usize = 256;

/// Default cap on concurrently served bi-directional streams (see
/// [`ClusterConfig::max_streams`]).
const DEFAULT_MAX_STREAMS: usize = 1024;

/// What `join` should do after one failed RPC attempt.
#[derive(Debug, PartialEq, Eq)]
enum JoinAttemptOutcome {
    /// Follow the leader hint named by the peer.
    FollowHint(NodeId),
    /// Retry the same target after a bounded backoff.
    Retry,
    /// Stop and report the failure.
    GiveUp,
}

/// Decides how `join` proceeds after a failed attempt.
///
/// The deadline is checked first so a leader hint can never keep the loop
/// spinning past `join_timeout` (for example when two nodes point at each
/// other). Hint-following is also bounded independently of the deadline.
fn join_attempt_outcome(
    leader: &NodeId,
    hint: Option<&str>,
    hints_followed: u32,
    deadline_passed: bool,
) -> JoinAttemptOutcome {
    if deadline_passed {
        return JoinAttemptOutcome::GiveUp;
    }
    if hints_followed >= MAX_JOIN_HINT_ATTEMPTS {
        return JoinAttemptOutcome::Retry;
    }
    match hint
        .and_then(|id| NodeId::new(id).ok())
        .filter(|next| next != leader)
    {
        Some(next) => JoinAttemptOutcome::FollowHint(next),
        None => JoinAttemptOutcome::Retry,
    }
}

/// Validates an inbound `Activate` RPC against the linearizable control state.
///
/// The caller-supplied `committed` payload must be exactly the committed state
/// this node read, so a peer cannot start an instance at a forged epoch or
/// owner. A graceful handoff activation must target the committed handoff
/// target at the `Committed` stage; a non-handoff activation must be for the
/// committed owner with no handoff in progress.
fn validate_activate(
    state: &ControlState,
    node_id: &NodeId,
    committed: &CommittedControl,
    from_handoff: bool,
) -> Result<(), String> {
    if *committed != *state.committed() {
        return Err(
            "Activate committed payload does not match the committed control state".to_owned(),
        );
    }
    if from_handoff {
        let Some(handoff) = state.handoff() else {
            return Err(
                "Activate from_handoff requires a committed handoff in progress".to_owned(),
            );
        };
        if handoff.stage != HandoffStage::Committed {
            return Err(format!(
                "Activate from_handoff requires a Committed handoff, got {:?}",
                handoff.stage
            ));
        }
        if handoff.to != *node_id {
            return Err(format!(
                "Activate from_handoff must target the handoff target `{}`",
                handoff.to
            ));
        }
    } else {
        if state.handoff().is_some() {
            return Err(
                "Activate without from_handoff is not allowed while a handoff is in progress"
                    .to_owned(),
            );
        }
        if state.committed().owner != *node_id {
            return Err(format!(
                "Activate without from_handoff must be for the committed owner `{}`",
                state.committed().owner
            ));
        }
    }
    Ok(())
}

/// Configuration for one cluster node.
#[derive(Debug, Clone)]
pub struct ClusterConfig {
    /// Domain node identifier.
    pub node_id: NodeId,
    /// Directory for node-local cluster state (`raft.sqlite3`, `iroh.key`,
    /// `iroh-blobs/`).
    pub data_dir: PathBuf,
    /// Listen address; defaults to `0.0.0.0:0`.
    pub listen_addr: Option<SocketAddr>,
    /// Use the n0 relay + discovery defaults instead of direct-only Iroh.
    pub use_n0_discovery: bool,
    /// Lease TTL for committed ownership records.
    pub lease_ttl_micros: u64,
    /// Maximum clock skew allowance between nodes.
    pub max_skew_micros: u64,
    /// Maximum time a proxy holds a request during a handoff.
    pub proxy_hold_timeout: Duration,
    /// Raft heartbeat and election timing.
    pub raft_timing: RaftTiming,
    /// Overall budget for `ClusterNode::join`.
    ///
    /// A join is one long leader-side operation (learner add, blocking
    /// catch-up, configuration change), so it is retried within this budget
    /// rather than failing on the first RPC timeout: a transiently slow leader
    /// must not leave a node permanently unable to start.
    pub join_timeout: Duration,
    /// Budget for one control-plane RPC round trip. Defaults to
    /// [`crate::transport::RPC_TIMEOUT`] (15 s).
    pub rpc_timeout: Duration,
    /// Budget for [`ClusterNode::bootstrap`] to wait for a known leader.
    pub bootstrap_leader_timeout: Duration,
    /// Budget to discover the leader before forwarding a membership change or
    /// a forced handoff release to it.
    pub leader_forward_timeout: Duration,
    /// Overall deadline for one client write (`propose`) attempt loop.
    pub propose_timeout: Duration,
    /// Overall deadline for one linearizable control-state read.
    pub linearizable_read_timeout: Duration,
    /// Overall budget for one [`ClusterNode::request_handoff`] call.
    pub handoff_timeout: Duration,
    /// Budget for a peer to acknowledge one replicated checkpoint or snapshot.
    pub replication_ack_timeout: Duration,
    /// Budget for opening a blob connection while staging a handoff.
    pub blob_connect_timeout: Duration,
    /// Budget for a whole blob transfer while staging a handoff.
    pub blob_transfer_timeout: Duration,
    /// Static peer list.
    pub peers: Vec<PeerConfig>,
    /// Optional fixed Iroh secret key (32 bytes). When absent a key is
    /// generated and persisted under `data_dir/iroh.key`.
    pub secret_key: Option<[u8; 32]>,
    /// Optional Raft snapshot threshold (logs since last snapshot).
    pub snapshot_logs: Option<u64>,
    /// Maximum number of inbound cluster connections accepted concurrently.
    ///
    /// Each accepted connection owns one task, so this bounds how many
    /// connection tasks a peer (or any reachable endpoint) can make this node
    /// run. A connection beyond the limit is refused at the QUIC layer rather
    /// than queued, so the refusal costs no task and no growing queue. The
    /// default is far above the steady state (a handful of short-lived RPC
    /// connections per peer) so it is not observable in normal operation.
    pub max_connections: usize,
    /// Maximum number of bi-directional streams served concurrently across all
    /// connections.
    ///
    /// Each accepted stream owns one task, so this bounds how many stream
    /// tasks a peer can make this node run. A stream beyond the limit is reset
    /// immediately rather than queued. The default is far above the steady
    /// state so it is not observable in normal operation.
    pub max_streams: usize,
}

/// A statically configured peer.
#[derive(Debug, Clone)]
pub struct PeerConfig {
    /// Domain node id.
    pub node_id: NodeId,
    /// Iroh endpoint id string.
    pub endpoint_id: String,
    /// Optional direct IP addresses.
    pub direct_addrs: Vec<String>,
}

impl ClusterConfig {
    /// Creates a direct-only local cluster configuration.
    pub fn new(node_id: NodeId, data_dir: impl Into<PathBuf>) -> Self {
        Self {
            node_id,
            data_dir: data_dir.into(),
            listen_addr: None,
            use_n0_discovery: false,
            lease_ttl_micros: 30_000_000,
            max_skew_micros: 1_000_000,
            proxy_hold_timeout: Duration::from_secs(5),
            raft_timing: RaftTiming::default(),
            join_timeout: Duration::from_secs(90),
            rpc_timeout: RPC_TIMEOUT,
            bootstrap_leader_timeout: Duration::from_secs(10),
            leader_forward_timeout: Duration::from_secs(5),
            propose_timeout: Duration::from_secs(10),
            linearizable_read_timeout: Duration::from_secs(10),
            handoff_timeout: Duration::from_secs(20),
            replication_ack_timeout: Duration::from_secs(5),
            blob_connect_timeout: crate::transport::BLOB_CONNECT_TIMEOUT,
            blob_transfer_timeout: crate::transport::BLOB_TRANSFER_TIMEOUT,
            peers: Vec::new(),
            secret_key: None,
            snapshot_logs: None,
            max_connections: DEFAULT_MAX_CONNECTIONS,
            max_streams: DEFAULT_MAX_STREAMS,
        }
    }

    /// Sets the listen address.
    pub fn with_listen_addr(mut self, addr: SocketAddr) -> Self {
        self.listen_addr = Some(addr);
        self
    }

    /// Uses the n0 discovery/relay defaults.
    pub fn with_n0_discovery(mut self, enabled: bool) -> Self {
        self.use_n0_discovery = enabled;
        self
    }

    /// Sets the lease TTL in microseconds.
    pub fn with_lease_ttl_micros(mut self, micros: u64) -> Self {
        self.lease_ttl_micros = micros;
        self
    }

    /// Sets the maximum clock skew allowance.
    pub fn with_max_skew_micros(mut self, micros: u64) -> Self {
        self.max_skew_micros = micros;
        self
    }

    /// Sets the proxy hold timeout.
    pub fn with_proxy_hold_timeout(mut self, timeout: Duration) -> Self {
        self.proxy_hold_timeout = timeout;
        self
    }

    /// Sets the overall budget for [`ClusterNode::join`].
    pub fn with_join_timeout(mut self, timeout: Duration) -> Self {
        self.join_timeout = timeout;
        self
    }

    /// Sets the Raft heartbeat and election timing.
    pub fn with_raft_timing(mut self, timing: RaftTiming) -> Self {
        self.raft_timing = timing;
        self
    }

    /// Sets the default budget for one control-plane RPC round trip.
    pub fn with_rpc_timeout(mut self, timeout: Duration) -> Self {
        self.rpc_timeout = timeout;
        self
    }

    /// Sets the budget for [`ClusterNode::bootstrap`] to wait for a leader.
    pub fn with_bootstrap_leader_timeout(mut self, timeout: Duration) -> Self {
        self.bootstrap_leader_timeout = timeout;
        self
    }

    /// Sets the budget to discover the leader before forwarding a membership
    /// change or a forced handoff release to it.
    pub fn with_leader_forward_timeout(mut self, timeout: Duration) -> Self {
        self.leader_forward_timeout = timeout;
        self
    }

    /// Sets the overall deadline for one client write (`propose`).
    pub fn with_propose_timeout(mut self, timeout: Duration) -> Self {
        self.propose_timeout = timeout;
        self
    }

    /// Sets the overall deadline for one linearizable control-state read.
    pub fn with_linearizable_read_timeout(mut self, timeout: Duration) -> Self {
        self.linearizable_read_timeout = timeout;
        self
    }

    /// Sets the overall budget for one [`ClusterNode::request_handoff`] call.
    pub fn with_handoff_timeout(mut self, timeout: Duration) -> Self {
        self.handoff_timeout = timeout;
        self
    }

    /// Sets the budget for a peer to acknowledge one replicated checkpoint.
    pub fn with_replication_ack_timeout(mut self, timeout: Duration) -> Self {
        self.replication_ack_timeout = timeout;
        self
    }

    /// Sets the blob connection and whole-transfer budgets.
    pub fn with_blob_timeouts(mut self, connect: Duration, transfer: Duration) -> Self {
        self.blob_connect_timeout = connect;
        self.blob_transfer_timeout = transfer;
        self
    }

    /// Sets the Raft snapshot threshold (number of logs).
    pub fn with_snapshot_logs(mut self, logs: u64) -> Self {
        self.snapshot_logs = Some(logs);
        self
    }

    /// Adds a static peer.
    pub fn with_peer(mut self, peer: PeerConfig) -> Self {
        self.peers.push(peer);
        self
    }

    /// Replaces the static peer list.
    pub fn with_peers(mut self, peers: impl IntoIterator<Item = PeerConfig>) -> Self {
        self.peers = peers.into_iter().collect();
        self
    }

    /// Sets a fixed Iroh secret key.
    pub fn with_secret_key(mut self, key: [u8; 32]) -> Self {
        self.secret_key = Some(key);
        self
    }

    /// Sets a fixed Iroh secret key when provided.
    pub fn with_optional_secret(mut self, key: Option<[u8; 32]>) -> Self {
        self.secret_key = key;
        self
    }

    /// Sets the maximum number of concurrently accepted inbound connections.
    ///
    /// Values above [`Semaphore::MAX_PERMITS`] are clamped when the node
    /// starts; a value of zero is treated as one.
    pub fn with_max_connections(mut self, max: usize) -> Self {
        self.max_connections = max;
        self
    }

    /// Sets the maximum number of concurrently served bi-directional streams.
    ///
    /// Values above [`Semaphore::MAX_PERMITS`] are clamped when the node
    /// starts; a value of zero is treated as one.
    pub fn with_max_streams(mut self, max: usize) -> Self {
        self.max_streams = max;
        self
    }
}

/// Returns the Iroh endpoint id string for a secret key.
pub fn endpoint_id_from_secret(secret: &[u8; 32]) -> String {
    SecretKey::from_bytes(secret).public().to_string()
}

/// Generates a new random secret key.
pub fn generate_secret_key() -> [u8; 32] {
    SecretKey::generate().to_bytes()
}

/// Builds an admission semaphore from a configured limit.
///
/// [`Semaphore::new`] panics above [`Semaphore::MAX_PERMITS`], so the value is
/// clamped rather than allowed to panic on the production path, and kept at
/// least one so a zero limit cannot deadlock the node permanently.
fn admission_semaphore(max: usize) -> Arc<Semaphore> {
    Arc::new(Semaphore::new(max.clamp(1, Semaphore::MAX_PERMITS)))
}

/// Reads the local wall clock as control-plane-relative microseconds.
///
/// A clock error is **not** silently mapped to zero: `lease_valid_at(0)` is
/// always true, so treating "unknown time" as the Unix epoch would disable the
/// owner's self-fencing and let an expired owner keep executing. Callers must
/// decide explicitly; every execution gate treats the error as "not
/// executable".
fn try_now_micros() -> Result<UnixMicros, ClusterError> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| UnixMicros::new(d.as_micros().min(u128::from(u64::MAX)) as u64))
        .map_err(|error| {
            ClusterError::InvalidState(format!("local clock is before the Unix epoch: {error}"))
        })
}

fn load_or_create_key(config: &ClusterConfig) -> Result<[u8; 32], ClusterError> {
    if let Some(key) = config.secret_key {
        return Ok(key);
    }
    let path = config.data_dir.join("iroh.key");
    match std::fs::read(&path) {
        Ok(bytes) if bytes.len() == 32 => {
            let mut key = [0u8; 32];
            key.copy_from_slice(&bytes);
            return Ok(key);
        }
        Ok(_) => {
            return Err(ClusterError::Unavailable(format!(
                "invalid Iroh key file {}",
                path.display()
            )));
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(ClusterError::Unavailable(format!("read Iroh key: {error}")));
        }
    }
    let key = generate_secret_key();
    use std::io::Write;
    let tmp = config
        .data_dir
        .join(format!(".iroh.key.tmp-{}", std::process::id()));
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create(true).truncate(true).mode(0o600);
        let mut file = options
            .open(&tmp)
            .map_err(|error| ClusterError::Unavailable(format!("create Iroh key: {error}")))?;
        file.write_all(&key)
            .map_err(|error| ClusterError::Unavailable(format!("write Iroh key: {error}")))?;
        file.sync_all()
            .map_err(|error| ClusterError::Unavailable(format!("sync Iroh key: {error}")))?;
    }
    #[cfg(not(unix))]
    {
        std::fs::write(&tmp, key)
            .map_err(|error| ClusterError::Unavailable(format!("write Iroh key: {error}")))?;
    }
    std::fs::rename(&tmp, &path)
        .map_err(|error| ClusterError::Unavailable(format!("commit Iroh key: {error}")))?;
    Ok(key)
}

/// Outcome of a local Raft client write.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ForwardWriteOutcome {
    /// The command committed and applied on this node.
    Applied(crate::raft::ControlResponse),
    /// This node is not the leader; the known leader (if any).
    NotLeader(Option<String>),
    /// Raft core reported a fatal error.
    Failed(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ArtifactRef {
    digest: String,
    hash: String,
}

/// Bincode-compatible KV delta (internally tagged `KvMutation` cannot be
/// deserialized by non-self-describing formats).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct WireKvDelta {
    mutations: Vec<WireKvMutation>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum WireKvMutation {
    Put { key: String, value: Vec<u8> },
    Delete { key: String },
}

impl From<&KvDelta> for WireKvDelta {
    fn from(delta: &KvDelta) -> Self {
        Self {
            mutations: delta
                .mutations
                .iter()
                .map(|mutation| match mutation {
                    systemw_domain::KvMutation::Put { key, value } => WireKvMutation::Put {
                        key: key.clone(),
                        value: value.clone(),
                    },
                    systemw_domain::KvMutation::Delete { key } => {
                        WireKvMutation::Delete { key: key.clone() }
                    }
                })
                .collect(),
        }
    }
}

impl WireKvDelta {
    fn into_domain(self) -> KvDelta {
        KvDelta::new(
            self.mutations
                .into_iter()
                .map(|mutation| match mutation {
                    WireKvMutation::Put { key, value } => {
                        systemw_domain::KvMutation::Put { key, value }
                    }
                    WireKvMutation::Delete { key } => systemw_domain::KvMutation::Delete { key },
                })
                .collect(),
        )
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct JoinRequest {
    node_id: NodeId,
    endpoint_id: String,
    direct_addrs: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct JoinResponse {
    peers: Vec<MemberInfo>,
}

/// Cluster membership information surfaced to operators.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemberInfo {
    /// Domain node id.
    pub node_id: NodeId,
    /// Iroh endpoint id.
    pub endpoint_id: String,
    /// Direct addresses.
    pub direct_addrs: Vec<String>,
}

/// Cluster status snapshot.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterInfo {
    /// This node.
    pub node_id: NodeId,
    /// Iroh endpoint id.
    pub endpoint_id: String,
    /// Raft role string.
    pub role: String,
    /// Current leader, if known.
    pub leader: Option<NodeId>,
    /// Committed Active Membership (Raft voters).
    pub active_members: Vec<NodeId>,
    /// Known peer endpoints.
    pub peers: Vec<MemberInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) enum ControlRequest {
    Raft(RaftWireRpc),
    ForwardWrite(ControlCommand),
    ReadState(InstanceId),
    Prepare {
        instance: InstanceId,
        source: NodeId,
        metadata: Vec<u8>,
        artifacts: Vec<ArtifactRef>,
    },
    Activate {
        instance: InstanceId,
        committed: CommittedControl,
        from_handoff: bool,
    },
    Discard {
        instance: InstanceId,
    },
    Probe {
        instance: InstanceId,
    },
    Replicate {
        instance: InstanceId,
        epoch: Epoch,
        kv_seq: u64,
        delta: WireKvDelta,
        alarm: Option<AlarmUpdate>,
    },
    ReplicateSnapshot {
        instance: InstanceId,
        epoch: Epoch,
        kv_seq: u64,
        kv: BTreeMap<String, Vec<u8>>,
        alarm: Option<AlarmUpdate>,
    },
    AddMember(JoinRequest),
    RemoveMember {
        node_id: NodeId,
    },
    Join(JoinRequest),
    RegisterPeer(JoinRequest),
    ClusterStatus,
    Handoff {
        instance: InstanceId,
        target: Option<NodeId>,
    },
    /// Operator-forced release of a `Committed` handoff, forwarded to the
    /// leader (the only node allowed to propose `ForceTakeover`).
    ForceRelease {
        instance: InstanceId,
        target: Option<NodeId>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum StateRequest {
    Stage {
        instance: InstanceId,
        epoch: Epoch,
        bundle: Vec<u8>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum ProxyRouteResult {
    Handled(ProxyResponse),
    NotOwner { owner: Option<NodeId> },
    Unavailable(String),
}

/// Error from proxying an HTTP request to the current owner.
#[derive(Debug, Clone)]
pub enum ProxyError {
    /// The handoff did not complete within the hold budget; respond 503 +
    /// `Retry-After`.
    RetryAfter,
    /// The target or owner was unreachable / failed.
    Unavailable(String),
}

/// A running Phase 3 cluster node.
pub struct ClusterNode {
    node_id: NodeId,
    config: ClusterConfig,
    endpoint: Endpoint,
    transport: Arc<Transport>,
    blobs: BlobsProtocol,
    raft: Raft<TypeConfig, StateMachineStore>,
    state_machine: StateMachineStore,
    handler: RwLock<Option<Arc<dyn NodeHost>>>,
    /// Handoffs currently executing in this process (for crash-recovery
    /// distinction by node maintenance).
    local_handoffs: RwLock<BTreeSet<String>>,
    /// Admission control for inbound connections: one permit per connection
    /// task, released when that task ends.
    connections: Arc<Semaphore>,
    /// Admission control for bi-directional streams: one permit per stream
    /// task, released when that task ends.
    streams: Arc<Semaphore>,
    /// Running count of connections refused at the admission limit; drives the
    /// rate-limited warning in [`log_capacity_rejection`].
    conn_rejections: AtomicU64,
    /// Running count of streams refused at the admission limit.
    stream_rejections: AtomicU64,
}

struct LocalHandoffGuard<'a> {
    set: &'a RwLock<BTreeSet<String>>,
    instance: String,
}

impl Drop for LocalHandoffGuard<'_> {
    fn drop(&mut self) {
        self.set
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.instance);
    }
}

impl ClusterNode {
    /// Starts the node: binds Iroh, opens Raft storage, and spawns the accept
    /// loop. The node is not part of a cluster until [`Self::bootstrap`],
    /// [`Self::join`], or membership replication puts it in the Active set.
    pub async fn start(config: ClusterConfig) -> Result<Arc<Self>, ClusterError> {
        std::fs::create_dir_all(&config.data_dir)
            .map_err(|error| ClusterError::Unavailable(format!("create data dir: {error}")))?;
        let key = load_or_create_key(&config)?;
        let secret = SecretKey::from_bytes(&key);
        let builder = if config.use_n0_discovery {
            Endpoint::builder(presets::N0)
        } else {
            Endpoint::builder(presets::Minimal)
                .relay_mode(RelayMode::Disabled)
                .clear_address_lookup()
        };
        let builder = builder.secret_key(secret).alpns(vec![
            ALPN_CONTROL.to_vec(),
            ALPN_STATE.to_vec(),
            ALPN_HTTP.to_vec(),
            iroh_blobs::ALPN.to_vec(),
        ]);
        let bind_addr = config
            .listen_addr
            .unwrap_or_else(|| "0.0.0.0:0".parse().expect("valid default listen addr"));
        let builder = builder
            .bind_addr(bind_addr)
            .map_err(|error| ClusterError::InvalidState(format!("invalid listen addr: {error}")))?;
        let endpoint = builder
            .bind()
            .await
            .map_err(|error| ClusterError::Unavailable(format!("bind Iroh endpoint: {error}")))?;

        let blobs = iroh_blobs::store::fs::FsStore::load(config.data_dir.join("iroh-blobs"))
            .await
            .map_err(|error| ClusterError::Unavailable(format!("open blob store: {error}")))?;
        let peer_entries = config
            .peers
            .iter()
            .map(|peer| {
                endpoint_addr(&peer.endpoint_id, &peer.direct_addrs)
                    .map(|addr| (peer.node_id.clone(), addr))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let peers = Arc::new(PeerDirectory::new(peer_entries));
        let transport = Arc::new(
            Transport::new(endpoint.clone(), peers, blobs)
                .with_rpc_timeout(config.rpc_timeout)
                .with_blob_timeouts(config.blob_connect_timeout, config.blob_transfer_timeout),
        );
        let blobs_protocol = BlobsProtocol::new(&transport.blobs, None);

        let db = crate::raft::RaftDb::open(config.data_dir.join("raft.sqlite3"))?;
        let log_store = LogStore::new(db.clone());
        let state_machine = StateMachineStore::new(db)?;
        let raft = Raft::new(
            raft_id(&config.node_id),
            raft_config(config.snapshot_logs, config.raft_timing)?,
            RaftNetworkFactory::new(Arc::clone(&transport)),
            log_store,
            state_machine.clone(),
        )
        .await
        .map_err(|error| ClusterError::Unavailable(format!("start raft: {error}")))?;

        let connections = admission_semaphore(config.max_connections);
        let streams = admission_semaphore(config.max_streams);

        let node = Arc::new(Self {
            node_id: config.node_id.clone(),
            config,
            endpoint: endpoint.clone(),
            transport,
            blobs: blobs_protocol,
            raft,
            state_machine,
            handler: RwLock::new(None),
            local_handoffs: RwLock::new(BTreeSet::new()),
            connections,
            streams,
            conn_rejections: AtomicU64::new(0),
            stream_rejections: AtomicU64::new(0),
        });
        let weak = Arc::downgrade(&node);
        tokio::spawn(async move {
            accept_loop(weak, endpoint).await;
        });
        Ok(node)
    }

    /// This node's identifier.
    pub fn node_id(&self) -> &NodeId {
        &self.node_id
    }

    /// This node's Iroh endpoint id string.
    pub fn endpoint_id(&self) -> String {
        self.endpoint.id().to_string()
    }

    /// This node's full Iroh address.
    pub fn endpoint_addr(&self) -> EndpointAddr {
        self.endpoint.addr()
    }

    /// Direct IP addresses this node is listening on.
    pub fn direct_addrs(&self) -> Vec<String> {
        self.endpoint
            .addr()
            .addrs
            .iter()
            .filter_map(|addr| match addr {
                iroh::TransportAddr::Ip(socket) => Some(socket.to_string()),
                _ => None,
            })
            .collect()
    }

    /// Attaches the node-service callbacks used by handoff and proxying.
    pub fn attach_host(&self, host: Arc<dyn NodeHost>) {
        *self
            .handler
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(host);
    }

    /// Returns the attached node host, if any.
    pub fn host_handle(&self) -> Result<Arc<dyn NodeHost>, ClusterError> {
        self.handler
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
            .ok_or_else(|| ClusterError::Unavailable("node host is not attached".to_owned()))
    }

    /// Lease TTL configured for committed ownership records.
    pub fn lease_ttl_micros(&self) -> u64 {
        self.config.lease_ttl_micros
    }

    /// True when this processes is currently executing a handoff for the
    /// instance (used to distinguish an active handoff from crash recovery).
    pub fn is_handoff_running(&self, instance: &InstanceId) -> bool {
        self.local_handoffs
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains(instance.as_str())
    }

    /// Asks a target node to discard its staged handoff bundle.
    pub async fn discard_staged_on(&self, target: &NodeId, instance: &InstanceId) {
        let _ = self
            .transport
            .call::<_, ()>(
                target,
                ALPN_CONTROL,
                &ControlRequest::Discard {
                    instance: instance.clone(),
                },
            )
            .await;
    }

    /// Checks that a forwarded control command acts on behalf of the caller
    /// node and is consistent with the current committed handoff state.
    async fn forwarded_write_allowed(
        &self,
        command: &ControlCommand,
        remote: &NodeId,
    ) -> Result<(), String> {
        use ControlCommand as Cmd;
        let instance = match command {
            Cmd::EnsureInitialOwner { instance, .. }
            | Cmd::RenewLease { instance, .. }
            | Cmd::BeginHandoff { instance, .. }
            | Cmd::FinishDrain { instance, .. }
            | Cmd::StageBundle { instance, .. }
            | Cmd::CommitHandoff { instance, .. }
            | Cmd::Activate { instance, .. }
            | Cmd::AbortHandoff { instance, .. }
            | Cmd::Takeover { instance, .. } => instance,
            // Membership commands and the forced handoff release carry no
            // instance (or are leader-only) and are never legitimate as a
            // *forwarded* write: the leader's own membership/recovery path is
            // the only proposer. Rejecting them explicitly keeps a future
            // `ControlCommand` from silently gaining a wildcard fallback.
            Cmd::RemoveMember { .. } | Cmd::ReinstateMember { .. } | Cmd::ForceTakeover { .. } => {
                return Err(
                    "membership and forced-release commands must be proposed by the Raft leader"
                        .to_owned(),
                );
            }
        };
        match command {
            Cmd::EnsureInitialOwner { owner, .. } => {
                if owner != remote {
                    return Err("EnsureInitialOwner must be proposed by the owner".to_owned());
                }
                return Ok(());
            }
            Cmd::RenewLease { owner, .. } => {
                if owner != remote {
                    return Err("RenewLease must be proposed by the owner".to_owned());
                }
            }
            Cmd::Takeover { new_owner, .. } => {
                if new_owner != remote {
                    return Err("Takeover must be proposed by the new owner".to_owned());
                }
            }
            Cmd::BeginHandoff { from, .. } => {
                if from != remote {
                    return Err("BeginHandoff must be proposed by the source".to_owned());
                }
            }
            _ => {}
        }
        let state = self
            .read_state_linearizable(instance)
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("instance `{instance}` has no control state"))?;
        let handoff = state.handoff();
        let allowed = match command {
            Cmd::EnsureInitialOwner { owner, .. } | Cmd::RenewLease { owner, .. } => {
                state.committed().owner == *owner && handoff.is_none()
            }
            Cmd::BeginHandoff { from, .. } => handoff.is_none() && state.committed().owner == *from,
            Cmd::Takeover { new_owner, .. } => {
                handoff.is_none() && state.committed().owner != *new_owner
            }
            Cmd::FinishDrain { .. } | Cmd::StageBundle { .. } | Cmd::AbortHandoff { .. } => {
                handoff.is_some_and(|h| h.from == *remote)
            }
            Cmd::CommitHandoff { .. } => {
                handoff.is_some_and(|h| h.from == *remote || h.to == *remote)
            }
            Cmd::Activate { to, .. } => {
                handoff.is_some_and(|h| h.to == *to && h.to == *remote)
                    || (handoff.is_none() && state.committed().owner == *to)
            }
            // Unreachable: membership and forced-release commands return above.
            // Kept explicit and fail-closed so a future variant cannot inherit
            // an allow.
            Cmd::RemoveMember { .. } | Cmd::ReinstateMember { .. } | Cmd::ForceTakeover { .. } => {
                false
            }
        };
        if allowed {
            Ok(())
        } else {
            Err(format!(
                "node `{remote}` is not authorized to propose this control transition"
            ))
        }
    }

    /// Registers a peer's endpoint address (operator/configuration path).
    pub fn register_peer(
        &self,
        node_id: &NodeId,
        endpoint_id: &str,
        direct_addrs: &[String],
    ) -> Result<(), ClusterError> {
        let addr = endpoint_addr(endpoint_id, direct_addrs)?;
        self.transport.peers.insert(node_id, addr);
        Ok(())
    }

    /// Registers a peer without allowing an existing node identity to be
    /// rebound to a different Iroh endpoint id.
    fn register_peer_compatible(
        &self,
        node_id: &NodeId,
        endpoint_id: &str,
        direct_addrs: &[String],
    ) -> Result<(), ClusterError> {
        let parsed = crate::transport::parse_endpoint_id(endpoint_id)?;
        if let Some(existing) = self.transport.peers.get(node_id.as_str())
            && existing.id != parsed
        {
            return Err(ClusterError::InvalidState(format!(
                "peer `{node_id}` is already bound to a different endpoint id"
            )));
        }
        if let Some(existing_node) = self.transport.peers.node_for_endpoint(&parsed)
            && existing_node != *node_id
        {
            return Err(ClusterError::InvalidState(format!(
                "endpoint id `{endpoint_id}` is already bound to node `{existing_node}`"
            )));
        }
        self.register_peer(node_id, endpoint_id, direct_addrs)
    }

    fn peer_endpoint_id(&self, node_id: &NodeId) -> Option<String> {
        self.transport
            .peers
            .get(node_id.as_str())
            .map(|addr| addr.id.to_string())
    }

    /// Whether `node_id` is in the committed removed set.
    ///
    /// The caller must be the Raft leader. The read is linearizable so a
    /// freshly elected leader cannot answer from a state machine that has not
    /// yet applied a removal entry already present in its log — otherwise a
    /// removed node could slip through the window right after a leader change.
    async fn is_removed_committed(&self, node_id: &NodeId) -> Result<bool, ClusterError> {
        self.raft
            .ensure_linearizable(ReadPolicy::ReadIndex)
            .await
            .map_err(|error| ClusterError::Unavailable(error.to_string()))?;
        Ok(self.state_machine.is_removed(node_id.as_str()))
    }

    /// Initialises a single-node Raft cluster if this node is pristine.
    pub async fn bootstrap(&self) -> Result<(), ClusterError> {
        let initialized = {
            let metrics = self.raft.metrics();
            let guard = metrics.borrow_watched();
            guard
                .membership_config
                .membership()
                .voter_ids()
                .next()
                .is_some()
        };
        if !initialized {
            let mut members = BTreeMap::new();
            members.insert(
                raft_id(&self.node_id),
                // Carry the direct addresses too: Raft persists this with the
                // voter set, and it is the only address information that
                // survives a restart of a dynamically joined peer (see
                // `encode_node_addr`).
                BasicNode::new(encode_node_addr(
                    &self.endpoint.id().to_string(),
                    &self.direct_addrs(),
                )),
            );
            self.raft
                .initialize(members)
                .await
                .map_err(|error| ClusterError::Unavailable(format!("initialize raft: {error}")))?;
        }
        self.wait_for_leader(self.config.bootstrap_leader_timeout)
            .await?;
        Ok(())
    }

    /// Waits for a known leader and returns its node id.
    pub async fn wait_for_leader(&self, timeout: Duration) -> Result<NodeId, ClusterError> {
        // Event-driven on openraft's metrics watch rather than polling a
        // snapshot every 25 ms. The budget and the success condition ("some
        // leader is known") are unchanged, as is the timeout error message.
        let metrics = self
            .raft
            .wait(Some(timeout))
            .metrics(
                |metrics| metrics.current_leader.is_some(),
                "wait_for_leader: a Raft leader is known",
            )
            .await
            .map_err(|_| {
                ClusterError::Unavailable("timed out waiting for a Raft leader".to_owned())
            })?;
        let leader = metrics.current_leader.ok_or_else(|| {
            ClusterError::Unavailable("timed out waiting for a Raft leader".to_owned())
        })?;
        node_from_raft(&leader)
    }

    /// Waits until this node is the Raft leader.
    pub async fn wait_until_leader(&self, timeout: Duration) -> Result<(), ClusterError> {
        // Event-driven on openraft's metrics watch. `is_leader()` is exactly
        // `metrics.state == ServerState::Leader`, so this is the same success
        // condition and the same budget as the polling loop it replaces.
        self.raft
            .wait(Some(timeout))
            .state(
                ServerState::Leader,
                "wait_until_leader: this node is the Raft leader",
            )
            .await
            .map(|_| ())
            .map_err(|_| {
                ClusterError::Unavailable("timed out waiting to become Raft leader".to_owned())
            })
    }

    /// Current committed Raft membership as an [`ActiveMembership`].
    ///
    /// Every voter id must be a valid domain [`NodeId`]. An unparseable id is
    /// reported as an error rather than dropped: this set is the denominator
    /// for strict-replication quorum (`needed = total / 2`), so silently
    /// shrinking it would weaken the majority requirement.
    pub fn active_membership(&self) -> Result<ActiveMembership, ClusterError> {
        let metrics = self.raft.metrics();
        let guard = metrics.borrow_watched();
        let membership = guard.committed_membership_config.membership();
        let voters = membership
            .voter_ids()
            .map(|id| {
                NodeId::new(id.clone()).map_err(|error| {
                    ClusterError::InvalidState(format!(
                        "committed raft voter id `{id}` is not a valid node id: {error}"
                    ))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        ActiveMembership::new(voters).map_err(|error| ClusterError::InvalidState(error.to_string()))
    }

    /// Returns a status snapshot.
    pub async fn cluster_info(&self) -> ClusterInfo {
        let role = match self.raft.metrics().borrow_watched().state {
            ServerState::Leader => "leader",
            ServerState::Follower => "follower",
            ServerState::Candidate => "candidate",
            ServerState::Learner => "learner",
            ServerState::Shutdown => "shutdown",
        };
        let leader = self
            .raft
            .current_leader()
            .await
            .and_then(|id| NodeId::new(id).ok());
        let peers = self
            .transport
            .peers
            .all()
            .into_iter()
            .map(|(node_id, addr)| {
                let direct_addrs = addr
                    .addrs
                    .iter()
                    .filter_map(|a| match a {
                        iroh::TransportAddr::Ip(s) => Some(s.to_string()),
                        _ => None,
                    })
                    .collect();
                MemberInfo {
                    node_id,
                    endpoint_id: addr.id.to_string(),
                    direct_addrs,
                }
            })
            .collect();
        let active_members = self
            .active_membership()
            .map(|members| members.iter().cloned().collect::<Vec<_>>())
            .unwrap_or_default();
        ClusterInfo {
            node_id: self.node_id.clone(),
            endpoint_id: self.endpoint.id().to_string(),
            role: role.to_owned(),
            leader,
            active_members,
            peers,
        }
    }

    /// Stamps the authoritative control-plane time and Active snapshot on a
    /// command before it is proposed.
    ///
    /// Fails closed: if either the local clock or the committed membership
    /// cannot be read, the command is **not** proposed. Proposing with a
    /// missing membership would let the wire-supplied `active` set (chosen by
    /// the forwarding node) act as the authorization input, and proposing with
    /// a zero timestamp would compute a lease deadline from the Unix epoch.
    fn stamp_and_configure(&self, command: &mut ControlCommand) -> Result<(), ClusterError> {
        let now = try_now_micros()?;
        let active = self.active_membership()?;
        command.stamp_control_now(now);
        command.set_active(active);
        Ok(())
    }

    async fn propose_local(&self, mut command: ControlCommand) -> ForwardWriteOutcome {
        if !self.raft.is_leader() {
            return ForwardWriteOutcome::NotLeader(self.raft.current_leader().await);
        }
        if let Err(error) = self.stamp_and_configure(&mut command) {
            return ForwardWriteOutcome::Failed(error.to_string());
        }
        match self.raft.client_write(command).await {
            Ok(response) => ForwardWriteOutcome::Applied(response.data),
            Err(RaftError::APIError(ClientWriteError::ForwardToLeader(forward))) => {
                ForwardWriteOutcome::NotLeader(forward.leader_id)
            }
            Err(error) => ForwardWriteOutcome::Failed(error.to_string()),
        }
    }

    async fn propose(&self, command: ControlCommand) -> Result<ControlReply, ClusterError> {
        let deadline = tokio::time::Instant::now() + self.config.propose_timeout;
        loop {
            if self.raft.is_leader() {
                match self.propose_local(command.clone()).await {
                    ForwardWriteOutcome::Applied(response) => match response.result {
                        Ok(reply) => return Ok(reply),
                        Err(error) => return Err(ClusterError::Rejected(error)),
                    },
                    ForwardWriteOutcome::NotLeader(_) => {}
                    ForwardWriteOutcome::Failed(error) => {
                        return Err(ClusterError::Unavailable(error));
                    }
                }
            } else if let Some(leader) = self.raft.current_leader().await {
                if let Ok(leader_node) = node_from_raft(&leader)
                    && leader_node != self.node_id
                {
                    match self
                        .transport
                        .call::<_, ForwardWriteOutcome>(
                            &leader_node,
                            ALPN_CONTROL,
                            &ControlRequest::ForwardWrite(command.clone()),
                        )
                        .await
                    {
                        Ok(ForwardWriteOutcome::Applied(response)) => match response.result {
                            Ok(reply) => return Ok(reply),
                            Err(error) => return Err(ClusterError::Rejected(error)),
                        },
                        Ok(ForwardWriteOutcome::Failed(error)) => {
                            return Err(ClusterError::Unavailable(error));
                        }
                        Ok(ForwardWriteOutcome::NotLeader(_)) | Err(_) => {}
                    }
                }
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(ClusterError::Unavailable(
                    "no Raft leader or quorum available".to_owned(),
                ));
            }
            // Retry backoff, not a metrics poll: each iteration drives a write
            // or a forwarded RPC, which a metrics watch would not re-drive.
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    }

    /// Linearizable read of the full control state.
    pub async fn read_state_linearizable(
        &self,
        instance: &InstanceId,
    ) -> Result<Option<ControlState>, ClusterError> {
        let deadline = tokio::time::Instant::now() + self.config.linearizable_read_timeout;
        loop {
            if self.raft.is_leader() {
                match self.raft.ensure_linearizable(ReadPolicy::ReadIndex).await {
                    Ok(_) => return Ok(self.state_machine.control_state(instance)),
                    Err(RaftError::APIError(LinearizableReadError::ForwardToLeader(_))) => {}
                    Err(RaftError::APIError(error)) => {
                        return Err(ClusterError::Unavailable(error.to_string()));
                    }
                    Err(RaftError::Fatal(error)) => {
                        return Err(ClusterError::Unavailable(error.to_string()));
                    }
                }
            } else if let Some(leader) = self.raft.current_leader().await {
                if let Ok(leader_node) = node_from_raft(&leader)
                    && leader_node != self.node_id
                {
                    match self
                        .transport
                        .call::<_, Option<ControlState>>(
                            &leader_node,
                            ALPN_CONTROL,
                            &ControlRequest::ReadState(instance.clone()),
                        )
                        .await
                    {
                        Ok(state) => return Ok(state),
                        Err(error) if error.not_leader.is_none() => {
                            return Err(error.into());
                        }
                        Err(_) => {}
                    }
                }
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(ClusterError::Unavailable(
                    "cannot reach a Raft leader for a linearizable read".to_owned(),
                ));
            }
            // Retry backoff, not a metrics poll: each iteration issues a
            // linearizable read or a forwarded read RPC.
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    }

    async fn read_state_leader_only(
        &self,
        instance: &InstanceId,
    ) -> Result<Option<ControlState>, ClusterError> {
        match self.raft.ensure_linearizable(ReadPolicy::ReadIndex).await {
            Ok(_) => Ok(self.state_machine.control_state(instance)),
            Err(RaftError::APIError(LinearizableReadError::ForwardToLeader(forward))) => Err(
                ClusterError::Unavailable(format!("not leader (leader: {:?})", forward.leader_id)),
            ),
            Err(error) => Err(ClusterError::Unavailable(error.to_string())),
        }
    }

    /// Adds a learner and promotes it into the Active Membership via a Raft
    /// (joint) configuration change.
    pub async fn add_member(
        &self,
        node_id: NodeId,
        endpoint_id: &str,
        direct_addrs: &[String],
    ) -> Result<(), ClusterError> {
        self.register_peer_compatible(&node_id, endpoint_id, direct_addrs)?;
        let request = JoinRequest {
            node_id,
            endpoint_id: endpoint_id.to_owned(),
            direct_addrs: direct_addrs.to_vec(),
        };
        if self.raft.is_leader() {
            return self.add_member_local(request).await;
        }
        let leader = self
            .wait_for_leader(self.config.leader_forward_timeout)
            .await?;
        self.transport
            .call::<_, ()>(&leader, ALPN_CONTROL, &ControlRequest::AddMember(request))
            .await
            .map_err(Into::into)
    }

    async fn add_member_local(&self, request: JoinRequest) -> Result<(), ClusterError> {
        if !self.raft.is_leader() {
            return Err(ClusterError::Unavailable(
                "only the Raft leader can change membership".to_owned(),
            ));
        }
        self.raft
            .ensure_linearizable(ReadPolicy::ReadIndex)
            .await
            .map_err(|error| ClusterError::Unavailable(error.to_string()))?;
        for instance in self.state_machine.instances() {
            if let Some(state) = self.state_machine.control_state(&instance)
                && state.handoff().is_some()
            {
                return Err(ClusterError::InvalidState(format!(
                    "instance `{instance}` has a handoff in progress; finish it before changing membership"
                )));
            }
        }
        self.register_peer_compatible(
            &request.node_id,
            &request.endpoint_id,
            &request.direct_addrs,
        )?;
        // Clear any committed removal mark *before* the configuration change.
        // An explicit re-add is an operator decision and must take effect even
        // if `change_membership` then fails: the only residue of a failure is a
        // node that is no longer marked removed but is still not a voter, which
        // is exactly the state the operator asked for and which a retry (or a
        // normal `Join`) can complete. Clearing it after the change instead
        // would leave a member that can never re-join if the clear failed.
        self.propose(ControlCommand::ReinstateMember {
            node_id: request.node_id.clone(),
        })
        .await?;
        let target = raft_id(&request.node_id);
        self.raft
            .add_learner(
                target.clone(),
                // Persist the joiner's direct addresses with its voter entry so
                // a restart can reach it without `--cluster-peer` and without
                // Iroh discovery (see `encode_node_addr`).
                BasicNode::new(encode_node_addr(
                    &request.endpoint_id,
                    &request.direct_addrs,
                )),
                true,
            )
            .await
            .map_err(|error| ClusterError::Unavailable(format!("add_learner: {error}")))?;
        let current = self.active_membership()?;
        let mut voters: BTreeSet<String> = current.iter().map(raft_id).collect();
        voters.insert(target);
        self.raft
            .change_membership(voters, false)
            .await
            .map_err(|error| ClusterError::Unavailable(format!("change_membership: {error}")))?;
        // Tell every member about the new peer's addresses so any future
        // leader can reach it.
        let peers = self.transport.peers.all();
        for (peer_id, _) in peers {
            if peer_id == self.node_id || peer_id == request.node_id {
                continue;
            }
            if let Err(error) = self
                .transport
                .call::<_, ()>(
                    &peer_id,
                    ALPN_CONTROL,
                    &ControlRequest::RegisterPeer(request.clone()),
                )
                .await
            {
                tracing::warn!(
                    peer = %peer_id,
                    node = %request.node_id,
                    error = %error.message,
                    "failed to propagate new peer registration"
                );
            }
        }
        Ok(())
    }

    /// Removes a non-owner node from the Active Membership.
    pub async fn remove_member(&self, node_id: &NodeId) -> Result<(), ClusterError> {
        if self.raft.is_leader() {
            return self.remove_member_local(node_id).await;
        }
        let leader = self
            .wait_for_leader(self.config.leader_forward_timeout)
            .await?;
        self.transport
            .call::<_, ()>(
                &leader,
                ALPN_CONTROL,
                &ControlRequest::RemoveMember {
                    node_id: node_id.clone(),
                },
            )
            .await
            .map_err(Into::into)
    }

    async fn remove_member_local(&self, node_id: &NodeId) -> Result<(), ClusterError> {
        if !self.raft.is_leader() {
            return Err(ClusterError::Unavailable(
                "only the Raft leader can change membership".to_owned(),
            ));
        }
        // Use a linearizable view before changing membership.
        self.raft
            .ensure_linearizable(ReadPolicy::ReadIndex)
            .await
            .map_err(|error| ClusterError::Unavailable(error.to_string()))?;
        for instance in self.state_machine.instances() {
            if let Some(state) = self.state_machine.control_state(&instance) {
                // Only a handoff this node is a party to blocks its removal.
                // An unrelated instance's in-progress handoff must not stop an
                // operator from removing a different node.
                if let Some(handoff) = state.handoff()
                    && (handoff.from == *node_id || handoff.to == *node_id)
                {
                    return Err(ClusterError::InvalidState(format!(
                        "node `{node_id}` is part of the handoff in progress for instance `{instance}`; finish or force-release it before changing membership"
                    )));
                }
                if state.committed().owner == *node_id {
                    return Err(ClusterError::InvalidState(format!(
                        "node `{node_id}` still owns instance `{instance}`; complete handoff first"
                    )));
                }
            }
        }
        let current = self.active_membership()?;
        let target = raft_id(node_id);
        let voters: BTreeSet<String> = current
            .iter()
            .map(raft_id)
            .filter(|id| id != &target)
            .collect();
        if voters.is_empty() {
            return Err(ClusterError::InvalidState(
                "cannot remove the last Active member".to_owned(),
            ));
        }
        // Commit the removal mark to the replicated state machine *before*
        // changing Raft membership. The order is fail-closed:
        //  * Removing the voter first would open a window — until the mark
        //    committed — in which the node is no longer a voter but not yet
        //    denied, so it could `Join` straight back. A crash or a failed
        //    proposal in that window is exactly the bug this mark prevents.
        //  * Committing the mark first means the only residue of a later
        //    failure is a node that is still a voter but is marked removed.
        //    That is fail-closed (it can never re-join) and repairable: the
        //    operator re-runs `remove_member`, which is idempotent, or
        //    explicitly re-adds the node.
        self.propose(ControlCommand::RemoveMember {
            node_id: node_id.clone(),
        })
        .await?;
        self.raft
            .change_membership(voters, false)
            .await
            .map_err(|error| ClusterError::Unavailable(format!("change_membership: {error}")))?;
        Ok(())
    }

    /// Joins an existing cluster through the given leader node. The leader
    /// must already know this node's endpoint id (or learn it from this RPC)
    /// and this node must know the leader's endpoint address.
    pub async fn join(&self, leader: &NodeId) -> Result<(), ClusterError> {
        let request = JoinRequest {
            node_id: self.node_id.clone(),
            endpoint_id: self.endpoint_id(),
            direct_addrs: self.direct_addrs(),
        };
        // The leader's work for one `Join` (learner add, blocking catch-up,
        // configuration change) can outlast the default RPC budget on a loaded
        // host or with a large log to replicate. Retry within a bounded budget
        // instead of leaving this node unable to start: the leader-side handler
        // is idempotent for a node that is already a member, so a retry after a
        // lost reply is safe.
        let deadline = tokio::time::Instant::now() + self.config.join_timeout;
        let rpc_timeout = self.config.rpc_timeout.max(Duration::from_secs(30));
        let mut attempts: u32 = 0;
        // The node named by the caller may not be the leader any more: a
        // restarted node joins through a `--cluster-join` target that was
        // written when the cluster looked different, and leadership can move
        // while it is down. A follower answers `NotLeader(Some(leader))`, so
        // follow that hint instead of retrying a node that can never serve the
        // join -- otherwise the restart blocks for the whole `join_timeout`.
        let mut leader = leader.clone();
        let mut hints_followed: u32 = 0;
        let response: JoinResponse = loop {
            attempts += 1;
            match self
                .transport
                .call_with_timeout(
                    &leader,
                    None,
                    ALPN_CONTROL,
                    &ControlRequest::Join(request.clone()),
                    rpc_timeout,
                )
                .await
            {
                Ok(response) => break response,
                Err(error) => {
                    let deadline_passed = tokio::time::Instant::now() >= deadline;
                    match join_attempt_outcome(
                        &leader,
                        error.not_leader.as_deref(),
                        hints_followed,
                        deadline_passed,
                    ) {
                        JoinAttemptOutcome::FollowHint(next) => {
                            hints_followed += 1;
                            tracing::info!(
                                previous = %leader,
                                next = %next,
                                attempt = attempts,
                                "join target is not the leader; following the leader hint"
                            );
                            leader = next;
                            // Bounded backoff so two nodes that disagree about
                            // who leads cannot make this loop spin.
                            tokio::time::sleep(Duration::from_millis(100)).await;
                        }
                        JoinAttemptOutcome::GiveUp => {
                            return Err(ClusterError::Unavailable(format!(
                                "join with `{leader}` failed after {attempts} attempts within {:?}: {}",
                                self.config.join_timeout, error.message
                            )));
                        }
                        JoinAttemptOutcome::Retry => {
                            tracing::warn!(
                                leader = %leader,
                                attempt = attempts,
                                error = %error.message,
                                "cluster join attempt failed; retrying"
                            );
                            tokio::time::sleep(Duration::from_secs(1)).await;
                        }
                    }
                }
            }
        };
        for member in response.peers {
            self.register_peer(&member.node_id, &member.endpoint_id, &member.direct_addrs)?;
        }
        Ok(())
    }

    /// Executes the five-step graceful handoff of `instance` to `target` (or
    /// to the first eligible Active member when `target` is `None`).
    pub async fn handoff(
        &self,
        instance: &InstanceId,
        target: Option<NodeId>,
    ) -> Result<CommittedControl, ClusterError> {
        let _handoff_guard = {
            self.local_handoffs
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(instance.as_str().to_owned());
            LocalHandoffGuard {
                set: &self.local_handoffs,
                instance: instance.as_str().to_owned(),
            }
        };
        let state = self
            .read_state_linearizable(instance)
            .await?
            .ok_or_else(|| ClusterError::NotFound(instance.clone()))?;
        let source = self.node_id.clone();
        let observed = state.committed().clone();
        if observed.owner != source {
            return Err(ClusterError::NotOwner {
                expected: observed.owner,
                actual: source,
            });
        }
        if state.handoff().is_some() {
            return Err(ClusterError::InvalidState(
                "handoff already in progress".to_owned(),
            ));
        }
        let active = self.active_membership()?;
        let host = self.host_handle()?;
        let package: HandoffPackage = host
            .export_package(instance)
            .await
            .map_err(ClusterError::Rejected)?;
        let mut artifact_refs = Vec::new();
        for artifact in &package.artifacts {
            let hash = self
                .transport
                .add_blob(
                    &format!("artifact-{}", artifact.digest),
                    artifact.bytes.clone(),
                )
                .await?;
            artifact_refs.push(ArtifactRef {
                digest: artifact.digest.clone(),
                hash: hash.to_hex(),
            });
        }
        let candidates: Vec<NodeId> = match target {
            Some(target) => vec![target],
            None => active
                .iter()
                .filter(|node| **node != source)
                .cloned()
                .collect(),
        };
        if candidates.is_empty() {
            return Err(ClusterError::InvalidState(
                "no eligible handoff target".to_owned(),
            ));
        }
        let mut chosen = None;
        let mut last_reason = "no node could host the instance".to_owned();
        for candidate in candidates {
            if candidate == source || !active.contains(&candidate) {
                continue;
            }
            let readiness: HostReadiness = match self
                .transport
                .call(
                    &candidate,
                    ALPN_CONTROL,
                    &ControlRequest::Prepare {
                        instance: instance.clone(),
                        source: source.clone(),
                        metadata: package.metadata.clone(),
                        artifacts: artifact_refs.clone(),
                    },
                )
                .await
            {
                Ok(readiness) => readiness,
                Err(error) => {
                    // One unreachable candidate must not abort the whole
                    // handoff; keep looking for a healthy one.
                    last_reason = error.message;
                    continue;
                }
            };
            match readiness {
                HostReadiness::Ready => {
                    chosen = Some(candidate);
                    break;
                }
                HostReadiness::Unavailable(reason) => last_reason = reason,
            }
        }
        let Some(target_node) = chosen else {
            return Err(ClusterError::Rejected(format!(
                "handoff prepare failed: {last_reason}"
            )));
        };

        // Step 2: Draining. Lease renewal may have committed while Prepare
        // was running, so re-read the linearizable view and retry a few times
        // until BeginHandoff succeeds with the current observed lease.
        let mut observed = observed;
        let mut began = false;
        let mut last_error = None;
        for _ in 0..10 {
            let fresh = self
                .read_state_linearizable(instance)
                .await?
                .ok_or_else(|| ClusterError::NotFound(instance.clone()))?;
            if fresh.committed().owner != source || fresh.handoff().is_some() {
                return Err(ClusterError::InvalidState(
                    "ownership or handoff state changed during prepare".to_owned(),
                ));
            }
            observed = fresh.committed().clone();
            let local_now = try_now_micros()?;
            match self
                .begin_handoff(instance, &source, &target_node, &observed, local_now)
                .await
            {
                Ok(()) => {
                    began = true;
                    break;
                }
                Err(error) => {
                    last_error = Some(error);
                    // Retry backoff for a write attempt (up to 10), not a
                    // metrics poll: the loop re-proposes `BeginHandoff`.
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            }
        }
        if !began {
            return Err(last_error
                .unwrap_or_else(|| ClusterError::Rejected("failed to begin handoff".to_owned())));
        }

        // Step 3: freeze local state.
        let epoch = observed.epoch;
        let bundle = match host.freeze_instance(instance, epoch).await {
            Ok(bundle) => bundle,
            Err(error) => {
                let _ = self.abort_and_resume(instance, &observed).await;
                return Err(ClusterError::Rejected(format!(
                    "drain/freeze failed: {error}"
                )));
            }
        };
        if let Err(error) = self.finish_drain(instance, &source).await {
            let _ = self.abort_and_resume(instance, &observed).await;
            return Err(error);
        }

        // Step 4: transfer the State Bundle over the state ALPN. The wait for
        // `on_before_resume` (for example Harmion frontier catch-up) must fit
        // inside the proxy hold budget; on timeout the handoff is aborted
        // before Commit.
        let stage_result = match tokio::time::timeout(
            self.config.proxy_hold_timeout.max(Duration::from_secs(1)),
            self.transport.call::<_, ()>(
                &target_node,
                ALPN_STATE,
                &StateRequest::Stage {
                    instance: instance.clone(),
                    epoch,
                    bundle,
                },
            ),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => Err(crate::transport::RpcCallError {
                message: "state transfer / on_before_resume exceeded the hold budget".to_owned(),
                not_leader: None,
            }),
        };
        if let Err(error) = stage_result {
            let _ = self.discard_on_target(&target_node, instance).await;
            let _ = self.abort_and_resume(instance, &observed).await;
            return Err(error.into());
        }
        if let Err(error) = self.stage_bundle(instance, &target_node).await {
            let _ = self.discard_on_target(&target_node, instance).await;
            let _ = self.abort_and_resume(instance, &observed).await;
            return Err(error);
        }

        // Step 5 (Commit): single ownership switch point.
        let committed = match self.commit_handoff(instance, &observed).await {
            Ok(committed) => committed,
            Err(error) => {
                let _ = self.discard_on_target(&target_node, instance).await;
                let _ = self.abort_and_resume(instance, &observed).await;
                return Err(error);
            }
        };

        // Step 5 (Resume & Release): target activates; source fences.
        let activation = self
            .transport
            .call::<_, ()>(
                &target_node,
                ALPN_CONTROL,
                &ControlRequest::Activate {
                    instance: instance.clone(),
                    committed: committed.clone(),
                    from_handoff: true,
                },
            )
            .await;
        if let Err(error) = activation {
            let _ = host.release_instance(instance, committed.clone()).await;
            return Err(ClusterError::Unavailable(format!(
                "ownership committed to `{target_node}` but activation failed: {}",
                error.message
            )));
        }
        if let Err(error) = host.release_instance(instance, committed.clone()).await {
            tracing::warn!(
                instance = %instance,
                error = %error,
                "source release failed after committed handoff"
            );
        }
        Ok(committed)
    }

    /// Operator-forced release of a `Committed` handoff whose target is lost.
    ///
    /// Once a handoff committed, only the target can clear it by activating.
    /// If the target is permanently gone, the instance can neither start nor be
    /// handed off, and the dead node cannot even be removed from the Active
    /// set. This commits [`ControlCommand::ForceTakeover`], which deliberately
    /// skips the lease/skew guard (the operator confirmed the target is lost)
    /// and advances the epoch so a returning target is fenced.
    ///
    /// `new_owner` defaults to the handoff source, falling back to any Active
    /// member other than the lost target.
    pub async fn force_release_handoff(
        &self,
        instance: &InstanceId,
        new_owner: Option<NodeId>,
    ) -> Result<CommittedControl, ClusterError> {
        // `ForceTakeover` is leader-only (like the membership commands), so a
        // follower forwards the request to the leader rather than proposing it
        // as a forwarded write, which the leader rejects by design.
        if self.raft.is_leader() {
            return self.force_release_handoff_local(instance, new_owner).await;
        }
        let leader = self
            .wait_for_leader(self.config.leader_forward_timeout)
            .await?;
        let committed = self
            .transport
            .call::<_, CommittedControl>(
                &leader,
                ALPN_CONTROL,
                &ControlRequest::ForceRelease {
                    instance: instance.clone(),
                    target: new_owner,
                },
            )
            .await
            .map_err(ClusterError::from)?;
        // The leader already activates the new owner as part of its local
        // force-release. Doing it again here would double-activate the new
        // owner (and fail when this follower is not that owner).
        Ok(committed)
    }

    /// Leader-local implementation of [`Self::force_release_handoff`].
    async fn force_release_handoff_local(
        &self,
        instance: &InstanceId,
        new_owner: Option<NodeId>,
    ) -> Result<CommittedControl, ClusterError> {
        if !self.raft.is_leader() {
            return Err(ClusterError::Unavailable(
                "only the Raft leader can force-release a committed handoff".to_owned(),
            ));
        }
        let state = self
            .read_state_linearizable(instance)
            .await?
            .ok_or_else(|| ClusterError::NotFound(instance.clone()))?;
        let handoff = state
            .handoff()
            .cloned()
            .ok_or_else(|| ClusterError::InvalidState("no handoff in progress".to_owned()))?;
        if handoff.stage != systemw_domain::HandoffStage::Committed {
            return Err(ClusterError::InvalidState(
                "handoff is not committed; abort or wait for it instead".to_owned(),
            ));
        }
        let active = self.active_membership()?;
        let chosen = match new_owner {
            Some(node) => {
                if !active.contains(&node) {
                    return Err(ClusterError::InvalidState(format!(
                        "node `{node}` is not an active member"
                    )));
                }
                node
            }
            None => {
                // Prefer the original owner: it already holds the instance's
                // package and state, so recovery needs no re-staging. Fall
                // back to any Active member that is not the lost target.
                if active.contains(&handoff.from) {
                    handoff.from.clone()
                } else {
                    active
                        .iter()
                        .find(|node| **node != handoff.to)
                        .cloned()
                        .ok_or_else(|| {
                            ClusterError::InvalidState(
                                "no eligible new owner for the forced release".to_owned(),
                            )
                        })?
                }
            }
        };
        let observed = state.committed().clone();
        let reply = self
            .propose(ControlCommand::ForceTakeover {
                instance: instance.clone(),
                new_owner: chosen,
                active,
                observed,
                control_now: UnixMicros::ZERO,
                lease_ttl_micros: self.config.lease_ttl_micros,
            })
            .await?;
        let committed = match reply {
            ControlReply::Committed(committed) => committed,
            _ => {
                return Err(ClusterError::InvalidState(
                    "unexpected reply for force_release_handoff".to_owned(),
                ));
            }
        };
        self.activate_forced_owner(instance, &committed).await?;
        Ok(committed)
    }

    /// Activates `instance` on its new owner after a forced release.
    ///
    /// A forced release clears the handoff, so the new owner's maintenance loop
    /// cannot recognise the instance as a stuck handoff: its `stopped` flag
    /// (set by the original source's `release_instance`) would never be
    /// cleared and the instance would stay down. The releasing node therefore
    /// has to tell the new owner to start, exactly as the graceful-handoff path
    /// does after Commit.
    ///
    /// Only the new owner may start the instance, so when this node is not the
    /// owner it asks the owner to start it over the control ALPN. A failed
    /// activation is reported as an error naming that node, because ownership
    /// has already moved and the operator needs to know the instance is still
    /// down.
    async fn activate_forced_owner(
        &self,
        instance: &InstanceId,
        committed: &CommittedControl,
    ) -> Result<(), ClusterError> {
        let host = self.host_handle()?;
        if committed.owner == self.node_id {
            return host
                .activate_instance(instance, committed.clone(), false)
                .await
                .map_err(ClusterError::Rejected);
        }
        self.transport
            .call::<_, ()>(
                &committed.owner,
                ALPN_CONTROL,
                &ControlRequest::Activate {
                    instance: instance.clone(),
                    committed: committed.clone(),
                    from_handoff: false,
                },
            )
            .await
            .map_err(|error| {
                ClusterError::Unavailable(format!(
                    "ownership force-released to `{}` but activating it failed: {}",
                    committed.owner, error.message
                ))
            })
    }

    /// Requests a graceful handoff; when this node is not the current owner
    /// the request is forwarded to the owner over the control ALPN.
    pub async fn request_handoff(
        &self,
        instance: &InstanceId,
        target: Option<NodeId>,
    ) -> Result<CommittedControl, ClusterError> {
        let deadline = tokio::time::Instant::now() + self.config.handoff_timeout;
        loop {
            let state = self
                .read_state_linearizable(instance)
                .await?
                .ok_or_else(|| ClusterError::NotFound(instance.clone()))?;
            let owner = state.committed().owner.clone();
            if owner == self.node_id {
                return self.handoff(instance, target).await;
            }
            let result = self
                .transport
                .call::<_, CommittedControl>(
                    &owner,
                    ALPN_CONTROL,
                    &ControlRequest::Handoff {
                        instance: instance.clone(),
                        target: target.clone(),
                    },
                )
                .await;
            match result {
                Ok(committed) => return Ok(committed),
                Err(error) if error.not_leader.is_some() => {}
                Err(error) => {
                    if tokio::time::Instant::now() >= deadline {
                        return Err(ClusterError::Unavailable(format!(
                            "handoff request to owner `{owner}` failed: {}",
                            error.message
                        )));
                    }
                }
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(ClusterError::Unavailable(
                    "timed out requesting handoff from the owner".to_owned(),
                ));
            }
            // Retry poll interval: an implementation detail, not a threshold.
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn abort_and_resume(
        &self,
        instance: &InstanceId,
        observed: &CommittedControl,
    ) -> Result<(), ClusterError> {
        self.abort_handoff(instance, observed).await?;
        let host = self.host_handle()?;
        host.resume_after_abort(instance)
            .await
            .map_err(ClusterError::Rejected)
    }

    async fn discard_on_target(&self, target: &NodeId, instance: &InstanceId) {
        let _ = self
            .transport
            .call::<_, ()>(
                target,
                ALPN_CONTROL,
                &ControlRequest::Discard {
                    instance: instance.clone(),
                },
            )
            .await;
    }

    /// Replicates one checkpoint delta to a strict-replication quorum of the
    /// committed Active Membership (self counts as one acknowledgement).
    pub async fn replicate_checkpoint(
        &self,
        instance: &InstanceId,
        epoch: Epoch,
        kv_seq: u64,
        delta: &KvDelta,
        alarm: Option<AlarmUpdate>,
    ) -> Result<(), ClusterError> {
        let active = self.active_membership()?;
        let total = active.len();
        if total <= 1 {
            return Ok(());
        }
        let peers: Vec<NodeId> = active
            .iter()
            .filter(|node| **node != self.node_id)
            .cloned()
            .collect();
        let needed = total / 2;
        let request = ControlRequest::Replicate {
            instance: instance.clone(),
            epoch,
            kv_seq,
            delta: WireKvDelta::from(delta),
            alarm,
        };
        let transport = Arc::clone(&self.transport);
        let ack_timeout = self.config.replication_ack_timeout;
        let futures = peers.into_iter().map(|peer| {
            let transport = Arc::clone(&transport);
            let request = request.clone();
            async move {
                tokio::time::timeout(
                    ack_timeout,
                    transport.call::<_, ()>(&peer, ALPN_CONTROL, &request),
                )
                .await
                .ok()
                .and_then(|result| result.ok())
                .is_some()
            }
        });
        let results = futures_util::future::join_all(futures).await;
        let acks = results.into_iter().filter(|ok| *ok).count();
        if acks >= needed {
            Ok(())
        } else {
            Err(ClusterError::Unavailable(format!(
                "strict replication quorum not reached: {acks} of {needed} required peer acks"
            )))
        }
    }

    /// Sends a full replica snapshot to every other Active member and succeeds
    /// when a strict majority acknowledges. Used for async replication,
    /// post-failure resync and strict recovery.
    pub async fn sync_full_state(
        &self,
        instance: &InstanceId,
        epoch: Epoch,
        kv_seq: u64,
        kv: &BTreeMap<String, Vec<u8>>,
        alarm: Option<AlarmUpdate>,
    ) -> Result<(), ClusterError> {
        let active = self.active_membership()?;
        let total = active.len();
        if total <= 1 {
            return Ok(());
        }
        let peers: Vec<NodeId> = active
            .iter()
            .filter(|node| **node != self.node_id)
            .cloned()
            .collect();
        let needed = total / 2;
        let request = ControlRequest::ReplicateSnapshot {
            instance: instance.clone(),
            epoch,
            kv_seq,
            kv: kv.clone(),
            alarm,
        };
        let transport = Arc::clone(&self.transport);
        let ack_timeout = self.config.replication_ack_timeout;
        let futures = peers.into_iter().map(|peer| {
            let transport = Arc::clone(&transport);
            let request = request.clone();
            async move {
                tokio::time::timeout(
                    ack_timeout,
                    transport.call::<_, ()>(&peer, ALPN_CONTROL, &request),
                )
                .await
                .ok()
                .and_then(|result| result.ok())
                .is_some()
            }
        });
        let results = futures_util::future::join_all(futures).await;
        let acks = results.into_iter().filter(|ok| *ok).count();
        if acks >= needed {
            Ok(())
        } else {
            Err(ClusterError::Unavailable(format!(
                "replica snapshot quorum not reached: {acks} of {needed} required peer acks"
            )))
        }
    }

    /// Distributes the current instance package and artifact blobs to other
    /// Active members so they can host it after an owner failure.
    pub async fn replicate_package_to_peers(
        &self,
        instance: &InstanceId,
    ) -> Result<(), ClusterError> {
        let state = self
            .read_state_linearizable(instance)
            .await?
            .ok_or_else(|| ClusterError::NotFound(instance.clone()))?;
        if state.handoff().is_some()
            || state.committed().owner != self.node_id
            || self.is_handoff_running(instance)
        {
            return Ok(());
        }
        let active = self.active_membership()?;
        let source = self.node_id.clone();
        let host = self.host_handle()?;
        let package: HandoffPackage = host
            .export_package(instance)
            .await
            .map_err(ClusterError::Rejected)?;
        let mut artifact_refs = Vec::new();
        for artifact in &package.artifacts {
            let hash = self
                .transport
                .add_blob(
                    &format!("artifact-{}", artifact.digest),
                    artifact.bytes.clone(),
                )
                .await?;
            artifact_refs.push(ArtifactRef {
                digest: artifact.digest.clone(),
                hash: hash.to_hex(),
            });
        }
        // Every peer is told to stage the package so a later handoff can move to
        // it. A peer that cannot be reached, or that reports itself unable to
        // host the instance, must be visible: silently ignoring it leaves the
        // cluster believing a handoff target is prepared when it is not.
        let mut ready: Vec<NodeId> = Vec::new();
        let mut unavailable: Vec<String> = Vec::new();
        for peer in active.iter().filter(|node| **node != source) {
            let outcome = self
                .transport
                .call::<_, HostReadiness>(
                    peer,
                    ALPN_CONTROL,
                    &ControlRequest::Prepare {
                        instance: instance.clone(),
                        source: source.clone(),
                        metadata: package.metadata.clone(),
                        artifacts: artifact_refs.clone(),
                    },
                )
                .await;
            match outcome {
                Ok(HostReadiness::Ready) => ready.push(peer.clone()),
                Ok(HostReadiness::Unavailable(reason)) => {
                    tracing::debug!(
                        instance = %instance,
                        peer = %peer,
                        reason = %reason,
                        "peer declined to stage the handoff package"
                    );
                    unavailable.push(format!("{peer} (unavailable: {reason})"));
                }
                Err(error) => {
                    tracing::debug!(
                        instance = %instance,
                        peer = %peer,
                        error = %error.message,
                        "peer did not stage the handoff package"
                    );
                    unavailable.push(format!("{peer} ({})", error.message));
                }
            }
        }
        if ready.is_empty() && !unavailable.is_empty() {
            // One actionable line rather than a warn per peer: this runs on a
            // timer, and a peer being down is not itself a problem — having no
            // prepared handoff target anywhere is.
            tracing::warn!(
                instance = %instance,
                peers = %unavailable.join("; "),
                "no peer staged the handoff package"
            );
            return Err(ClusterError::Unavailable(format!(
                "no peer staged the handoff package for `{instance}`: {}",
                unavailable.join("; ")
            )));
        }
        tracing::debug!(
            instance = %instance,
            ready = ready.len(),
            unavailable = unavailable.len(),
            "handoff package staged on peers"
        );
        Ok(())
    }

    /// Proxies an internal HTTP request to the current owner, holding the
    /// request through a handoff up to the configured budget.
    pub async fn proxy_http(
        &self,
        instance: &InstanceId,
        request: ProxyRequest,
    ) -> Result<ProxyResponse, ProxyError> {
        let deadline = tokio::time::Instant::now() + self.config.proxy_hold_timeout;
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(ProxyError::RetryAfter);
            }
            let state =
                match tokio::time::timeout(remaining, self.read_state_linearizable(instance)).await
                {
                    Ok(result) => {
                        result.map_err(|error| ProxyError::Unavailable(error.to_string()))?
                    }
                    Err(_) => return Err(ProxyError::RetryAfter),
                };
            let Some(state) = state else {
                return Err(ProxyError::Unavailable(format!(
                    "instance `{instance}` has no committed owner"
                )));
            };
            let owner = state.committed().owner.clone();
            if state.handoff().is_none() {
                if owner == self.node_id {
                    let host = self
                        .host_handle()
                        .map_err(|error| ProxyError::Unavailable(error.to_string()))?;
                    return host
                        .handle_proxy(request)
                        .await
                        .map_err(ProxyError::Unavailable);
                }
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                match tokio::time::timeout(
                    remaining,
                    self.transport
                        .call::<_, ProxyRouteResult>(&owner, ALPN_HTTP, &request),
                )
                .await
                {
                    Ok(Ok(ProxyRouteResult::Handled(response))) => return Ok(response),
                    Ok(Ok(ProxyRouteResult::NotOwner { .. })) => {}
                    Ok(Ok(ProxyRouteResult::Unavailable(message))) => {
                        return Err(ProxyError::Unavailable(message));
                    }
                    Ok(Err(error)) => return Err(ProxyError::Unavailable(error.message)),
                    Err(_) => {
                        return Err(ProxyError::Unavailable(
                            "proxy request to the owner timed out".to_owned(),
                        ));
                    }
                }
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(ProxyError::RetryAfter);
            }
            // Retry backoff, not a metrics poll: each iteration re-reads the
            // linearizable state (and may forward the request), waiting for a
            // handoff to finish; that transition is state-machine state, not a
            // RaftMetrics field a watch could select on.
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Attempts a failure takeover of `instance` (bounded-lease/optimistic)
    /// once `lease_until + 2 * max_skew` has passed on the local clock, then
    /// activates replicated state.
    pub async fn try_takeover(
        &self,
        instance: &InstanceId,
    ) -> Result<Option<CommittedControl>, ClusterError> {
        let Some(state) = self.read_state_linearizable(instance).await? else {
            return Ok(None);
        };
        if state.handoff().is_some() {
            return Ok(None);
        }
        let committed = state.committed().clone();
        if committed.owner == self.node_id {
            return Ok(None);
        }
        let active = self.active_membership()?;
        if !active.contains(&self.node_id) {
            return Ok(None);
        }
        // An unreadable local clock means we cannot prove the old lease has
        // expired, so no takeover is attempted (fail closed).
        let Ok(local_now) = try_now_micros() else {
            return Ok(None);
        };
        if !committed.takeover_allowed_at(local_now, self.config.max_skew_micros) {
            return Ok(None);
        }
        let host = self.host_handle()?;
        // Do not commit ownership unless the local node can actually host the
        // instance (package present, secrets, extension health, node type).
        match host.probe_readiness(instance).await {
            Ok(HostReadiness::Ready) => {}
            Ok(HostReadiness::Unavailable(_)) | Err(_) => return Ok(None),
        }
        let new_committed = self
            .takeover(instance, &self.node_id, &committed, local_now)
            .await?;
        host.activate_instance(instance, new_committed.clone(), false)
            .await
            .map_err(ClusterError::Rejected)?;
        Ok(Some(new_committed))
    }

    /// Stops background Raft work and closes the endpoint.
    pub async fn shutdown(&self) {
        let _ = self.raft.shutdown().await;
        self.endpoint.close().await;
    }
}

#[async_trait]
impl ControlPlane for ClusterNode {
    async fn read_control(
        &self,
        instance_id: &InstanceId,
    ) -> Result<Option<CommittedControl>, ClusterError> {
        Ok(self
            .read_state_linearizable(instance_id)
            .await?
            .map(|state| state.committed().clone()))
    }

    async fn read_control_state(
        &self,
        instance_id: &InstanceId,
    ) -> Result<Option<ControlState>, ClusterError> {
        self.read_state_linearizable(instance_id).await
    }

    async fn ensure_initial_owner(
        &self,
        instance_id: &InstanceId,
        owner: &NodeId,
        _now: UnixMicros,
    ) -> Result<CommittedControl, ClusterError> {
        let active = self.active_membership()?;
        let reply = self
            .propose(ControlCommand::EnsureInitialOwner {
                instance: instance_id.clone(),
                owner: owner.clone(),
                active,
                control_now: UnixMicros::ZERO,
                lease_ttl_micros: self.config.lease_ttl_micros,
            })
            .await?;
        match reply {
            ControlReply::Committed(committed) => Ok(committed),
            _ => Err(ClusterError::InvalidState(
                "unexpected reply for ensure_initial_owner".to_owned(),
            )),
        }
    }

    async fn renew_lease(
        &self,
        instance_id: &InstanceId,
        owner: &NodeId,
        epoch: Epoch,
        _now: UnixMicros,
    ) -> Result<CommittedControl, ClusterError> {
        let state = self
            .read_state_linearizable(instance_id)
            .await?
            .ok_or_else(|| ClusterError::NotFound(instance_id.clone()))?;
        let committed = state.committed().clone();
        if committed.owner != *owner {
            return Err(ClusterError::NotOwner {
                expected: committed.owner,
                actual: owner.clone(),
            });
        }
        if committed.epoch != epoch {
            return Err(ClusterError::EpochMismatch {
                expected: committed.epoch,
                actual: epoch,
            });
        }
        let active = self.active_membership()?;
        let reply = self
            .propose(ControlCommand::RenewLease {
                instance: instance_id.clone(),
                owner: owner.clone(),
                epoch,
                active,
                observed: committed,
                control_now: UnixMicros::ZERO,
                lease_ttl_micros: self.config.lease_ttl_micros,
            })
            .await?;
        match reply {
            ControlReply::Committed(committed) => Ok(committed),
            _ => Err(ClusterError::InvalidState(
                "unexpected reply for renew_lease".to_owned(),
            )),
        }
    }

    async fn active_members(&self) -> Result<ActiveMembership, ClusterError> {
        self.active_membership()
    }

    async fn begin_handoff(
        &self,
        instance_id: &InstanceId,
        from: &NodeId,
        to: &NodeId,
        observed: &CommittedControl,
        local_now: UnixMicros,
    ) -> Result<(), ClusterError> {
        let active = self.active_membership()?;
        self.propose(ControlCommand::BeginHandoff {
            instance: instance_id.clone(),
            from: from.clone(),
            to: to.clone(),
            active,
            observed: observed.clone(),
            local_now,
        })
        .await
        .map(|_| ())
    }

    async fn finish_drain(
        &self,
        instance_id: &InstanceId,
        from: &NodeId,
    ) -> Result<(), ClusterError> {
        self.propose(ControlCommand::FinishDrain {
            instance: instance_id.clone(),
            from: from.clone(),
        })
        .await
        .map(|_| ())
    }

    async fn stage_bundle(
        &self,
        instance_id: &InstanceId,
        to: &NodeId,
    ) -> Result<(), ClusterError> {
        self.propose(ControlCommand::StageBundle {
            instance: instance_id.clone(),
            to: to.clone(),
        })
        .await
        .map(|_| ())
    }

    async fn commit_handoff(
        &self,
        instance_id: &InstanceId,
        observed: &CommittedControl,
    ) -> Result<CommittedControl, ClusterError> {
        let active = self.active_membership()?;
        let reply = self
            .propose(ControlCommand::CommitHandoff {
                instance: instance_id.clone(),
                active,
                observed: observed.clone(),
                control_now: UnixMicros::ZERO,
                lease_ttl_micros: self.config.lease_ttl_micros,
            })
            .await?;
        match reply {
            ControlReply::Committed(committed) => Ok(committed),
            _ => Err(ClusterError::InvalidState(
                "unexpected reply for commit_handoff".to_owned(),
            )),
        }
    }

    async fn activate(
        &self,
        instance_id: &InstanceId,
        to: &NodeId,
        observed: &CommittedControl,
        local_now: UnixMicros,
    ) -> Result<CommittedControl, ClusterError> {
        let reply = self
            .propose(ControlCommand::Activate {
                instance: instance_id.clone(),
                to: to.clone(),
                observed: observed.clone(),
                local_now,
                control_now: UnixMicros::ZERO,
                lease_ttl_micros: self.config.lease_ttl_micros,
            })
            .await?;
        match reply {
            ControlReply::Committed(committed) => Ok(committed),
            _ => Err(ClusterError::InvalidState(
                "unexpected reply for activate".to_owned(),
            )),
        }
    }

    async fn abort_handoff(
        &self,
        instance_id: &InstanceId,
        observed: &CommittedControl,
    ) -> Result<(), ClusterError> {
        self.propose(ControlCommand::AbortHandoff {
            instance: instance_id.clone(),
            observed: observed.clone(),
        })
        .await
        .map(|_| ())
    }

    async fn takeover(
        &self,
        instance_id: &InstanceId,
        new_owner: &NodeId,
        observed: &CommittedControl,
        local_now: UnixMicros,
    ) -> Result<CommittedControl, ClusterError> {
        let active = self.active_membership()?;
        let reply = self
            .propose(ControlCommand::Takeover {
                instance: instance_id.clone(),
                new_owner: new_owner.clone(),
                active,
                observed: observed.clone(),
                local_now,
                max_skew_micros: self.config.max_skew_micros,
                control_now: UnixMicros::ZERO,
                lease_ttl_micros: self.config.lease_ttl_micros,
            })
            .await?;
        match reply {
            ControlReply::Committed(committed) => Ok(committed),
            _ => Err(ClusterError::InvalidState(
                "unexpected reply for takeover".to_owned(),
            )),
        }
    }
}

/// Logs an admission-control rejection at a bounded rate.
///
/// Each rejection increments `counter`; the message is emitted for the first
/// rejection and then only when the running count is a power of two. Under a
/// sustained flood that keeps log volume logarithmic while still reporting the
/// total in `rejected`, with no clock and no background task. `resource` names
/// what was refused ("connection" / "stream").
fn log_capacity_rejection(counter: &AtomicU64, resource: &'static str) {
    let rejected = counter.fetch_add(1, Ordering::Relaxed) + 1;
    if rejected == 1 || rejected.is_power_of_two() {
        tracing::warn!(
            rejected,
            resource,
            "cluster {resource} limit reached; refusing new {resource}"
        );
    }
}

async fn accept_loop(weak: Weak<ClusterNode>, endpoint: Endpoint) {
    while let Some(incoming) = endpoint.accept().await {
        let Some(node) = weak.upgrade() else {
            endpoint.close().await;
            return;
        };
        // Admission control for connections. The permit is moved into the task
        // below and released when the task ends. When the limit is reached the
        // connection is refused at the QUIC layer instead of waiting: waiting
        // here would stop draining `endpoint.accept()`, and the QUIC endpoint
        // queues new incoming attempts in an unbounded `VecDeque`, so a flood
        // would grow that queue without limit. Refusing keeps the accept loop
        // draining and costs no task.
        let permit = match Arc::clone(&node.connections).try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => {
                log_capacity_rejection(&node.conn_rejections, "connection");
                incoming.refuse();
                continue;
            }
        };
        tokio::spawn(async move {
            // Held for the whole connection task; dropping it (on any return
            // path below) releases the connection slot.
            let _permit = permit;
            let connection = match incoming.await {
                Ok(connection) => connection,
                Err(error) => {
                    tracing::debug!(error = %error, "cluster connection handshake failed");
                    return;
                }
            };
            let remote = connection.remote_id();
            let Some(remote_node) = node.transport.peers.node_for_endpoint(&remote) else {
                tracing::warn!(remote = %remote, "rejecting unknown cluster peer");
                connection.close(2u32.into(), b"unknown peer");
                return;
            };
            let alpn = connection.alpn().to_vec();
            if alpn == ALPN_CONTROL {
                serve_control(node, connection, remote_node).await;
            } else if alpn == ALPN_STATE {
                if !node.peer_is_member(&remote_node) {
                    connection.close(3u32.into(), b"not a member");
                    return;
                }
                serve_state(node, connection, remote_node).await;
            } else if alpn == ALPN_HTTP {
                if !node.peer_is_member(&remote_node) {
                    connection.close(3u32.into(), b"not a member");
                    return;
                }
                serve_http(node, connection).await;
            } else if alpn == iroh_blobs::ALPN {
                if !node.peer_is_member(&remote_node) {
                    connection.close(3u32.into(), b"not a member");
                    return;
                }
                let blobs = Arc::new(node.blobs.clone());
                if let Err(error) =
                    iroh::protocol::ProtocolHandler::accept(&*blobs, connection).await
                {
                    tracing::debug!(error = %error, "blob protocol error");
                }
            } else {
                connection.close(4u32.into(), b"unsupported alpn");
            }
        });
    }
}

impl ClusterNode {
    fn peer_is_member(&self, remote: &NodeId) -> bool {
        let metrics = self.raft.metrics();
        let guard = metrics.borrow_watched();
        let membership = guard.committed_membership_config.membership();
        let mut any = false;
        for id in membership.voter_ids() {
            any = true;
            if id == remote.as_str() {
                return true;
            }
        }
        // Before the first membership entry is applied, allow known peers so
        // a joining learner can receive the initial log.
        !any
    }
}

async fn serve_control(
    node: Arc<ClusterNode>,
    connection: iroh::endpoint::Connection,
    remote: NodeId,
) {
    while let Ok((mut send, mut recv)) = connection.accept_bi().await {
        // Admission control for streams: one permit per stream task, released
        // when the task ends. A stream over the limit is reset immediately
        // rather than waited for, for the same reason as connections above
        // (waiting would stop draining `accept_bi`, whose queue is unbounded).
        let permit = match Arc::clone(&node.streams).try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => {
                log_capacity_rejection(&node.stream_rejections, "stream");
                let _ = send.reset(STREAM_OVERLOAD_CODE.into());
                let _ = recv.stop(STREAM_OVERLOAD_CODE.into());
                continue;
            }
        };
        let node = Arc::clone(&node);
        let remote = remote.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let timeout = node.config.rpc_timeout;
            let reply = match tokio::time::timeout(timeout, read_frame(&mut recv)).await {
                Err(_) => {
                    let _ = send.reset(STREAM_TIMEOUT_CODE.into());
                    let _ = recv.stop(STREAM_TIMEOUT_CODE.into());
                    return;
                }
                Ok(Err(error)) => WireReply::Err(format!("read control request: {error}")),
                Ok(Ok(bytes)) => match bincode::deserialize::<ControlRequest>(&bytes) {
                    Ok(request) => dispatch_control(&node, &remote, request).await,
                    Err(error) => WireReply::Err(format!("decode control request: {error}")),
                },
            };
            if let Ok(bytes) = bincode::serialize(&reply) {
                match tokio::time::timeout(timeout, write_frame(&mut send, &bytes)).await {
                    Ok(Ok(())) => {}
                    _ => {
                        let _ = send.reset(STREAM_TIMEOUT_CODE.into());
                        let _ = recv.stop(STREAM_TIMEOUT_CODE.into());
                        return;
                    }
                }
            }
            let _ = send.finish();
        });
    }
}

async fn serve_state(
    node: Arc<ClusterNode>,
    connection: iroh::endpoint::Connection,
    remote: NodeId,
) {
    while let Ok((mut send, mut recv)) = connection.accept_bi().await {
        // Stream admission control, as in `serve_control`.
        let permit = match Arc::clone(&node.streams).try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => {
                log_capacity_rejection(&node.stream_rejections, "stream");
                let _ = send.reset(STREAM_OVERLOAD_CODE.into());
                let _ = recv.stop(STREAM_OVERLOAD_CODE.into());
                continue;
            }
        };
        let node = Arc::clone(&node);
        let remote = remote.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let timeout = node.config.rpc_timeout;
            let reply = match tokio::time::timeout(timeout, read_frame(&mut recv)).await {
                Err(_) => {
                    let _ = send.reset(STREAM_TIMEOUT_CODE.into());
                    let _ = recv.stop(STREAM_TIMEOUT_CODE.into());
                    return;
                }
                Ok(Err(error)) => WireReply::Err(format!("read state request: {error}")),
                Ok(Ok(bytes)) => match bincode::deserialize::<StateRequest>(&bytes) {
                    Ok(request) => dispatch_state(&node, &remote, request).await,
                    Err(error) => WireReply::Err(format!("decode state request: {error}")),
                },
            };
            if let Ok(bytes) = bincode::serialize(&reply) {
                match tokio::time::timeout(timeout, write_frame(&mut send, &bytes)).await {
                    Ok(Ok(())) => {}
                    _ => {
                        let _ = send.reset(STREAM_TIMEOUT_CODE.into());
                        let _ = recv.stop(STREAM_TIMEOUT_CODE.into());
                        return;
                    }
                }
            }
            let _ = send.finish();
        });
    }
}

async fn serve_http(node: Arc<ClusterNode>, connection: iroh::endpoint::Connection) {
    while let Ok((mut send, mut recv)) = connection.accept_bi().await {
        // Stream admission control, as in `serve_control`.
        let permit = match Arc::clone(&node.streams).try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => {
                log_capacity_rejection(&node.stream_rejections, "stream");
                let _ = send.reset(STREAM_OVERLOAD_CODE.into());
                let _ = recv.stop(STREAM_OVERLOAD_CODE.into());
                continue;
            }
        };
        let node = Arc::clone(&node);
        tokio::spawn(async move {
            let _permit = permit;
            let timeout = node.config.rpc_timeout;
            let reply = match tokio::time::timeout(timeout, read_frame(&mut recv)).await {
                Err(_) => {
                    let _ = send.reset(STREAM_TIMEOUT_CODE.into());
                    let _ = recv.stop(STREAM_TIMEOUT_CODE.into());
                    return;
                }
                Ok(Err(error)) => WireReply::Err(format!("read proxy request: {error}")),
                Ok(Ok(bytes)) => match bincode::deserialize::<ProxyRequest>(&bytes) {
                    Ok(request) => match dispatch_proxy(&node, request).await {
                        Ok(result) => ok_reply(&result),
                        Err(error) => WireReply::Err(error.to_string()),
                    },
                    Err(error) => WireReply::Err(format!("decode proxy request: {error}")),
                },
            };
            if let Ok(bytes) = bincode::serialize(&reply) {
                match tokio::time::timeout(timeout, write_frame(&mut send, &bytes)).await {
                    Ok(Ok(())) => {}
                    _ => {
                        let _ = send.reset(STREAM_TIMEOUT_CODE.into());
                        let _ = recv.stop(STREAM_TIMEOUT_CODE.into());
                        return;
                    }
                }
            }
            let _ = send.finish();
        });
    }
}

async fn dispatch_proxy(
    node: &Arc<ClusterNode>,
    request: ProxyRequest,
) -> Result<ProxyRouteResult, ClusterError> {
    let instance = request.instance_id.clone();
    let Some(state) = node.read_state_linearizable(&instance).await? else {
        return Ok(ProxyRouteResult::Unavailable(format!(
            "instance `{instance}` has no committed owner"
        )));
    };
    // An unreadable local clock must not be treated as "lease valid": refuse
    // to serve the proxy request locally rather than risk double execution.
    let Ok(local_now) = try_now_micros() else {
        return Ok(ProxyRouteResult::NotOwner {
            owner: Some(state.committed().owner.clone()),
        });
    };
    if state.handoff().is_none() && state.can_execute(&node.node_id, local_now) {
        let host = node.host_handle()?;
        return match host.handle_proxy(request).await {
            Ok(response) => Ok(ProxyRouteResult::Handled(response)),
            Err(error) => Ok(ProxyRouteResult::Unavailable(error)),
        };
    }
    Ok(ProxyRouteResult::NotOwner {
        owner: Some(state.committed().owner.clone()),
    })
}

async fn dispatch_state(
    node: &Arc<ClusterNode>,
    remote: &NodeId,
    request: StateRequest,
) -> WireReply {
    match request {
        StateRequest::Stage {
            instance,
            epoch,
            bundle,
        } => {
            // The target must be the current handoff destination, the sender
            // must be the handoff source (current owner), and the bundle epoch
            // must match the authoritative committed epoch.
            let state = match node.read_state_linearizable(&instance).await {
                Ok(Some(state)) => state,
                Ok(None) => return WireReply::Err("instance has no control state".to_owned()),
                Err(error) => return WireReply::Err(error.to_string()),
            };
            let Some(handoff) = state.handoff() else {
                return WireReply::Err("no handoff is in progress for this instance".to_owned());
            };
            if handoff.stage != systemw_domain::HandoffStage::Frozen
                || handoff.from != *remote
                || handoff.to != node.node_id
                || epoch != state.committed().epoch
            {
                return WireReply::Err(
                    "state transfer does not match the committed handoff".to_owned(),
                );
            }
            match node.host_handle() {
                Ok(host) => match host.stage_bundle(&instance, epoch, bundle).await {
                    Ok(()) => ok_reply(&()),
                    Err(error) => WireReply::Err(error),
                },
                Err(error) => WireReply::Err(error.to_string()),
            }
        }
    }
}

async fn dispatch_control(
    node: &Arc<ClusterNode>,
    remote: &NodeId,
    request: ControlRequest,
) -> WireReply {
    // A Raft RPC must be accepted from whichever node Raft itself currently
    // considers the leader, even once that node is no longer a committed voter.
    // Removing the current leader from the membership makes it hand leadership
    // over, and that hand-over is itself a Raft RPC (`TransferLeader`).
    // Rejecting it leaves the survivors without a leader until an election
    // timeout, which makes `cluster leave` / `remove_member` look like a hang
    // (and is what `acceptance-phase3.sh` step [6] was hitting).
    //
    // This stays narrow: the caller must be the leader *this* node believes in,
    // which is local Raft state rather than anything the caller can assert.
    let allow_non_member = match &request {
        ControlRequest::Join(_) | ControlRequest::ClusterStatus => true,
        ControlRequest::Raft(_) => {
            node.raft.current_leader().await.as_deref() == Some(remote.as_str())
        }
        _ => false,
    };
    if !allow_non_member && !node.peer_is_member(remote) {
        return WireReply::Err(format!("node `{remote}` is not an Active member"));
    }
    match request {
        ControlRequest::Raft(rpc) => dispatch_raft(node, rpc).await,
        ControlRequest::ForwardWrite(command) => {
            if let Err(error) = node.forwarded_write_allowed(&command, remote).await {
                return WireReply::Err(error);
            }
            ok_reply(&node.propose_local(command).await)
        }
        ControlRequest::ReadState(instance) => {
            if !node.raft.is_leader() {
                return WireReply::NotLeader(node.raft.current_leader().await);
            }
            match node.read_state_leader_only(&instance).await {
                Ok(state) => ok_reply(&state),
                Err(error) => WireReply::Err(error.to_string()),
            }
        }
        ControlRequest::Prepare {
            instance,
            source,
            metadata,
            artifacts,
        } => {
            if source != *remote {
                return WireReply::Err("Prepare source must be the caller".to_owned());
            }
            match node.read_state_linearizable(&instance).await {
                Ok(Some(state)) => {
                    if state.committed().owner != source || state.handoff().is_some() {
                        return WireReply::Err(
                            "Prepare must come from the current owner with no handoff in progress"
                                .to_owned(),
                        );
                    }
                }
                Ok(None) => {
                    return WireReply::Err("instance has no control state".to_owned());
                }
                Err(error) => return WireReply::Err(error.to_string()),
            }
            let mut fetched = Vec::new();
            for artifact in artifacts {
                let hash: iroh_blobs::Hash = match artifact.hash.parse() {
                    Ok(hash) => hash,
                    Err(error) => {
                        return WireReply::Err(format!("invalid blob hash: {error}"));
                    }
                };
                let name = format!("artifact-{}", artifact.digest);
                match node.transport.fetch_blob(&source, hash, &name).await {
                    Ok(bytes) => fetched.push(Artifact {
                        digest: artifact.digest,
                        bytes,
                    }),
                    Err(error) => return WireReply::Err(error.to_string()),
                }
            }
            match node.host_handle() {
                Ok(host) => match host.prepare_package(&instance, metadata, fetched).await {
                    Ok(readiness) => ok_reply(&readiness),
                    Err(error) => WireReply::Err(error),
                },
                Err(error) => WireReply::Err(error.to_string()),
            }
        }
        ControlRequest::Activate {
            instance,
            committed,
            from_handoff,
        } => {
            match node.read_state_linearizable(&instance).await {
                Ok(Some(state)) => {
                    // The handoff source/target may activate, and so may the
                    // node the control plane currently considers the leader:
                    // after an operator-forced release (`ForceTakeover`) the
                    // handoff is already cleared, and the leader that proposed
                    // the release is the node telling the new owner to start.
                    // Without this, a forced release initiated from a third
                    // node would move ownership but leave the instance stopped.
                    let is_current_leader =
                        node.raft.current_leader().await.as_deref() == Some(remote.as_str());
                    let allowed = state
                        .handoff()
                        .is_some_and(|h| h.from == *remote || h.to == *remote)
                        || state.committed().owner == *remote
                        || is_current_leader;
                    if !allowed {
                        return WireReply::Err(
                            "Activate must come from the handoff source or target, the committed owner, or the current leader"
                                .to_owned(),
                        );
                    }
                    if let Err(error) =
                        validate_activate(&state, &node.node_id, &committed, from_handoff)
                    {
                        return WireReply::Err(error);
                    }
                }
                Ok(None) => {
                    return WireReply::Err("instance has no control state".to_owned());
                }
                Err(error) => return WireReply::Err(error.to_string()),
            }
            match node.host_handle() {
                Ok(host) => match host
                    .activate_instance(&instance, committed, from_handoff)
                    .await
                {
                    Ok(()) => ok_reply(&()),
                    Err(error) => WireReply::Err(error),
                },
                Err(error) => WireReply::Err(error.to_string()),
            }
        }
        ControlRequest::Discard { instance } => {
            match node.read_state_linearizable(&instance).await {
                Ok(Some(state)) => {
                    let allowed = state.handoff().is_some_and(|h| h.from == *remote)
                        || state.committed().owner == *remote;
                    if !allowed {
                        return WireReply::Err(
                            "Discard must come from the handoff source".to_owned(),
                        );
                    }
                }
                Ok(None) => {
                    return WireReply::Err("instance has no control state".to_owned());
                }
                Err(error) => return WireReply::Err(error.to_string()),
            }
            match node.host_handle() {
                Ok(host) => match host.discard_staged(&instance).await {
                    Ok(()) => ok_reply(&()),
                    Err(error) => WireReply::Err(error),
                },
                Err(error) => WireReply::Err(error.to_string()),
            }
        }
        ControlRequest::Probe { instance } => match node.host_handle() {
            Ok(host) => match host.probe_readiness(&instance).await {
                Ok(readiness) => ok_reply(&readiness),
                Err(error) => WireReply::Err(error),
            },
            Err(error) => WireReply::Err(error.to_string()),
        },
        ControlRequest::Replicate {
            instance,
            epoch,
            kv_seq,
            delta,
            alarm,
        } => {
            match node.read_state_linearizable(&instance).await {
                Ok(Some(state)) => {
                    let committed = state.committed();
                    let handoff_ok = state
                        .handoff()
                        .is_none_or(|h| h.stage.is_pre_commit() && h.from == committed.owner);
                    if committed.owner != *remote || committed.epoch != epoch || !handoff_ok {
                        return WireReply::Err(
                            "replication must come from the current owner at the committed epoch"
                                .to_owned(),
                        );
                    }
                }
                Ok(None) => {
                    return WireReply::Err("instance has no control state".to_owned());
                }
                Err(error) => return WireReply::Err(error.to_string()),
            }
            match node.host_handle() {
                Ok(host) => match host
                    .replicate_checkpoint(&instance, epoch, kv_seq, delta.into_domain(), alarm)
                    .await
                {
                    Ok(()) => ok_reply(&()),
                    Err(error) => WireReply::Err(error),
                },
                Err(error) => WireReply::Err(error.to_string()),
            }
        }
        ControlRequest::AddMember(request) => {
            if !node.raft.is_leader() {
                return WireReply::NotLeader(node.raft.current_leader().await);
            }
            match node.add_member_local(request).await {
                Ok(()) => ok_reply(&()),
                Err(error) => WireReply::Err(error.to_string()),
            }
        }
        ControlRequest::RemoveMember { node_id } => {
            if !node.raft.is_leader() {
                return WireReply::NotLeader(node.raft.current_leader().await);
            }
            match node.remove_member_local(&node_id).await {
                Ok(()) => ok_reply(&()),
                Err(error) => WireReply::Err(error.to_string()),
            }
        }
        ControlRequest::ForceRelease { instance, target } => {
            if !node.raft.is_leader() {
                return WireReply::NotLeader(node.raft.current_leader().await);
            }
            match node.force_release_handoff_local(&instance, target).await {
                Ok(committed) => ok_reply(&committed),
                Err(error) => WireReply::Err(error.to_string()),
            }
        }
        ControlRequest::ReplicateSnapshot {
            instance,
            epoch,
            kv_seq,
            kv,
            alarm,
        } => {
            match node.read_state_linearizable(&instance).await {
                Ok(Some(state)) => {
                    let committed = state.committed();
                    let handoff_ok = state
                        .handoff()
                        .is_none_or(|h| h.stage.is_pre_commit() && h.from == committed.owner);
                    if committed.owner != *remote || committed.epoch != epoch || !handoff_ok {
                        return WireReply::Err(
                            "snapshot replication must come from the current owner at the committed epoch"
                                .to_owned(),
                        );
                    }
                }
                Ok(None) => {
                    return WireReply::Err("instance has no control state".to_owned());
                }
                Err(error) => return WireReply::Err(error.to_string()),
            }
            match node.host_handle() {
                Ok(host) => match host
                    .replicate_snapshot(&instance, epoch, kv_seq, kv, alarm)
                    .await
                {
                    Ok(()) => ok_reply(&()),
                    Err(error) => WireReply::Err(error),
                },
                Err(error) => WireReply::Err(error.to_string()),
            }
        }
        ControlRequest::Join(request) => {
            if request.node_id != *remote {
                return WireReply::Err("Join node id must match the caller".to_owned());
            }
            if node.peer_endpoint_id(remote).as_deref() != Some(request.endpoint_id.as_str()) {
                return WireReply::Err(
                    "Join endpoint id must match the registered endpoint".to_owned(),
                );
            }
            if !node.raft.is_leader() {
                return WireReply::NotLeader(node.raft.current_leader().await);
            }
            // The denial is read from the replicated, committed state machine —
            // not from process memory — so it holds after a leader change or a
            // restart. The leader check comes first: a follower cannot answer
            // from a state machine that may lag the committed log.
            match node.is_removed_committed(remote).await {
                Ok(true) => {
                    return WireReply::Err(
                        "removed node must be re-added explicitly before joining".to_owned(),
                    );
                }
                Ok(false) => {}
                Err(error) => return WireReply::Err(error.to_string()),
            }
            // Short-circuit for a node that is already an Active member: the
            // caller retries `join` when its reply is lost, and answering
            // straight away skips a redundant learner add plus configuration
            // change on every retry. (The underlying operations are already
            // idempotent — verified by `joining_an_existing_member_is_idempotent`,
            // which also passes with this short-circuit removed — so this is a
            // cost optimisation, not a correctness requirement.)
            if node.peer_is_member(remote) {
                return ok_reply(&JoinResponse {
                    peers: node
                        .transport
                        .peers
                        .all()
                        .into_iter()
                        .map(|(node_id, addr)| MemberInfo {
                            node_id,
                            endpoint_id: addr.id.to_string(),
                            direct_addrs: addr
                                .addrs
                                .iter()
                                .filter_map(|a| match a {
                                    iroh::TransportAddr::Ip(socket) => Some(socket.to_string()),
                                    _ => None,
                                })
                                .collect(),
                        })
                        .collect(),
                });
            }
            match node.add_member_local(request).await {
                Ok(()) => {
                    let peers = node
                        .transport
                        .peers
                        .all()
                        .into_iter()
                        .map(|(node_id, addr)| MemberInfo {
                            node_id,
                            endpoint_id: addr.id.to_string(),
                            direct_addrs: addr
                                .addrs
                                .iter()
                                .filter_map(|a| match a {
                                    iroh::TransportAddr::Ip(socket) => Some(socket.to_string()),
                                    _ => None,
                                })
                                .collect(),
                        })
                        .collect();
                    ok_reply(&JoinResponse { peers })
                }
                Err(error) => WireReply::Err(error.to_string()),
            }
        }
        ControlRequest::RegisterPeer(request) => {
            let leader = node.raft.current_leader().await;
            // The leader propagates a newly joined peer to every member. A
            // follower must accept that registration from its current Raft
            // leader (or the leader itself), and reject other callers.
            let allowed = node.raft.is_leader() || leader.as_deref() == Some(remote.as_str());
            if !allowed {
                return WireReply::NotLeader(leader);
            }
            match node.register_peer_compatible(
                &request.node_id,
                &request.endpoint_id,
                &request.direct_addrs,
            ) {
                Ok(()) => ok_reply(&()),
                Err(error) => WireReply::Err(error.to_string()),
            }
        }
        ControlRequest::ClusterStatus => ok_reply(&node.cluster_info().await),
        ControlRequest::Handoff { instance, target } => match node.handoff(&instance, target).await
        {
            Ok(committed) => ok_reply(&committed),
            Err(error) => WireReply::Err(error.to_string()),
        },
    }
}

async fn dispatch_raft(node: &Arc<ClusterNode>, rpc: RaftWireRpc) -> WireReply {
    match rpc {
        RaftWireRpc::Append(request) => match node.raft.append_entries(request).await {
            Ok(result) => ok_reply(&WireAppendResult {
                result: result.map_err(Into::into),
            }),
            Err(error) => WireReply::Err(error.to_string()),
        },
        RaftWireRpc::Vote(request) => match node.raft.vote(request).await {
            Ok(response) => ok_reply(&WireVoteResponse { response }),
            Err(error) => WireReply::Err(error.to_string()),
        },
        RaftWireRpc::PreVote(request) => match node.raft.pre_vote(request).await {
            Ok(response) => ok_reply(&WireVoteResponse { response }),
            Err(error) => WireReply::Err(error.to_string()),
        },
        RaftWireRpc::InstallSnapshot(WireInstallSnapshot { vote, meta, data }) => {
            let snapshot = openraft::storage::Snapshot {
                meta,
                snapshot: data,
            };
            match node.raft.install_full_snapshot(vote, snapshot).await {
                Ok(response) => ok_reply(&WireSnapshotResponse { response }),
                Err(error) => WireReply::Err(error.to_string()),
            }
        }
        RaftWireRpc::TransferLeader(request) => {
            match node.raft.handle_transfer_leader(request).await {
                Ok(response) => ok_reply(&WireTransferLeaderResponse { response }),
                Err(error) => WireReply::Err(error.to_string()),
            }
        }
    }
}

#[cfg(test)]
mod wire_tests {
    use super::*;

    #[test]
    fn control_request_roundtrip_variants() {
        let vote = openraft::Vote::new(0u64, "node-a".to_owned());
        let req = ControlRequest::Raft(RaftWireRpc::Vote(openraft::raft::VoteRequest::new(
            vote, None,
        )));
        let bytes = bincode::serialize(&req).unwrap();
        eprintln!("vote bytes: {bytes:?}");
        let _: ControlRequest = bincode::deserialize(&bytes).unwrap();

        let req = ControlRequest::ForwardWrite(ControlCommand::FinishDrain {
            instance: InstanceId::parse("mote").unwrap(),
            from: NodeId::new("node-a").unwrap(),
        });
        let bytes = bincode::serialize(&req).unwrap();
        let _: ControlRequest = bincode::deserialize(&bytes).unwrap();

        let delta = systemw_domain::KvDelta::new(vec![systemw_domain::KvMutation::Put {
            key: "seed_count".to_owned(),
            value: b"1".to_vec(),
        }]);
        let req = ControlRequest::Replicate {
            instance: InstanceId::parse("demo").unwrap(),
            epoch: Epoch::INITIAL,
            kv_seq: 1,
            delta: WireKvDelta::from(&delta),
            alarm: None,
        };
        let bytes = bincode::serialize(&req).unwrap();
        let _: ControlRequest = bincode::deserialize(&bytes).unwrap();

        let req = ControlRequest::ForceRelease {
            instance: InstanceId::parse("demo").unwrap(),
            target: Some(NodeId::new("node-b").unwrap()),
        };
        let bytes = bincode::serialize(&req).unwrap();
        let _: ControlRequest = bincode::deserialize(&bytes).unwrap();
    }
}

#[cfg(test)]
mod admission_tests {
    use super::*;

    #[test]
    fn cluster_config_admission_defaults_are_finite_and_large() {
        let config = ClusterConfig::new(NodeId::new("node-a").unwrap(), "/tmp/systemw-cfg");
        // The defaults must be finite (the point of the change) but far above
        // the steady state so normal operation is unchanged.
        assert_eq!(config.max_connections, 256);
        assert_eq!(config.max_streams, 1024);
    }

    #[test]
    fn cluster_config_admission_builders_override_defaults() {
        let config = ClusterConfig::new(NodeId::new("node-a").unwrap(), "/tmp/systemw-cfg")
            .with_max_connections(8)
            .with_max_streams(16);
        assert_eq!(config.max_connections, 8);
        assert_eq!(config.max_streams, 16);
    }

    #[test]
    fn admission_semaphore_clamps_and_keeps_one_permit() {
        assert_eq!(admission_semaphore(0).available_permits(), 1);
        assert_eq!(admission_semaphore(3).available_permits(), 3);
        assert_eq!(
            admission_semaphore(usize::MAX).available_permits(),
            Semaphore::MAX_PERMITS
        );
    }

    #[test]
    fn admission_semaphore_permits_are_released_on_drop() {
        let semaphore = admission_semaphore(1);
        let permit = Arc::clone(&semaphore).try_acquire_owned().unwrap();
        assert!(Arc::clone(&semaphore).try_acquire_owned().is_err());
        drop(permit);
        assert!(Arc::clone(&semaphore).try_acquire_owned().is_ok());
    }

    #[test]
    fn capacity_rejection_counter_counts_every_rejection() {
        let counter = AtomicU64::new(0);
        for expected in 1..=5 {
            log_capacity_rejection(&counter, "stream");
            assert_eq!(counter.load(Ordering::Relaxed), expected);
        }
    }
}

#[cfg(test)]
mod join_hint_tests {
    use super::*;

    fn node(name: &str) -> NodeId {
        NodeId::new(name).unwrap()
    }

    #[test]
    fn join_follows_a_valid_leader_hint_within_the_budget() {
        let leader = node("node-b");
        assert_eq!(
            join_attempt_outcome(&leader, Some("node-a"), 0, false),
            JoinAttemptOutcome::FollowHint(node("node-a"))
        );
    }

    #[test]
    fn join_gives_up_at_the_deadline_even_when_a_hint_is_present() {
        let leader = node("node-b");
        assert_eq!(
            join_attempt_outcome(&leader, Some("node-a"), 0, true),
            JoinAttemptOutcome::GiveUp
        );
    }

    #[test]
    fn join_stops_following_hints_after_the_attempt_budget() {
        let leader = node("node-b");
        assert_eq!(
            join_attempt_outcome(&leader, Some("node-a"), MAX_JOIN_HINT_ATTEMPTS, false),
            JoinAttemptOutcome::Retry
        );
    }

    #[test]
    fn join_ignores_a_self_hint_or_unparseable_hint() {
        let leader = node("node-b");
        assert_eq!(
            join_attempt_outcome(&leader, Some("node-b"), 0, false),
            JoinAttemptOutcome::Retry
        );
        assert_eq!(
            join_attempt_outcome(&leader, Some("not a valid node id"), 0, false),
            JoinAttemptOutcome::Retry
        );
        assert_eq!(
            join_attempt_outcome(&leader, None, 0, false),
            JoinAttemptOutcome::Retry
        );
    }
}

#[cfg(test)]
mod activate_validation_tests {
    use super::*;

    fn node(name: &str) -> NodeId {
        NodeId::new(name).unwrap()
    }

    fn active() -> ActiveMembership {
        ActiveMembership::new([node("node-a"), node("node-b")]).unwrap()
    }

    /// A state with a handoff from node-a to node-b driven to `Committed`.
    fn committed_handoff_state() -> (ControlState, CommittedControl) {
        let a = node("node-a");
        let b = node("node-b");
        let active = active();
        let mut state = ControlState::new(a.clone(), UnixMicros::new(1_000));
        let observed = state.committed().clone();
        state
            .begin_handoff(&a, &b, &active, &observed, UnixMicros::new(10))
            .unwrap();
        state.finish_drain(&a).unwrap();
        state.stage_bundle(&b).unwrap();
        let committed = state
            .commit_handoff(&active, &observed, UnixMicros::new(20), 1_000)
            .unwrap();
        (state, committed)
    }

    #[test]
    fn activate_accepts_the_exact_committed_state_for_the_owner() {
        let state = ControlState::new(node("node-a"), UnixMicros::new(1_000));
        let committed = state.committed().clone();
        assert!(validate_activate(&state, &node("node-a"), &committed, false).is_ok());
    }

    #[test]
    fn activate_rejects_a_forged_committed_payload() {
        let state = ControlState::new(node("node-a"), UnixMicros::new(1_000));
        let forged = CommittedControl {
            owner: node("node-b"),
            epoch: Epoch::new(2).unwrap(),
            lease_until: UnixMicros::new(9_999),
        };
        let error = validate_activate(&state, &node("node-b"), &forged, false)
            .expect_err("a payload that differs from the committed state must be rejected");
        assert!(error.contains("does not match"), "got: {error}");
    }

    #[test]
    fn activate_from_handoff_accepts_only_the_committed_target() {
        let (state, committed) = committed_handoff_state();
        assert!(validate_activate(&state, &node("node-b"), &committed, true).is_ok());
        // The source is not the handoff target, even though it is authorized
        // to talk about the handoff.
        let error = validate_activate(&state, &node("node-a"), &committed, true)
            .expect_err("from_handoff must target the handoff target");
        assert!(error.contains("handoff target"), "got: {error}");
    }

    #[test]
    fn activate_from_handoff_rejects_a_pre_commit_handoff() {
        let a = node("node-a");
        let b = node("node-b");
        let active = active();
        let mut state = ControlState::new(a.clone(), UnixMicros::new(1_000));
        let observed = state.committed().clone();
        state
            .begin_handoff(&a, &b, &active, &observed, UnixMicros::new(10))
            .unwrap();
        state.finish_drain(&a).unwrap();
        state.stage_bundle(&b).unwrap();
        let error = validate_activate(&state, &b, &observed, true)
            .expect_err("a Staged handoff must not activate");
        assert!(error.contains("Committed handoff"), "got: {error}");
    }

    #[test]
    fn activate_without_from_handoff_is_rejected_while_a_handoff_is_active() {
        let (state, committed) = committed_handoff_state();
        let error = validate_activate(&state, &node("node-b"), &committed, false)
            .expect_err("a handoff must be activated as from_handoff");
        assert!(error.contains("handoff is in progress"), "got: {error}");
    }

    #[test]
    fn activate_without_from_handoff_rejects_a_non_owner() {
        let state = ControlState::new(node("node-a"), UnixMicros::new(1_000));
        let committed = state.committed().clone();
        let error = validate_activate(&state, &node("node-b"), &committed, false)
            .expect_err("only the committed owner may activate without a handoff");
        assert!(error.contains("committed owner"), "got: {error}");
    }
}
