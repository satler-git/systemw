//! `systemwd` — Linux node daemon (Phases 1–3 implemented).
//!
//! Boots a [`systemw_node::Node`] and serves the local control socket with the
//! versioned JSON-line management protocol: app publish, instance apply/run,
//! KV and log inspection, Secret intake, the optional Surface listener, and the
//! Phase 3 cluster (Iroh / OpenRaft) control plane. Extension-specific
//! operations are delegated to the registered extensions over the generic
//! `extension_call` envelope.
//!
//! Security boundary (systemw.md §5.6):
//! - the socket directory is created `0700` and symlinks are rejected; an
//!   existing directory must be owned by the daemon UID and must not be
//!   group/other-writable
//! - the socket itself is created with mode `0600`
//! - a stale socket is removed only after a failed connect proves no listener
//!   is accepting on it; an in-use socket is never replaced
//! - every accepted connection must present `SO_PEERCRED` UID equal to the
//!   daemon's effective UID
//! - request/response envelopes are protocol-version checked
//! - raw secret bytes for `secret-set` are read off the JSON channel and
//!   never logged or echoed

use std::io::ErrorKind;
use std::net::SocketAddr;
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
use std::os::unix::net::UnixStream as StdUnixStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use systemw_cluster::ControlPlane as _;

use anyhow::{Context, Result, bail};
use clap::Parser;
use systemw_domain::{ExtId, NodeId};
use systemw_node::NodeError;
use systemw_node::config::AlarmConfig;
use systemw_node::{Node, NodeConfig};
use systemw_protocol::admin::{
    ADMIN_PROTOCOL_VERSION, AdminError, AdminFrameError, AdminRequest, AdminResponse,
    MAX_ADMIN_FRAME_BYTES, MAX_ARTIFACT_BYTES, MAX_SECRET_BYTES, decode_request_frame,
    encode_response_frame, resolve_control_socket,
};
use systemw_runtime::kv::KvCheckpointPolicy;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::signal::unix::{SignalKind, signal};
use tracing_subscriber::EnvFilter;

mod surface;

#[derive(Clone, Default)]
struct ExtensionHandles {
    #[cfg(feature = "ext-harmion")]
    harmion: Option<systemw_ext_harmion::manager::HarmionManager>,
}

#[cfg(feature = "ext-harmion")]
fn register_extensions(node: &Arc<Node>) -> ExtensionHandles {
    use systemw_ext_harmion::extension::HarmionExtension;
    let extension = HarmionExtension::new(Arc::clone(node));
    let manager = extension.manager();
    node.register_extension(Arc::new(extension));
    ExtensionHandles {
        harmion: Some(manager),
    }
}

#[cfg(not(feature = "ext-harmion"))]
fn register_extensions(_node: &Arc<Node>) -> ExtensionHandles {
    ExtensionHandles::default()
}

#[cfg(feature = "ext-harmion")]
fn spawn_health_refresh(
    handles: &ExtensionHandles,
    interval: Duration,
) -> Option<tokio::task::JoinHandle<()>> {
    let manager = handles.harmion.clone()?;
    Some(tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            ticker.tick().await;
            manager.refresh_health().await;
        }
    }))
}

#[cfg(not(feature = "ext-harmion"))]
fn spawn_health_refresh(
    _handles: &ExtensionHandles,
    _interval: Duration,
) -> Option<tokio::task::JoinHandle<()>> {
    None
}

#[derive(Debug, Parser)]
#[command(name = "systemwd", version, about = "systemw node daemon")]
struct Args {
    /// Directory for the SQLite store and node state.
    #[arg(long)]
    data_dir: Option<PathBuf>,

    /// Node identifier (defaults to $SYSTEMW_NODE_ID or the hostname). The
    /// identity is persisted in the data directory on first open and must
    /// match on later opens.
    #[arg(long)]
    node_id: Option<String>,

    /// Management API Unix socket path.
    #[arg(long)]
    control_socket: Option<PathBuf>,

    /// Drain timeout for resident (`simple`) handlers in seconds.
    #[arg(long, default_value_t = 30)]
    drain_timeout_secs: u64,

    /// Consecutive dynamic-alarm failures before retries fall back to
    /// `--alarm-backoff-max-secs` (systemw.md §4.7).
    #[arg(long, default_value_t = 6)]
    alarm_max_retries: u32,

    /// First dynamic-alarm retry delay in seconds; doubles each failure.
    #[arg(long, default_value_t = 2)]
    alarm_backoff_base_secs: u64,

    /// Maximum dynamic-alarm retry delay in seconds (also the interval used
    /// after the retry budget is exhausted).
    #[arg(long, default_value_t = 300)]
    alarm_backoff_max_secs: u64,

    /// Warn when a resident `simple` handler has un-checkpointed
    /// `wasi:keyvalue` writes for this many seconds (0 disables).
    #[arg(long, default_value_t = 30)]
    checkpoint_warn_secs: u64,

    /// Warn when a resident `simple` handler has this many un-checkpointed
    /// `wasi:keyvalue` writes (0 disables).
    #[arg(long, default_value_t = 1000)]
    checkpoint_warn_writes: u64,

    /// Loopback address for the local Surface HTTP entry. Only instances with
    /// `[triggers.http].ingress = "local"` are reachable.
    #[arg(long, default_value = "127.0.0.1:47821")]
    surface_addr: SocketAddr,

    /// Maximum request-line + header bytes accepted on the Surface.
    #[arg(long, default_value_t = 64 * 1024)]
    surface_max_header_bytes: usize,

    /// Maximum number of request headers accepted on the Surface.
    #[arg(long, default_value_t = 100)]
    surface_max_headers: usize,

    /// Maximum request body bytes accepted on the Surface.
    #[arg(long, default_value_t = 16 * 1024 * 1024)]
    surface_max_body_bytes: usize,

    /// Budget for reading Surface request headers, in seconds.
    #[arg(long, default_value_t = 5)]
    surface_header_timeout_secs: u64,

    /// Budget for reading one Surface request-body chunk, in seconds.
    #[arg(long, default_value_t = 10)]
    surface_body_timeout_secs: u64,

    /// Interval of the node tick / cluster-maintenance loop, in milliseconds.
    #[arg(long, default_value_t = 500)]
    tick_interval_ms: u64,

    /// Interval of the Extension health refresh loop, in seconds.
    #[arg(long, default_value_t = 10)]
    health_probe_interval_secs: u64,

    /// Overall budget for the graceful shutdown handoff + leave sequence, in
    /// seconds.
    #[arg(long, default_value_t = 20)]
    shutdown_budget_secs: u64,

    /// Start (or resume) a Phase 3 cluster node and bootstrap a single-node
    /// Raft cluster if this node is pristine.
    #[arg(long)]
    cluster_bootstrap: bool,

    /// Join an existing cluster through this leader node id. The leader must
    /// be configured with `--cluster-peer` from this node's point of view.
    #[arg(long)]
    cluster_join: Option<String>,

    /// Static cluster peer: `<node-id>=<endpoint-id>[@addr1,addr2]`. Repeatable.
    #[arg(long = "cluster-peer")]
    cluster_peers: Vec<String>,

    /// Cluster Iroh listen address.
    #[arg(long, default_value = "0.0.0.0:0")]
    cluster_listen: SocketAddr,

    /// Use n0 relay/discovery defaults instead of direct-only Iroh.
    #[arg(long)]
    cluster_n0: bool,

    /// Optional fixed 32-byte Iroh secret key as 64 hex characters.
    #[arg(long)]
    cluster_secret_key: Option<String>,
}

fn parse_cluster_peers(peers: &[String]) -> Result<Vec<systemw_cluster::PeerConfig>> {
    let mut out = Vec::new();
    for raw in peers {
        let (node, rest) = raw.split_once('=').ok_or_else(|| {
            anyhow::anyhow!("invalid --cluster-peer `{raw}` (expected node-id=endpoint-id[@addrs])")
        })?;
        let (endpoint_id, addrs_text) = match rest.split_once('@') {
            Some((endpoint, addrs)) => (endpoint, Some(addrs)),
            None => (rest, None),
        };
        let direct_addrs = addrs_text
            .map(|text| {
                text.split(',')
                    .filter(|part| !part.is_empty())
                    .map(ToOwned::to_owned)
                    .collect()
            })
            .unwrap_or_default();
        out.push(systemw_cluster::PeerConfig {
            node_id: NodeId::new(node).map_err(|e| anyhow::anyhow!("invalid peer node id: {e}"))?,
            endpoint_id: endpoint_id.to_owned(),
            direct_addrs,
        });
    }
    Ok(out)
}

fn parse_cluster_secret_key(raw: &Option<String>) -> Result<Option<[u8; 32]>> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    if raw.len() != 64 {
        bail!("--cluster-secret-key must be 64 hex characters");
    }
    let mut key = [0u8; 32];
    for (index, chunk) in raw.as_bytes().chunks(2).enumerate() {
        let text = std::str::from_utf8(chunk).context("invalid secret key hex")?;
        key[index] = u8::from_str_radix(text, 16).context("invalid secret key hex")?;
    }
    Ok(Some(key))
}

fn env_data_dir() -> Option<PathBuf> {
    if let Some(dir) = std::env::var_os("SYSTEMW_DATA_DIR") {
        return Some(PathBuf::from(dir));
    }
    if let Some(state) = std::env::var_os("XDG_STATE_HOME") {
        return Some(PathBuf::from(state).join("systemw"));
    }
    std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".local/state/systemw"))
}

fn default_node_id() -> String {
    std::env::var("SYSTEMW_NODE_ID")
        .ok()
        .filter(|value| !value.is_empty())
        .or_else(|| {
            std::env::var("HOSTNAME")
                .ok()
                .filter(|value| !value.is_empty())
        })
        .unwrap_or_else(|| "local-node".to_owned())
}

fn ensure_private_dir(dir: &Path) -> Result<()> {
    if dir.as_os_str().is_empty() {
        return Ok(());
    }
    let existed = dir.exists();
    if !existed {
        std::fs::create_dir_all(dir)
            .with_context(|| format!("failed to create {}", dir.display()))?;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
            .with_context(|| format!("failed to chmod 0700 {}", dir.display()))?;
        return Ok(());
    }
    let metadata = std::fs::symlink_metadata(dir)
        .with_context(|| format!("failed to stat {}", dir.display()))?;
    if metadata.file_type().is_symlink() {
        bail!(
            "control socket directory `{}` must not be a symlink",
            dir.display()
        );
    }
    if !metadata.is_dir() {
        bail!(
            "control socket directory `{}` is not a directory",
            dir.display()
        );
    }
    // Decide from ownership and mode rather than the directory name. Only a
    // directory the daemon user owns can be tightened, and only group/other
    // *write* access lets another user replace the control socket inside it;
    // group/other read/execute on a directory we own is harmless because the
    // socket itself is `0600` and every connection is UID-checked.
    let owner = metadata.uid();
    let daemon_uid = current_euid()?;
    if owner != daemon_uid {
        bail!(
            "control socket directory `{}` is owned by uid {owner}, not the daemon uid {daemon_uid}",
            dir.display()
        );
    }
    if metadata.permissions().mode() & 0o022 != 0 {
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
            .with_context(|| format!("failed to chmod 0700 {}", dir.display()))?;
    }
    Ok(())
}

fn bind_control_socket(path: &Path) -> Result<UnixListener> {
    if let Some(parent) = path.parent() {
        ensure_private_dir(parent)?;
    }
    match std::fs::symlink_metadata(path) {
        Ok(metadata) => {
            if metadata.file_type().is_symlink() {
                bail!(
                    "control socket path `{}` is a symlink; refusing to replace it",
                    path.display()
                );
            }
            if !metadata.file_type().is_socket() {
                bail!(
                    "control socket path `{}` exists and is not a socket",
                    path.display()
                );
            }
            // Probe whether anything is listening. Only a definite refusal
            // proves the socket is stale.
            match StdUnixStream::connect(path) {
                Ok(_) => {
                    bail!(
                        "control socket `{}` is already in use; refusing to replace it",
                        path.display()
                    );
                }
                Err(err)
                    if matches!(
                        err.kind(),
                        ErrorKind::ConnectionRefused | ErrorKind::NotFound
                    ) => {}
                Err(err) => {
                    return Err(err).with_context(|| {
                        format!(
                            "could not determine whether existing socket `{}` is stale",
                            path.display()
                        )
                    });
                }
            }
            // Re-check the inode right before unlinking to avoid deleting a
            // socket another process just created.
            let again = std::fs::symlink_metadata(path)
                .with_context(|| format!("failed to re-stat {}", path.display()))?;
            if again.dev() != metadata.dev() || again.ino() != metadata.ino() {
                bail!(
                    "control socket `{}` changed while checking for staleness",
                    path.display()
                );
            }
            std::fs::remove_file(path)
                .with_context(|| format!("failed to remove stale socket {}", path.display()))?;
        }
        Err(err) if err.kind() == ErrorKind::NotFound => {}
        Err(err) => {
            return Err(err).with_context(|| format!("failed to stat {}", path.display()));
        }
    }
    let listener = UnixListener::bind(path)
        .with_context(|| format!("failed to bind control socket {}", path.display()))?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
        .with_context(|| format!("failed to chmod 0600 {}", path.display()))?;
    Ok(listener)
}

/// Reads the effective UID from `/proc/self/status` on Linux.
fn current_euid() -> Result<u32> {
    let status = std::fs::read_to_string("/proc/self/status")
        .context("failed to read /proc/self/status for effective UID")?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("Uid:") {
            // real, effective, saved, filesystem
            if let Some(effective) = rest.split_whitespace().nth(1)
                && let Ok(uid) = effective.parse::<u32>()
            {
                return Ok(uid);
            }
        }
    }
    bail!("effective UID not found in /proc/self/status");
}

fn peer_is_same_uid(stream: &UnixStream, daemon_uid: u32) -> Result<bool> {
    let credentials = stream
        .peer_cred()
        .context("failed to read SO_PEERCRED on control connection")?;
    Ok(credentials.uid() == daemon_uid)
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();
    let args = Args::parse();

    let data_dir = args.data_dir.or_else(env_data_dir).ok_or_else(|| {
        anyhow::anyhow!("no data directory: pass --data-dir or set XDG_STATE_HOME/HOME")
    })?;
    let node_id_text = args.node_id.unwrap_or_else(default_node_id);
    let node_id =
        NodeId::new(node_id_text).map_err(|err| anyhow::anyhow!("invalid node id: {err}"))?;
    let socket_path = resolve_control_socket(args.control_socket).ok_or_else(|| {
        anyhow::anyhow!(
            "cannot determine control socket: pass --control-socket or set SYSTEMW_CONTROL_SOCKET / XDG_RUNTIME_DIR"
        )
    })?;

    let config = NodeConfig::new(node_id.clone(), &data_dir)
        .with_drain_timeout(Duration::from_secs(args.drain_timeout_secs))
        .with_alarm_config(AlarmConfig {
            max_retries: args.alarm_max_retries,
            backoff_base: Duration::from_secs(args.alarm_backoff_base_secs),
            backoff_max: Duration::from_secs(args.alarm_backoff_max_secs),
        })
        .with_checkpoint_policy(KvCheckpointPolicy {
            warn_after: Duration::from_secs(args.checkpoint_warn_secs),
            warn_writes: args.checkpoint_warn_writes,
        });
    let cluster_enabled =
        args.cluster_bootstrap || args.cluster_join.is_some() || !args.cluster_peers.is_empty();
    // Never silently restart a member/owner as a stand-alone node: the local
    // raft_control row would otherwise permit execution without cluster
    // fencing.
    if !cluster_enabled && data_dir.join("cluster").join("raft.sqlite3").exists() {
        bail!(
            "cluster state exists under `{}` but no cluster flags were given; \
             pass --cluster-bootstrap/--cluster-join/--cluster-peer to resume cluster mode",
            data_dir.join("cluster").display()
        );
    }
    let mut cluster_node = None;
    let node = if cluster_enabled {
        let mut cluster_config =
            systemw_cluster::ClusterConfig::new(node_id.clone(), data_dir.join("cluster"))
                .with_listen_addr(args.cluster_listen)
                .with_n0_discovery(args.cluster_n0)
                .with_peers(parse_cluster_peers(&args.cluster_peers)?)
                .with_optional_secret(parse_cluster_secret_key(&args.cluster_secret_key)?);
        let lease_ttl_micros = config.lease_ttl_micros;
        cluster_config.lease_ttl_micros = lease_ttl_micros;
        let cluster = systemw_cluster::ClusterNode::start(cluster_config)
            .await
            .map_err(|err| anyhow::anyhow!("failed to start cluster node: {err}"))?;
        let node = Arc::new(
            Node::open_with_control(config, cluster.clone())
                .context("failed to open systemw node")?,
        );
        node.bind_self();
        node.attach_cluster(cluster.clone());
        cluster.attach_host(Arc::new(
            systemw_node::cluster_handler::NodeClusterHost::new(Arc::downgrade(&node)),
        ));
        tracing::info!(
            node_id = %node_id,
            endpoint_id = %cluster.endpoint_id(),
            direct_addrs = ?cluster.direct_addrs(),
            "cluster transport started"
        );
        if args.cluster_bootstrap {
            cluster
                .bootstrap()
                .await
                .map_err(|err| anyhow::anyhow!("cluster bootstrap failed: {err}"))?;
            tracing::info!(node_id = %node_id, "cluster bootstrap complete");
        }
        if let Some(join) = &args.cluster_join {
            let leader = NodeId::new(join.clone())
                .map_err(|err| anyhow::anyhow!("invalid --cluster-join node id: {err}"))?;
            cluster
                .join(&leader)
                .await
                .map_err(|err| anyhow::anyhow!("cluster join failed: {err}"))?;
            tracing::info!(node_id = %node_id, leader = %leader, "cluster join complete");
        }
        cluster_node = Some(cluster);
        node
    } else {
        let node = Arc::new(Node::open(config).context("failed to open systemw node")?);
        node.bind_self();
        node
    };
    let handles = register_extensions(&node);
    // `tokio::time::interval` panics on a zero period, so a zero CLI value is
    // clamped to the smallest positive interval rather than aborting the daemon.
    let health_task = spawn_health_refresh(
        &handles,
        Duration::from_secs(args.health_probe_interval_secs.max(1)),
    );
    let listener = bind_control_socket(&socket_path)?;
    let daemon_uid = current_euid()?;

    if !args.surface_addr.ip().is_loopback() {
        bail!("the Surface listener must bind to a loopback address");
    }
    let surface_listener = tokio::net::TcpListener::bind(args.surface_addr)
        .await
        .with_context(|| format!("failed to bind Surface listener at {}", args.surface_addr))?;
    let surface_port = surface_listener
        .local_addr()
        .context("failed to read Surface listener address")?
        .port();
    let surface_task = tokio::spawn(surface::serve(
        surface_listener,
        Arc::clone(&node),
        surface_port,
        surface::SurfaceLimits {
            max_header_bytes: args.surface_max_header_bytes,
            max_headers: args.surface_max_headers,
            max_body_bytes: args.surface_max_body_bytes,
            header_timeout: Duration::from_secs(args.surface_header_timeout_secs),
            body_timeout: Duration::from_secs(args.surface_body_timeout_secs),
        },
    ));
    let tick_node = Arc::clone(&node);
    let tick_interval = Duration::from_millis(args.tick_interval_ms.max(1));
    let tick_task = tokio::spawn(async move {
        let mut interval = tokio::time::interval(tick_interval);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
                .unwrap_or(i64::MAX);
            tick_node.tick(now).await;
            tick_node.maintain_cluster().await;
        }
    });
    node.reconcile_all_residents().await;
    node.reconcile_all_extension_triggers().await;

    tracing::info!(
        node_id = %node.node_id(),
        node_type = %node.node_type(),
        data_dir = %data_dir.display(),
        control_socket = %socket_path.display(),
        surface = %format!("127.0.0.1:{surface_port}"),
        protocol_version = ADMIN_PROTOCOL_VERSION,
        "systemwd started"
    );

    // OS sleep/shutdown hooks (systemw.md §7.5): shutdown is already covered by
    // the SIGINT/SIGTERM path in `run_loop`, which drives the same graceful
    // handoff + Active-Membership leave below. Subscribing to systemd/D-Bus
    // `PrepareForSleep` would need a D-Bus client (for example `zbus`);
    // hand-rolling the D-Bus wire protocol on the existing `tokio`/`libc`
    // dependencies is not realistic, and adding a dependency is out of scope
    // for this change, so the hook is deferred rather than half-implemented.
    // Rationale recorded in `docs/audit-2026-12-20.md`.
    run_loop(listener, Arc::clone(&node), daemon_uid).await?;
    surface_task.abort();
    tick_task.abort();
    if let Some(task) = health_task {
        task.abort();
    }
    if let Some(cluster) = &cluster_node {
        // Graceful shutdown: hand off owned instances, then leave the Active
        // Membership if a quorum is reachable. Failures fall back to normal
        // fencing (the node stops executing and lease expiry protects peers).
        let node_id = node.node_id().clone();
        let membership = cluster.active_membership().ok();
        if membership
            .as_ref()
            .is_some_and(|members| members.len() > 1 && members.contains(&node_id))
        {
            let _ = tokio::time::timeout(Duration::from_secs(args.shutdown_budget_secs), async {
                if let Ok(records) = node.list_instances() {
                    for record in records {
                        if let Ok(Some(state)) =
                            cluster.read_control_state(&record.instance_id).await
                            && state.committed().owner == node_id
                            && state.handoff().is_none()
                        {
                            let _ = node.handoff_instance(&record.instance_id, None).await;
                        }
                    }
                }
                let _ = cluster.remove_member(&node_id).await;
            })
            .await;
        }
    }
    node.stop_all_residents().await;
    if let Some(cluster) = cluster_node {
        cluster.shutdown().await;
    }

    if let Err(err) = std::fs::remove_file(&socket_path) {
        tracing::debug!(error = %err, socket = %socket_path.display(), "failed to remove control socket");
    }
    Ok(())
}

async fn run_loop(listener: UnixListener, node: Arc<Node>, daemon_uid: u32) -> Result<()> {
    let mut sigterm =
        signal(SignalKind::terminate()).context("failed to install SIGTERM handler")?;
    loop {
        tokio::select! {
            signal = tokio::signal::ctrl_c() => {
                signal.context("failed to listen for Ctrl-C")?;
                tracing::info!("shutdown signal (SIGINT) received");
                return Ok(());
            }
            _ = sigterm.recv() => {
                tracing::info!("shutdown signal (SIGTERM) received");
                return Ok(());
            }
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, _addr)) => {
                        match peer_is_same_uid(&stream, daemon_uid) {
                            Ok(true) => {}
                            Ok(false) => {
                                tracing::warn!("rejected control connection from a different UID");
                                continue;
                            }
                            Err(err) => {
                                tracing::warn!(error = %err, "rejected control connection without peer credentials");
                                continue;
                            }
                        }
                        let node = Arc::clone(&node);
                        tokio::spawn(async move {
                            if let Err(err) = serve_connection(stream, node).await {
                                tracing::debug!(error = %err, "admin connection ended");
                            }
                        });
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, "failed to accept control connection");
                    }
                }
            }
        }
    }
}

async fn serve_connection(stream: UnixStream, node: Arc<Node>) -> Result<()> {
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    let mut line = Vec::new();
    loop {
        line.clear();
        let mut limited = (&mut reader).take((MAX_ADMIN_FRAME_BYTES as u64).saturating_add(1));
        let read = limited
            .read_until(b'\n', &mut line)
            .await
            .context("failed to read control request")?;
        if read == 0 {
            return Ok(());
        }
        if line.len() > MAX_ADMIN_FRAME_BYTES {
            let response = AdminResponse::Error {
                error: AdminError::bad_request("request frame exceeds maximum size"),
            };
            write_half
                .write_all(&encode_response_frame(&response)?)
                .await
                .context("failed to write control response")?;
            return Ok(());
        }
        let request = match decode_request_frame(&line) {
            Ok(request) => request,
            Err(AdminFrameError::UnsupportedVersion { found, .. }) => {
                let response = AdminResponse::Error {
                    error: AdminError::unsupported_version(found, ADMIN_PROTOCOL_VERSION),
                };
                write_half
                    .write_all(&encode_response_frame(&response)?)
                    .await
                    .context("failed to write control response")?;
                return Ok(());
            }
            Err(err) => {
                let response = AdminResponse::Error {
                    error: AdminError::bad_request(format!("invalid request: {err}")),
                };
                write_half
                    .write_all(&encode_response_frame(&response)?)
                    .await
                    .context("failed to write control response")?;
                write_half.flush().await?;
                continue;
            }
        };

        let mut close_after = false;
        let response = match &request {
            AdminRequest::SecretSet { value_len, .. } => {
                if *value_len as usize > MAX_SECRET_BYTES {
                    close_after = true;
                    AdminResponse::Error {
                        error: AdminError::bad_request(format!(
                            "secret payload exceeds {MAX_SECRET_BYTES} bytes"
                        )),
                    }
                } else {
                    // Raw secret bytes follow the JSON line on the same
                    // connection. They are consumed here so framing stays
                    // intact, zeroed immediately, and never logged or included
                    // in errors.
                    let mut payload = vec![0u8; *value_len as usize];
                    if let Err(err) = reader.read_exact(&mut payload).await {
                        return Err(err).context("failed to read secret payload");
                    }
                    let response = handle_request(request, &node, Some(payload)).await;
                    // handle_request zeroes secret payloads; keep a defensive
                    // zeroing of the local buffer's allocation impossible here
                    // because it was moved, so the handler owns zeroization.
                    response
                }
            }
            AdminRequest::PutBlob { size_bytes, .. } => {
                if *size_bytes > MAX_ARTIFACT_BYTES {
                    close_after = true;
                    AdminResponse::Error {
                        error: AdminError::bad_request(format!(
                            "artifact payload exceeds {MAX_ARTIFACT_BYTES} bytes"
                        )),
                    }
                } else {
                    let mut payload = vec![0u8; *size_bytes as usize];
                    if let Err(err) = reader.read_exact(&mut payload).await {
                        return Err(err).context("failed to read artifact payload");
                    }
                    handle_request(request, &node, Some(payload)).await
                }
            }
            _ => handle_request(request, &node, None).await,
        };

        write_half
            .write_all(&encode_response_frame(&response)?)
            .await
            .context("failed to write control response")?;
        write_half
            .flush()
            .await
            .context("failed to flush control response")?;
        if close_after {
            // Unread oversized raw payload bytes would desynchronize framing.
            return Ok(());
        }
    }
}

fn node_error(err: NodeError) -> AdminError {
    let code: String = match &err {
        NodeError::ApprovalRequired => "approval_required".to_owned(),
        NodeError::FingerprintMismatch => "fingerprint_mismatch".to_owned(),
        NodeError::InvalidApproval(_) => "invalid_approval".to_owned(),
        NodeError::NotFound(_) => "not_found".to_owned(),
        NodeError::Conflict(_) => "conflict".to_owned(),
        NodeError::Manifest(_) => "invalid_manifest".to_owned(),
        NodeError::Artifact(_) => "artifact_error".to_owned(),
        NodeError::TriggerFailed(_) => "trigger_failed".to_owned(),
        NodeError::Io(_) | NodeError::Store(_) | NodeError::Runtime(_) => "internal".to_owned(),
        NodeError::NodeIdMismatch { .. } | NodeError::NodeTypeMismatch { .. } => {
            "internal".to_owned()
        }
        NodeError::Control(_) => "control_unavailable".to_owned(),
        NodeError::ServiceUnavailable(_) => "unavailable".to_owned(),
        NodeError::Serialization(_) => "internal".to_owned(),
        // The producer carries the stable code as a structured field; never
        // re-derive it from the human-readable reason text.
        NodeError::ExtensionUnavailable { code, .. } => code.clone(),
    };
    AdminError::from_stable_code(code, err.to_string())
}

fn error_response(err: NodeError) -> AdminResponse {
    AdminResponse::Error {
        error: node_error(err),
    }
}

async fn handle_request(
    request: AdminRequest,
    node: &Arc<Node>,
    mut raw_payload: Option<Vec<u8>>,
) -> AdminResponse {
    match request {
        AdminRequest::Ping => AdminResponse::Pong {
            protocol_version: ADMIN_PROTOCOL_VERSION,
        },
        AdminRequest::NodeStatus => AdminResponse::NodeStatus {
            status: node.status(),
        },
        AdminRequest::InstancePs => match node.list_instances() {
            Ok(instances) => AdminResponse::InstanceList { instances },
            Err(err) => error_response(err),
        },
        AdminRequest::PlanInstance { toml } => match node.plan_instance(&toml) {
            Ok(plan) => AdminResponse::InstancePlan { plan },
            Err(err) => error_response(err),
        },
        AdminRequest::ApplyInstance { toml, approval } => {
            match node.apply_instance(&toml, approval).await {
                Ok(plan) => {
                    let mut message = format!(
                        "applied instance `{}` (capability {})",
                        plan.instance_id, plan.capability_fingerprint
                    );
                    if let Err(err) = node.reconcile_extension_triggers(&plan.instance_id).await {
                        tracing::warn!(
                            instance = %plan.instance_id,
                            error = %err,
                            "extension trigger reconciliation failed after apply"
                        );
                        message.push_str(&format!("; extension trigger start failed: {err}"));
                    }
                    if let Err(err) = node.reconcile_instance(&plan.instance_id).await {
                        tracing::warn!(
                            instance = %plan.instance_id,
                            error = %err,
                            "resident reconciliation failed after apply"
                        );
                        message.push_str(&format!("; resident start failed: {err}"));
                    }
                    AdminResponse::Ack { message }
                }
                Err(err) => error_response(err),
            }
        }
        AdminRequest::PublishApp {
            manifest_toml,
            revision_id,
            wasm,
            assets,
        } => match node.publish_app(&manifest_toml, revision_id, wasm, assets) {
            Ok(()) => AdminResponse::Ack {
                message: "app revision published".to_owned(),
            },
            Err(err) => error_response(err),
        },
        AdminRequest::RunTrigger { instance, trigger } => {
            match node.run_oneshot(&instance, &trigger).await {
                Ok(summary) => AdminResponse::Ack {
                    message: format!(
                        "trigger `{trigger}` completed (checkpoints={})",
                        summary.checkpoints
                    ),
                },
                Err(err) => error_response(err),
            }
        }
        AdminRequest::HandoffInstance { instance, target } => {
            match node.handoff_instance(&instance, target).await {
                Ok(committed) => AdminResponse::Ack {
                    message: format!(
                        "handoff committed: owner={} epoch={} lease_until={}",
                        committed.owner,
                        committed.epoch.get(),
                        committed.lease_until.get()
                    ),
                },
                Err(err) => error_response(err),
            }
        }
        AdminRequest::StopInstance { instance } => match node.stop_instance(&instance).await {
            Ok(()) => AdminResponse::Ack {
                message: format!("instance `{instance}` stopped"),
            },
            Err(err) => error_response(err),
        },
        AdminRequest::RemoveInstance { instance } => match node.remove_instance(&instance).await {
            Ok(()) => AdminResponse::Ack {
                message: format!("instance `{instance}` removed"),
            },
            Err(err) => error_response(err),
        },
        AdminRequest::ForceReleaseInstance { instance, target } => {
            match node.force_release_instance(&instance, target).await {
                Ok(committed) => AdminResponse::InstanceReleased {
                    instance,
                    owner: committed.owner,
                    epoch: committed.epoch,
                },
                Err(err) => error_response(err),
            }
        }
        AdminRequest::InstanceLogs { instance, tail } => {
            match node.instance_logs(&instance, tail) {
                Ok(entries) => AdminResponse::LogEntries {
                    entries: entries
                        .into_iter()
                        .map(|entry| systemw_protocol::admin::LogEntry {
                            timestamp_micros: entry.timestamp_micros,
                            level: entry.level,
                            message: entry.message,
                        })
                        .collect(),
                },
                Err(err) => error_response(err),
            }
        }
        AdminRequest::KvListKeys {
            instance,
            cursor,
            limit,
        } => match node.kv_list_keys(&instance, cursor, limit) {
            Ok((keys, cursor)) => AdminResponse::KvKeys { keys, cursor },
            Err(err) => error_response(err),
        },
        AdminRequest::KvGet { instance, key } => match node.kv_get(&instance, &key) {
            Ok(value) => AdminResponse::KvValue { key, value },
            Err(err) => error_response(err),
        },
        AdminRequest::PutBlob { digest, .. } => match raw_payload.take() {
            Some(bytes) => match node.put_blob(&digest, &bytes) {
                Ok(()) => AdminResponse::Ack {
                    message: format!("blob {digest} staged"),
                },
                Err(err) => error_response(err),
            },
            None => AdminResponse::Error {
                error: AdminError::bad_request("missing artifact payload"),
            },
        },
        AdminRequest::SecretSet { name, .. } => match raw_payload.take() {
            Some(mut bytes) => {
                let result = node.secret_set(&name, &bytes);
                bytes.fill(0);
                match result {
                    Ok(()) => AdminResponse::Ack {
                        message: format!("secret `{name}` stored"),
                    },
                    Err(err) => error_response(err),
                }
            }
            None => AdminResponse::Error {
                error: AdminError::bad_request("missing secret payload"),
            },
        },
        AdminRequest::SecretList => match node.secret_list() {
            Ok(names) => AdminResponse::SecretNames { names },
            Err(err) => error_response(err),
        },
        AdminRequest::SecretRemove { name } => match node.secret_remove(&name) {
            Ok(true) => AdminResponse::Ack {
                message: format!("secret `{name}` removed"),
            },
            Ok(false) => AdminResponse::Error {
                error: AdminError::new("not_found", format!("secret `{name}` not found")),
            },
            Err(err) => error_response(err),
        },
        AdminRequest::ClusterStatus => match node.cluster_status().await {
            Ok(status) => AdminResponse::ClusterStatus { status },
            Err(err) => error_response(err),
        },
        AdminRequest::ClusterLeave => match node.leave_cluster().await {
            Ok(message) => AdminResponse::Ack { message },
            Err(err) => error_response(err),
        },
        AdminRequest::ExtensionCall {
            extension,
            op,
            payload,
        } => extension_call(node, extension, op, payload).await,
    }
}

/// Stable code for an extension id that is not registered on this node (also
/// used when no extension is registered at all).
const UNKNOWN_EXTENSION: &str = "unknown_extension";
/// Stable code for an operation no consulted extension recognizes.
const UNKNOWN_EXTENSION_OP: &str = "unknown_extension_op";

/// Delegates an [`AdminRequest::ExtensionCall`] to the registered Extensions.
///
/// A named `extension` is consulted alone; an unnamed call tries every
/// registered Extension in registration order. The first Extension that
/// recognizes the operation decides the outcome: `Ok` returns its JSON payload,
/// `Err` is a handled failure with the Extension's stable code, and `None`
/// falls through to the next Extension.
async fn extension_call(
    node: &Arc<Node>,
    extension: Option<String>,
    op: String,
    payload: Option<String>,
) -> AdminResponse {
    let candidates = match extension.as_deref() {
        Some(id) => match ExtId::parse(id) {
            Ok(ext_id) => match node.extension(&ext_id) {
                Some(extension) => vec![extension],
                None => {
                    return AdminResponse::Error {
                        error: AdminError::new(
                            UNKNOWN_EXTENSION,
                            format!("extension `{id}` is not registered on this node"),
                        ),
                    };
                }
            },
            Err(_) => {
                return AdminResponse::Error {
                    error: AdminError::new(
                        UNKNOWN_EXTENSION,
                        format!("`{id}` is not a valid extension id"),
                    ),
                };
            }
        },
        None => {
            let registered = node.extensions();
            if registered.is_empty() {
                return AdminResponse::Error {
                    error: AdminError::new(
                        UNKNOWN_EXTENSION,
                        "no extensions are registered on this node",
                    ),
                };
            }
            registered
        }
    };

    for extension in candidates {
        match extension.handle_admin(&op, payload.as_deref()).await {
            Some(Ok(payload_json)) => {
                return AdminResponse::ExtensionResult {
                    extension: extension.id().to_string(),
                    payload: Some(payload_json),
                };
            }
            Some(Err(err)) => {
                return AdminResponse::Error {
                    error: AdminError::from_stable_code(err.code, err.message),
                };
            }
            None => continue,
        }
    }
    AdminResponse::Error {
        error: AdminError::new(
            UNKNOWN_EXTENSION_OP,
            format!("no registered extension handles operation `{op}`"),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use systemw_protocol::admin::{
        AdminRequest, AdminResponse, decode_response_frame, encode_request_frame,
    };

    #[tokio::test]
    async fn socket_permissions_and_stale_socket_cleanup() {
        let dir = tempfile::tempdir().unwrap();
        let socket_dir = dir.path().join("systemw");
        let socket_path = socket_dir.join("control.sock");

        let listener = bind_control_socket(&socket_path).unwrap();
        let dir_mode = std::fs::metadata(&socket_dir).unwrap().permissions().mode() & 0o777;
        assert_eq!(dir_mode, 0o700);
        let socket_mode = std::fs::metadata(&socket_path)
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(socket_mode, 0o600);

        // A live listener must not be replaced.
        assert!(bind_control_socket(&socket_path).is_err());

        // Dropping the listener leaves a stale socket file.
        drop(listener);
        let listener =
            bind_control_socket(&socket_path).expect("stale socket should be removed and rebound");
        drop(listener);
    }

    #[tokio::test]
    async fn symlink_control_socket_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let socket_dir = dir.path().join("systemw");
        std::fs::create_dir(&socket_dir).unwrap();
        std::fs::set_permissions(&socket_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        let real = dir.path().join("elsewhere");
        std::fs::write(&real, b"").unwrap();
        let link = socket_dir.join("control.sock");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        assert!(bind_control_socket(&link).is_err());
    }

    #[test]
    fn current_effective_uid_is_readable() {
        assert!(current_euid().is_ok());
    }

    #[test]
    fn control_socket_directory_is_judged_by_owner_and_mode() {
        let dir = tempfile::tempdir().unwrap();

        // A self-owned directory that is not group/other-writable is accepted
        // as-is, whatever its name.
        let shared = dir.path().join("owned-0755");
        std::fs::create_dir(&shared).unwrap();
        std::fs::set_permissions(&shared, std::fs::Permissions::from_mode(0o755)).unwrap();
        ensure_private_dir(&shared).unwrap();
        assert_eq!(
            std::fs::metadata(&shared).unwrap().permissions().mode() & 0o777,
            0o755
        );

        // Group/other *write* access lets another user replace the socket, so a
        // directory we own is tightened to 0700.
        let loose = dir.path().join("owned-0777");
        std::fs::create_dir(&loose).unwrap();
        std::fs::set_permissions(&loose, std::fs::Permissions::from_mode(0o777)).unwrap();
        ensure_private_dir(&loose).unwrap();
        assert_eq!(
            std::fs::metadata(&loose).unwrap().permissions().mode() & 0o777,
            0o700
        );
    }

    #[tokio::test]
    async fn peer_credentials_match_current_uid() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sock");
        let listener = UnixListener::bind(&path).unwrap();
        let uid = current_euid().unwrap();
        let accept = tokio::spawn(async move { listener.accept().await.unwrap().0 });
        let _client = UnixStream::connect(&path).await.unwrap();
        let server = accept.await.unwrap();
        assert!(peer_is_same_uid(&server, uid).unwrap());
        assert!(!peer_is_same_uid(&server, uid.wrapping_add(1)).unwrap());
    }

    #[tokio::test]
    async fn extension_calls_report_unknown_extensions_with_stable_codes() {
        let dir = tempfile::tempdir().unwrap();
        let config = NodeConfig::new(NodeId::new("node-a").unwrap(), dir.path().join("data"));
        let node = Arc::new(Node::open(config).unwrap());

        // A named extension that is not registered (for example when the
        // daemon was built without `ext-harmion`).
        let response =
            extension_call(&node, Some("harmion".to_owned()), "status".to_owned(), None).await;
        match response {
            AdminResponse::Error { error } => assert_eq!(error.code, "unknown_extension"),
            other => panic!("unexpected response: {other:?}"),
        }

        // An unnamed call with no registered extensions at all.
        let response = extension_call(&node, None, "status".to_owned(), None).await;
        match response {
            AdminResponse::Error { error } => assert_eq!(error.code, "unknown_extension"),
            other => panic!("unexpected response: {other:?}"),
        }
    }

    #[tokio::test]
    async fn raw_secret_payload_does_not_desync_admin_frames() {
        let dir = tempfile::tempdir().unwrap();
        let config = NodeConfig::new(NodeId::new("node-a").unwrap(), dir.path().join("data"));
        let node = Arc::new(Node::open(config).unwrap());
        let (client_stream, server_stream) = UnixStream::pair().unwrap();
        let server = tokio::spawn(serve_connection(server_stream, node));

        let (read_half, mut writer) = client_stream.into_split();
        let mut reader = BufReader::new(read_half);

        let mut frame = encode_request_frame(&AdminRequest::SecretSet {
            name: "OPENAI_API_KEY".to_owned(),
            value_len: 5,
        })
        .unwrap();
        frame.extend_from_slice(b"abcde");
        writer.write_all(&frame).await.unwrap();
        writer.flush().await.unwrap();
        let mut line = Vec::new();
        reader.read_until(b'\n', &mut line).await.unwrap();
        let response = decode_response_frame(&line).unwrap();
        match response {
            AdminResponse::Ack { .. } => {}
            other => panic!("unexpected response: {other:?}"),
        }

        // The connection must still be aligned on JSON lines after the raw
        // secret payload was consumed.
        line.clear();
        writer
            .write_all(&encode_request_frame(&AdminRequest::Ping).unwrap())
            .await
            .unwrap();
        writer.flush().await.unwrap();
        reader.read_until(b'\n', &mut line).await.unwrap();
        assert_eq!(
            decode_response_frame(&line).unwrap(),
            AdminResponse::Pong {
                protocol_version: ADMIN_PROTOCOL_VERSION
            }
        );
        drop(writer);
        server.await.unwrap().unwrap();
    }

    const SIMPLE_APP: &str = r#"
[app]
id = "simple-svc"
wasm = "guest_simple.wasm"
"#;

    const SIMPLE_INSTANCE: &str = r#"
[instance]
id = "simple-svc"
app = "simple-svc"

[triggers.simple]
node_types = ["linux"]
"#;

    fn simple_fixture_wasm() -> Option<Vec<u8>> {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../fixtures/guests/simple/target/wasm32-wasip3/release/guest_simple.wasm");
        std::fs::read(path).ok()
    }

    fn sha256_hex(bytes: &[u8]) -> Option<String> {
        use std::io::Write as _;
        use std::process::{Command, Stdio};
        let mut child = Command::new("sha256sum")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .ok()?;
        child.stdin.take()?.write_all(bytes).ok()?;
        let output = child.wait_with_output().ok()?;
        if !output.status.success() {
            return None;
        }
        let text = String::from_utf8(output.stdout).ok()?;
        Some(text.split_whitespace().next()?.to_owned())
    }

    async fn open_simple_node(
        dir: &std::path::Path,
    ) -> Option<(Arc<Node>, systemw_domain::InstanceId)> {
        let wasm = simple_fixture_wasm()?;
        let hex = sha256_hex(&wasm)?;
        let digest =
            systemw_protocol::digest::ContentDigest::parse(format!("sha256:{hex}")).ok()?;
        let config = NodeConfig::new(NodeId::new("node-a").unwrap(), dir);
        let node = Arc::new(Node::open(config).unwrap());
        node.put_blob(&digest, &wasm).unwrap();
        let wasm_ref = systemw_protocol::admin::ArtifactRef {
            digest: digest.clone(),
            blob: systemw_protocol::digest::BlobId::parse(digest.to_string()).unwrap(),
            size_bytes: wasm.len() as u64,
        };
        let revision_id = systemw_protocol::digest::compute_revision_id(SIMPLE_APP, &digest, None);
        node.publish_app(SIMPLE_APP, revision_id, wasm_ref, None)
            .unwrap();
        let plan = node.plan_instance(SIMPLE_INSTANCE).unwrap();
        let approval =
            plan.requires_approval
                .then(|| systemw_protocol::admin::CapabilityApproval {
                    fingerprint: plan.capability_fingerprint.clone(),
                    approved_by: "owner".to_owned(),
                    approved_at_micros: 1,
                });
        node.apply_instance(SIMPLE_INSTANCE, approval)
            .await
            .unwrap();
        Some((
            node,
            systemw_domain::InstanceId::parse("simple-svc").unwrap(),
        ))
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn apply_instance_handler_starts_simple_resident() {
        let dir = tempfile::tempdir().unwrap();
        let Some((node, id)) = open_simple_node(dir.path()).await else {
            eprintln!("skipping: simple fixture wasm or sha256sum unavailable");
            return;
        };
        // Apply through the admin handler: `apply_instance` removes the old
        // resident, and the handler must reconcile the new one back.
        let response = handle_request(
            AdminRequest::ApplyInstance {
                toml: SIMPLE_INSTANCE.to_owned(),
                approval: None,
            },
            &node,
            None,
        )
        .await;
        assert!(
            matches!(response, AdminResponse::Ack { .. }),
            "{response:?}"
        );
        let mut ticks = None;
        for _ in 0..200 {
            if let Some(value) = node.kv_get(&id, "ticks").unwrap() {
                ticks = Some(value);
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            ticks.is_some(),
            "ApplyInstance handler did not start the simple resident"
        );
        node.stop_instance(&id).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn stop_instance_handler_works_when_stored_manifest_no_longer_resolves() {
        let dir = tempfile::tempdir().unwrap();
        let Some((node, id)) = open_simple_node(dir.path()).await else {
            eprintln!("skipping: simple fixture wasm or sha256sum unavailable");
            return;
        };
        // Corrupt the stored manifest so `resolve_stored_instance` fails; stop
        // only needs the stored record, not a resolvable manifest.
        let mut record = node
            .with_store(|store| store.load_instance(&id))
            .unwrap()
            .unwrap();
        record.manifest_toml = "this is not a valid instance manifest [[[".to_owned();
        node.with_store(|store| store.upsert_instance(&record))
            .unwrap();
        assert!(node.resolve_stored_instance(&id).is_err());

        let response = handle_request(
            AdminRequest::StopInstance {
                instance: id.clone(),
            },
            &node,
            None,
        )
        .await;
        assert!(
            matches!(response, AdminResponse::Ack { .. }),
            "{response:?}"
        );
    }
}
