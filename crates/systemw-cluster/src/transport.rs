//! Iroh transport: four ALPN-separated channels and length-prefixed RPC
//! framing (systemw.md §5.6).

use std::collections::{BTreeMap, HashMap};
use std::str::FromStr;
use std::sync::{Arc, Mutex, RwLock};

use iroh::endpoint::Connection;
use iroh::{Endpoint, EndpointAddr, EndpointId, TransportAddr};
use iroh_blobs::Hash;
use iroh_blobs::store::fs::FsStore;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use systemw_domain::NodeId;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::ClusterError;

/// Control-plane channel: Raft RPCs, client write forwarding, handoff control
/// messages, membership and replication ACKs.
pub const ALPN_CONTROL: &[u8] = b"systemw/control/1";
/// State channel: State Bundle transfer during handoff.
pub const ALPN_STATE: &[u8] = b"systemw/state/1";
/// HTTP proxy channel: instance HTTP requests forwarded to the owner node.
pub const ALPN_HTTP: &[u8] = b"systemw/http/1";

/// Upper bound for one length-prefixed control frame.
///
/// A `ReplicateSnapshot` carries a whole KV map, which is why this is large.
/// The reader grows its buffer with the bytes it actually receives rather than
/// reserving this size from the length header alone, so a peer that declares a
/// huge frame and then sends nothing cannot make us allocate it.
pub const DEFAULT_MAX_FRAME_BYTES: usize = 512 * 1024 * 1024;

/// Chunk size used while reading a frame. The receive buffer grows in these
/// steps, so memory tracks the bytes received, not the declared length.
const FRAME_READ_CHUNK_BYTES: usize = 64 * 1024;

/// Default budget for one control-plane RPC round trip.
///
/// This covers a short request plus the leader's work for it. Operations whose
/// leader-side work is inherently longer pass an explicit budget to
/// [`Transport::call_with_timeout`].
pub const RPC_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);

/// Default budget for opening a blob connection during handoff staging.
pub const BLOB_CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Default budget for a whole blob transfer.
pub const BLOB_TRANSFER_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

/// Default cap on the number of peer connections kept for reuse.
///
/// A three-node cluster uses four channels per peer, so this leaves room for
/// several peers and for a connection kept across a peer restart while still
/// bounding the file descriptors and memory a node holds open.
pub const DEFAULT_MAX_CACHED_CONNECTIONS: usize = 64;

/// Default time an unused cached peer connection is kept before it is dropped.
///
/// A control channel is kept permanently busy by the 100 ms Raft heartbeats, so
/// this only reclaims channels that genuinely go idle, such as the blob channel
/// after a handoff. Expiry costs nothing in availability: dialling per RPC is
/// exactly what the transport did before the cache existed.
pub const DEFAULT_CONNECTION_IDLE_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(300);

/// Budget for establishing one channel.
///
/// This is an implementation detail of the transport, not a deployment
/// threshold, so it is not separately configurable: it only bounds the slice of
/// an RPC (or of a blob fetch) spent on the QUIC handshake, which the whole-call
/// budget already covers.
const CHANNEL_CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Identifies one reusable channel: the peer and the ALPN it was opened on.
type ConnectionKey = (String, Vec<u8>);

/// A peer connection kept for reuse.
struct CachedConnection {
    /// The established connection. QUIC multiplexes streams over it, so one
    /// handle serves many concurrent RPCs.
    connection: Arc<Connection>,
    /// When a stream was last opened on it, for idle expiry and LRU eviction.
    last_used: std::time::Instant,
    /// The address it was dialled at, so a peer whose endpoint id changed is
    /// never served a connection to the old endpoint.
    addr: EndpointAddr,
}

/// Wire reply for every RPC. Successful payloads are bincode-encoded.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum WireReply {
    /// Success with an encoded response value.
    Ok(Vec<u8>),
    /// Application-level failure.
    Err(String),
    /// This node is not the Raft leader; the known leader (if any) is given.
    NotLeader(Option<String>),
}

/// Error from a transport RPC call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RpcCallError {
    /// Human-readable failure.
    pub message: String,
    /// Leader hint when the remote node is not the Raft leader.
    pub not_leader: Option<String>,
}

impl From<RpcCallError> for ClusterError {
    fn from(error: RpcCallError) -> Self {
        match error.not_leader {
            Some(leader) => ClusterError::Unavailable(format!(
                "not leader (leader: {leader}): {}",
                error.message
            )),
            None => ClusterError::Unavailable(error.message),
        }
    }
}

/// Known peer endpoints keyed by node id.
#[derive(Default)]
pub struct PeerDirectory {
    peers: RwLock<BTreeMap<String, EndpointAddr>>,
}

impl PeerDirectory {
    /// Creates a directory from initial peer entries.
    pub fn new(peers: impl IntoIterator<Item = (NodeId, EndpointAddr)>) -> Self {
        let map = peers
            .into_iter()
            .map(|(id, addr)| (id.as_str().to_owned(), addr))
            .collect();
        Self {
            peers: RwLock::new(map),
        }
    }

    /// Registers or updates a peer address.
    pub fn insert(&self, node: &NodeId, addr: EndpointAddr) {
        self.peers
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(node.as_str().to_owned(), addr);
    }

    /// Looks up a peer address by node id.
    pub fn get(&self, node: &str) -> Option<EndpointAddr> {
        self.peers
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(node)
            .cloned()
    }

    /// Resolves a peer address from an endpoint id string, keeping any
    /// previously registered direct addresses.
    pub fn resolve(&self, endpoint_id: &str) -> Option<EndpointAddr> {
        let id = EndpointId::from_str(endpoint_id).ok()?;
        let mut addr = self
            .get(endpoint_id)
            .unwrap_or_else(|| EndpointAddr::new(id));
        addr.id = id;
        Some(addr)
    }

    /// Reverse lookup from an Iroh endpoint id to a known node id.
    pub fn node_for_endpoint(&self, endpoint: &EndpointId) -> Option<NodeId> {
        let peers = self
            .peers
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        peers
            .iter()
            .find(|(_, addr)| &addr.id == endpoint)
            .and_then(|(node, _)| NodeId::new(node.clone()).ok())
    }

    /// All known peer entries.
    pub fn all(&self) -> Vec<(NodeId, EndpointAddr)> {
        let peers = self
            .peers
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        peers
            .iter()
            .filter_map(|(node, addr)| {
                NodeId::new(node.clone())
                    .ok()
                    .map(|node| (node, addr.clone()))
            })
            .collect()
    }

    /// Direct IP addresses registered for a node, if any.
    pub fn direct_addrs(&self, node: &NodeId) -> Vec<String> {
        self.get(node.as_str())
            .map(|addr| {
                addr.addrs
                    .iter()
                    .filter_map(|transport| match transport {
                        TransportAddr::Ip(socket) => Some(socket.to_string()),
                        _ => None,
                    })
                    .collect()
            })
            .unwrap_or_default()
    }
}

/// Parses an endpoint id string.
pub fn parse_endpoint_id(text: &str) -> Result<EndpointId, ClusterError> {
    EndpointId::from_str(text).map_err(|error| {
        ClusterError::InvalidState(format!("invalid endpoint id `{text}`: {error}"))
    })
}

/// Encodes a peer's endpoint id and direct addresses into the single string an
/// OpenRaft `BasicNode` carries.
///
/// Format: `<endpoint-id>` or `<endpoint-id>@<addr>[,<addr>...]`.
///
/// Raft persists this string together with the voter set, which makes it the
/// only address information that survives a restart of a *dynamically joined*
/// node: the [`PeerDirectory`] is rebuilt from `--cluster-peer` alone, so a node
/// that joined through the `Join` RPC has no directory entry after a restart.
/// Storing the direct addresses here is what lets that node be reached again
/// **without** discovery — an endpoint-id-only address cannot be dialled when
/// Iroh discovery is disabled (the default for a local cluster).
pub fn encode_node_addr(endpoint_id: &str, direct_addrs: &[String]) -> String {
    let usable: Vec<&str> = direct_addrs
        .iter()
        .map(String::as_str)
        .filter(|addr| !addr.is_empty())
        .collect();
    if usable.is_empty() {
        endpoint_id.to_owned()
    } else {
        format!("{endpoint_id}@{}", usable.join(","))
    }
}

/// Parses an address written by [`encode_node_addr`].
///
/// The endpoint-id-only form is accepted as well, so a `raft.sqlite3` written
/// before the direct addresses were persisted still decodes (it simply has no
/// direct addresses, which is no worse than the previous behaviour).
pub fn endpoint_addr_from_id(text: &str) -> Result<EndpointAddr, ClusterError> {
    let (endpoint_id, addrs) = match text.split_once('@') {
        Some((id, list)) => (
            id,
            list.split(',')
                .filter(|addr| !addr.is_empty())
                .collect::<Vec<_>>(),
        ),
        None => (text, Vec::new()),
    };
    let id = parse_endpoint_id(endpoint_id)?;
    let mut out = EndpointAddr::new(id);
    for addr in addrs {
        let socket = addr
            .parse()
            .map_err(|_| ClusterError::InvalidState(format!("invalid peer address `{addr}`")))?;
        out = out.with_ip_addr(socket);
    }
    Ok(out)
}

/// Builds an [`EndpointAddr`] from an endpoint id and optional IP addresses.
pub fn endpoint_addr(endpoint_id: &str, addrs: &[String]) -> Result<EndpointAddr, ClusterError> {
    let id = parse_endpoint_id(endpoint_id)?;
    let mut out = EndpointAddr::new(id);
    for addr in addrs {
        let socket = addr
            .parse()
            .map_err(|_| ClusterError::InvalidState(format!("invalid peer address `{addr}`")))?;
        out = out.with_ip_addr(socket);
    }
    Ok(out)
}

/// Shared Iroh transport and blob distribution handles.
pub struct Transport {
    /// Local endpoint.
    pub endpoint: Endpoint,
    /// Known peers.
    pub peers: Arc<PeerDirectory>,
    /// Content-addressed blob store backing the blobs ALPN.
    pub blobs: FsStore,
    /// Default budget for one control-plane RPC round trip.
    rpc_timeout: std::time::Duration,
    /// Budget for opening a blob connection.
    blob_connect_timeout: std::time::Duration,
    /// Budget for a whole blob transfer.
    blob_transfer_timeout: std::time::Duration,
    /// Established connections kept for reuse, keyed by `(node id, alpn)`.
    ///
    /// The lock is only ever held for a map access: a connection is cloned out
    /// of it as an `Arc` and used after the guard is dropped, so it is never
    /// held across an `.await`.
    connection_cache: Mutex<HashMap<ConnectionKey, CachedConnection>>,
    /// Maximum number of cached connections; `0` disables reuse.
    max_cached_connections: usize,
    /// How long an unused cached connection is kept.
    connection_idle_timeout: std::time::Duration,
}

impl Transport {
    /// Creates a transport over an endpoint and blob store.
    pub fn new(endpoint: Endpoint, peers: Arc<PeerDirectory>, blobs: FsStore) -> Self {
        Self {
            endpoint,
            peers,
            blobs,
            rpc_timeout: RPC_TIMEOUT,
            blob_connect_timeout: BLOB_CONNECT_TIMEOUT,
            blob_transfer_timeout: BLOB_TRANSFER_TIMEOUT,
            connection_cache: Mutex::new(HashMap::new()),
            max_cached_connections: DEFAULT_MAX_CACHED_CONNECTIONS,
            connection_idle_timeout: DEFAULT_CONNECTION_IDLE_TIMEOUT,
        }
    }

    /// Overrides the default budget for one control-plane RPC round trip.
    pub fn with_rpc_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.rpc_timeout = timeout;
        self
    }

    /// Overrides the blob connection and whole-transfer budgets.
    pub fn with_blob_timeouts(
        mut self,
        connect: std::time::Duration,
        transfer: std::time::Duration,
    ) -> Self {
        self.blob_connect_timeout = connect;
        self.blob_transfer_timeout = transfer;
        self
    }

    /// Overrides the connection-cache cap and idle timeout.
    ///
    /// `max_connections` bounds how many peer connections are held for reuse;
    /// `0` disables reuse entirely, which is exactly the pre-cache behaviour
    /// (one connection per RPC). `idle_timeout` is how long a connection that
    /// has not carried a stream is kept before it is dropped.
    pub fn with_connection_cache(
        mut self,
        max_connections: usize,
        idle_timeout: std::time::Duration,
    ) -> Self {
        self.max_cached_connections = max_connections;
        self.connection_idle_timeout = idle_timeout;
        self
    }

    /// Sends a framed RPC to `target` on `alpn` and decodes the reply.
    pub async fn call<T: Serialize, R: DeserializeOwned>(
        &self,
        target: &NodeId,
        alpn: &[u8],
        request: &T,
    ) -> Result<R, RpcCallError> {
        self.call_with_addr(target, None, alpn, request).await
    }

    /// [`Self::call`] with a caller-supplied durable address for `target`.
    ///
    /// Raft callers pass the `BasicNode` address so that a peer which is a
    /// committed voter but absent from the volatile [`PeerDirectory`] (for
    /// example after a restart) is still reachable.
    pub async fn call_with_addr<T: Serialize, R: DeserializeOwned>(
        &self,
        target: &NodeId,
        fallback: Option<EndpointAddr>,
        alpn: &[u8],
        request: &T,
    ) -> Result<R, RpcCallError> {
        self.call_with_timeout(target, fallback, alpn, request, self.rpc_timeout)
            .await
    }

    /// [`Self::call_with_addr`] with an explicit RPC timeout.
    ///
    /// Most control RPCs are short and use [`RPC_TIMEOUT`], but a few are long
    /// leader-side operations: a `Join` performs a learner add, a blocking
    /// catch-up, and a configuration change. Those callers need a budget that
    /// reflects the work rather than the transport default.
    pub async fn call_with_timeout<T: Serialize, R: DeserializeOwned>(
        &self,
        target: &NodeId,
        fallback: Option<EndpointAddr>,
        alpn: &[u8],
        request: &T,
        timeout: std::time::Duration,
    ) -> Result<R, RpcCallError> {
        let addr = self.resolve_target(target, fallback)?;
        let payload = bincode::serialize(request).map_err(|error| RpcCallError {
            message: format!("serialize request: {error}"),
            not_leader: None,
        })?;
        let key = Self::connection_key(target, alpn);
        let reply = tokio::time::timeout(
            timeout,
            self.send_request_cached(target, addr, alpn, &payload),
        )
        .await
        .map_err(|_| {
            // The attempt was cancelled before it could report a failure, so a
            // cached connection it was using (if any) may be the stale one.
            // Drop it so the next call starts from a fresh dial instead of
            // timing out on the same connection again.
            self.invalidate_connection(&key);
            RpcCallError {
                message: "rpc timed out".to_owned(),
                not_leader: None,
            }
        })??;
        decode_reply(reply)
    }

    /// Sends a request frame and returns the raw reply.
    pub async fn call_raw(
        &self,
        target: &NodeId,
        alpn: &[u8],
        payload: &[u8],
    ) -> Result<WireReply, RpcCallError> {
        let addr = self.resolve_target(target, None)?;
        let key = Self::connection_key(target, alpn);
        tokio::time::timeout(
            self.rpc_timeout,
            self.send_request_cached(target, addr, alpn, payload),
        )
        .await
        .map_err(|_| {
            self.invalidate_connection(&key);
            RpcCallError {
                message: "rpc timed out".to_owned(),
                not_leader: None,
            }
        })?
    }

    /// Resolves the transport address for `target`.
    ///
    /// Preference order:
    /// 1. the in-memory [`PeerDirectory`], which carries both the endpoint id
    ///    and the direct IP addresses learned from `--cluster-peer` / `join`;
    /// 2. `fallback`, a durable address supplied by the caller (for example the
    ///    Raft `BasicNode` address, which survives restarts);
    /// 3. the endpoint id carried in the domain [`NodeId`] itself, resolved by
    ///    Iroh discovery.
    ///
    /// Step 1 must come first: a `BasicNode` address is only an endpoint id, so
    /// preferring it would discard the known direct addresses and force every
    /// RPC through discovery. Steps 2 and 3 are what keep a dynamically joined
    /// node reachable after a restart, when the volatile directory was rebuilt
    /// from `--cluster-peer` alone.
    fn resolve_target(
        &self,
        target: &NodeId,
        fallback: Option<EndpointAddr>,
    ) -> Result<EndpointAddr, RpcCallError> {
        if let Some(addr) = self.peers.get(target.as_str()) {
            return Ok(addr);
        }
        if let Some(addr) = fallback {
            return Ok(addr);
        }
        endpoint_addr_from_id(target.as_str()).map_err(|error| RpcCallError {
            message: format!("cannot resolve peer `{target}`: {error}"),
            not_leader: None,
        })
    }

    /// Cache key for the `(target, alpn)` channel.
    fn connection_key(target: &NodeId, alpn: &[u8]) -> ConnectionKey {
        (target.as_str().to_owned(), alpn.to_vec())
    }

    /// Returns a reusable connection for `(target, alpn)`, if one is cached and
    /// still usable.
    ///
    /// An entry is dropped rather than returned when the peer's endpoint id
    /// changed (a different node now answers for this node id) or the
    /// connection is already closed. Everything else — a peer that restarted,
    /// moved, or silently stopped answering — is caught by the caller when the
    /// RPC on the returned connection fails, which drops the entry too.
    ///
    /// The cache lock is held only for the map access; the connection is handed
    /// out as an `Arc` and used after the guard is released.
    fn cached_connection(
        &self,
        key: &ConnectionKey,
        addr: &EndpointAddr,
    ) -> Option<Arc<Connection>> {
        if self.max_cached_connections == 0 {
            return None;
        }
        let now = std::time::Instant::now();
        let mut cache = self
            .connection_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.prune_cache(&mut cache, now);
        let mut stale = false;
        let found = match cache.get_mut(key) {
            Some(entry) => {
                if entry.addr.id != addr.id || entry.connection.close_reason().is_some() {
                    stale = true;
                    None
                } else {
                    entry.last_used = now;
                    Some(Arc::clone(&entry.connection))
                }
            }
            None => None,
        };
        if stale {
            cache.remove(key);
        }
        found
    }

    /// Caches `connection` for `(target, alpn)`.
    fn store_connection(
        &self,
        key: ConnectionKey,
        addr: EndpointAddr,
        connection: Arc<Connection>,
    ) {
        if self.max_cached_connections == 0 {
            return;
        }
        let now = std::time::Instant::now();
        let mut cache = self
            .connection_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.prune_cache(&mut cache, now);
        cache.insert(
            key,
            CachedConnection {
                connection,
                last_used: now,
                addr,
            },
        );
    }

    /// Forgets the cached connection for `(target, alpn)`.
    ///
    /// Every path that fails to carry an RPC on a connection calls this, so a
    /// dead connection is never reused for the next call.
    fn invalidate_connection(&self, key: &ConnectionKey) {
        self.connection_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(key);
    }

    /// Drops expired entries and evicts the least recently used ones over the
    /// cap. Called with the cache lock held; it never awaits and touches at most
    /// `max_cached_connections` entries.
    fn prune_cache(
        &self,
        cache: &mut HashMap<ConnectionKey, CachedConnection>,
        now: std::time::Instant,
    ) {
        let idle = self.connection_idle_timeout;
        cache.retain(|_, entry| now.saturating_duration_since(entry.last_used) < idle);
        let excess = cache.len().saturating_sub(self.max_cached_connections);
        if excess == 0 {
            return;
        }
        let mut by_age: Vec<(std::time::Instant, ConnectionKey)> = cache
            .iter()
            .map(|(key, entry)| (entry.last_used, key.clone()))
            .collect();
        by_age.sort_by_key(|(last_used, _)| *last_used);
        for (_, key) in by_age.into_iter().take(excess) {
            cache.remove(&key);
        }
    }

    /// Number of peer connections currently held for reuse.
    ///
    /// Exposed for tests and diagnostics; it does not affect the RPC path.
    pub fn cached_connection_count(&self) -> usize {
        self.connection_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }

    /// Sends one framed request over a cached connection, opening (and caching)
    /// a connection when there is none to reuse.
    ///
    /// A *cached* connection that fails **before the request was fully written**
    /// is dropped and the request is retried exactly once on a freshly
    /// established connection: the peer may have restarted, changed address, or
    /// closed an idle connection. A failure after that point is reported without
    /// a retry, because the peer may already have executed the request and
    /// retrying could apply it twice. A connection established by this call is
    /// never retried, so a peer that is down cannot make one RPC reconnect more
    /// than once.
    async fn send_request_cached(
        &self,
        target: &NodeId,
        addr: EndpointAddr,
        alpn: &[u8],
        payload: &[u8],
    ) -> Result<WireReply, RpcCallError> {
        let key = Self::connection_key(target, alpn);
        if let Some(connection) = self.cached_connection(&key, &addr) {
            match send_on_connection(&connection, payload).await {
                Ok(reply_bytes) => return decode_wire_reply(&reply_bytes),
                Err(failure) => {
                    self.invalidate_connection(&key);
                    if failure.delivered {
                        // The request reached the peer, which may already have
                        // acted on it. Retrying here could execute the operation
                        // twice, so report the failure and let the caller decide
                        // whether to try again.
                        return Err(failure.error);
                    }
                    tracing::debug!(
                        target = %target,
                        error = %failure.error.message,
                        "cached connection failed before delivery; reconnecting once"
                    );
                }
            }
        }
        let connection = Arc::new(
            connect_channel(&self.endpoint, addr.clone(), alpn, CHANNEL_CONNECT_TIMEOUT)
                .await
                .map_err(rpc_connect_error)?,
        );
        let reply_bytes = send_on_connection(&connection, payload)
            .await
            .map_err(|failure| failure.error)?;
        let reply = decode_wire_reply(&reply_bytes)?;
        self.store_connection(key, addr, connection);
        Ok(reply)
    }

    /// Imports an artifact into the local `iroh-blobs` store and returns its
    /// BLAKE3 hash.
    pub async fn add_blob(&self, name: &str, bytes: Vec<u8>) -> Result<Hash, ClusterError> {
        let tag = self
            .blobs
            .blobs()
            .add_bytes(bytes)
            .with_named_tag(name.as_bytes())
            .await
            .map_err(|error| ClusterError::Unavailable(format!("blob add failed: {error}")))?;
        Ok(tag.hash)
    }

    /// Fetches a blob from `source` over the blobs ALPN and stores it locally.
    pub async fn fetch_blob(
        &self,
        source: &NodeId,
        hash: Hash,
        name: &str,
    ) -> Result<Vec<u8>, ClusterError> {
        let addr = self
            .peers
            .get(source.as_str())
            .map(Ok)
            .unwrap_or_else(|| endpoint_addr_from_id(source.as_str()))?;
        // The blob channel is keyed separately from the control channel, so a
        // long transfer never shares a connection with Raft RPCs. The transfer
        // itself runs on its own QUIC stream and never holds the cache lock, so
        // caching the connection does not let one transfer occupy the transport.
        let key = Self::connection_key(source, iroh_blobs::ALPN);
        let cached = match self.cached_connection(&key, &addr) {
            Some(connection) => match self.fetch_blob_on(&connection, hash).await {
                Ok(bytes) => Some(bytes),
                Err(error) => {
                    self.invalidate_connection(&key);
                    // Retry once only when the connection is what failed. A
                    // transfer that timed out on a still-open connection means
                    // the peer is slow or does not serve the blob, and dialling
                    // again would just spend the transfer budget a second time.
                    if connection.close_reason().is_none() {
                        return Err(error);
                    }
                    tracing::debug!(
                        source = %source,
                        error = %error,
                        "cached blob connection was lost; reconnecting once"
                    );
                    None
                }
            },
            None => None,
        };
        let bytes = match cached {
            Some(bytes) => bytes,
            None => {
                let connection = Arc::new(
                    connect_channel(
                        &self.endpoint,
                        addr.clone(),
                        iroh_blobs::ALPN,
                        self.blob_connect_timeout,
                    )
                    .await
                    .map_err(blob_connect_error)?,
                );
                let bytes = self.fetch_blob_on(&connection, hash).await?;
                self.store_connection(key, addr, connection);
                bytes
            }
        };
        let tag = self
            .blobs
            .blobs()
            .add_bytes(bytes.clone())
            .with_named_tag(name.as_bytes())
            .await
            .map_err(|error| ClusterError::Unavailable(format!("blob store failed: {error}")))?;
        if tag.hash != hash {
            return Err(ClusterError::Unavailable(
                "fetched blob hash mismatch".to_owned(),
            ));
        }
        Ok(bytes)
    }

    /// Fetches one blob over an established connection.
    ///
    /// The whole-transfer budget still covers the transfer, exactly as it did
    /// when each fetch dialled its own connection.
    async fn fetch_blob_on(
        &self,
        connection: &Connection,
        hash: Hash,
    ) -> Result<Vec<u8>, ClusterError> {
        let progress = iroh_blobs::get::request::get_blob(connection.clone(), hash);
        let (bytes, _stats) =
            tokio::time::timeout(self.blob_transfer_timeout, progress.bytes_and_stats())
                .await
                .map_err(|_| ClusterError::Unavailable("blob transfer timed out".to_owned()))?
                .map_err(|error| {
                    ClusterError::Unavailable(format!("blob transfer failed: {error}"))
                })?;
        Ok(bytes.to_vec())
    }
}

/// Decodes a [`WireReply`] payload into the expected response type.
pub fn decode_reply<R: DeserializeOwned>(reply: WireReply) -> Result<R, RpcCallError> {
    match reply {
        WireReply::Ok(bytes) => bincode::deserialize(&bytes).map_err(|error| RpcCallError {
            message: format!("decode reply: {error}"),
            not_leader: None,
        }),
        WireReply::Err(message) => Err(RpcCallError {
            message,
            not_leader: None,
        }),
        WireReply::NotLeader(leader) => Err(RpcCallError {
            message: "remote node is not the Raft leader".to_owned(),
            not_leader: leader,
        }),
    }
}

/// Encodes a successful reply value.
pub fn ok_reply<T: Serialize>(value: &T) -> WireReply {
    match bincode::serialize(value) {
        Ok(bytes) => WireReply::Ok(bytes),
        Err(error) => WireReply::Err(format!("serialize reply: {error}")),
    }
}

/// Why a channel could not be established.
enum ConnectChannelError {
    /// The dial did not complete within its budget.
    TimedOut,
    /// The dial failed.
    Failed(String),
}

/// Opens a connection on `alpn` within `connect_timeout`.
///
/// Returns a transport-neutral error so each caller can map it onto its own
/// error type without changing the message it used before.
async fn connect_channel(
    endpoint: &Endpoint,
    addr: EndpointAddr,
    alpn: &[u8],
    connect_timeout: std::time::Duration,
) -> Result<Connection, ConnectChannelError> {
    tokio::time::timeout(connect_timeout, endpoint.connect(addr, alpn))
        .await
        .map_err(|_| ConnectChannelError::TimedOut)?
        .map_err(|error| ConnectChannelError::Failed(error.to_string()))
}

/// Maps a channel-connect failure onto the RPC error type.
fn rpc_connect_error(error: ConnectChannelError) -> RpcCallError {
    RpcCallError {
        message: match error {
            ConnectChannelError::TimedOut => "connection timed out".to_owned(),
            ConnectChannelError::Failed(message) => format!("connect failed: {message}"),
        },
        not_leader: None,
    }
}

/// Maps a channel-connect failure onto the cluster error type for blobs.
fn blob_connect_error(error: ConnectChannelError) -> ClusterError {
    match error {
        ConnectChannelError::TimedOut => {
            ClusterError::Unavailable("blob connection timed out".to_owned())
        }
        ConnectChannelError::Failed(message) => {
            ClusterError::Unavailable(format!("blob connection failed: {message}"))
        }
    }
}

/// A failure of one attempt to run a request on a connection.
struct AttemptFailure {
    /// The RPC-level error to report when the attempt is not retried.
    error: RpcCallError,
    /// Whether the request was fully written before the failure.
    ///
    /// A delivered request may already have been acted on by the peer, so
    /// retrying it could execute the operation twice. Only failures that
    /// happened before the request was fully written are safe to retry.
    delivered: bool,
}

/// Which step of one request attempt failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AttemptStage {
    /// Opening the bidirectional stream failed; no request bytes were sent.
    OpenStream,
    /// Writing the request frame failed after the stream was opened.
    WriteRequest,
    /// Finishing the request stream failed after the frame was written.
    FinishRequest,
    /// Reading the reply failed after the request was written.
    ReadReply,
}

impl AttemptStage {
    /// Whether the request may already have reached the peer at this stage.
    fn delivered(self) -> bool {
        !matches!(self, Self::OpenStream)
    }
}

/// Builds an attempt failure for `stage`, marking only a stream-open failure as
/// undelivered so a request is never retried once writing has begun.
fn attempt_failure(stage: AttemptStage, message: String) -> AttemptFailure {
    AttemptFailure {
        error: RpcCallError {
            message,
            not_leader: None,
        },
        delivered: stage.delivered(),
    }
}

/// Opens a stream on an established connection, sends one framed request, and
/// receives one framed reply's raw bytes.
async fn send_on_connection(
    connection: &Connection,
    payload: &[u8],
) -> Result<Vec<u8>, AttemptFailure> {
    let (mut send, mut recv) = connection.open_bi().await.map_err(|error| {
        attempt_failure(
            AttemptStage::OpenStream,
            format!("open stream failed: {error}"),
        )
    })?;
    write_frame(&mut send, payload).await.map_err(|error| {
        attempt_failure(
            AttemptStage::WriteRequest,
            format!("write request failed: {error}"),
        )
    })?;
    send.finish().map_err(|error| {
        attempt_failure(
            AttemptStage::FinishRequest,
            format!("finish request failed: {error}"),
        )
    })?;
    read_frame(&mut recv).await.map_err(|error| {
        attempt_failure(
            AttemptStage::ReadReply,
            format!("read reply failed: {error}"),
        )
    })
}

/// Decodes the raw bytes of a reply frame into a [`WireReply`].
fn decode_wire_reply(reply_bytes: &[u8]) -> Result<WireReply, RpcCallError> {
    bincode::deserialize(reply_bytes).map_err(|error| RpcCallError {
        message: format!("decode wire reply: {error}"),
        not_leader: None,
    })
}

/// Writes a length-prefixed frame.
pub async fn write_frame<W: tokio::io::AsyncWrite + Unpin>(
    writer: &mut W,
    payload: &[u8],
) -> Result<(), std::io::Error> {
    if payload.len() > DEFAULT_MAX_FRAME_BYTES {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "frame exceeds maximum size",
        ));
    }
    let len = u32::try_from(payload.len())
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "frame too large"))?;
    writer.write_all(&len.to_be_bytes()).await?;
    writer.write_all(payload).await?;
    writer.flush().await?;
    Ok(())
}

/// Reads a length-prefixed frame.
pub async fn read_frame<R: tokio::io::AsyncRead + Unpin>(
    reader: &mut R,
) -> Result<Vec<u8>, std::io::Error> {
    let mut len_bytes = [0u8; 4];
    reader.read_exact(&mut len_bytes).await?;
    let len = u32::from_be_bytes(len_bytes) as usize;
    if len > DEFAULT_MAX_FRAME_BYTES {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "frame exceeds maximum size",
        ));
    }
    // Grow with the data actually received. `vec![0u8; len]` would reserve the
    // whole declared frame before a single byte arrived, so a peer could make a
    // node allocate up to the cap just by sending a length header.
    let mut payload = Vec::with_capacity(len.min(FRAME_READ_CHUNK_BYTES));
    let mut chunk = vec![0u8; len.min(FRAME_READ_CHUNK_BYTES)];
    let mut remaining = len;
    while remaining > 0 {
        let take = remaining.min(chunk.len());
        reader.read_exact(&mut chunk[..take]).await?;
        payload.extend_from_slice(&chunk[..take]);
        remaining -= take;
    }
    Ok(payload)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_frame_spanning_several_read_chunks_round_trips() {
        // The reader grows its buffer in FRAME_READ_CHUNK_BYTES steps instead of
        // reserving the declared length up front, so a frame that spans several
        // chunks must still reassemble byte for byte.
        let payload: Vec<u8> = (0..(FRAME_READ_CHUNK_BYTES * 3 + 7))
            .map(|i| (i % 251) as u8)
            .collect();
        let mut framed = Vec::new();
        write_frame(&mut framed, &payload).await.unwrap();
        let mut cursor = std::io::Cursor::new(framed);
        assert_eq!(read_frame(&mut cursor).await.unwrap(), payload);
    }

    #[tokio::test]
    async fn a_truncated_frame_is_rejected() {
        // A length header far larger than the bytes that follow must fail on
        // EOF. The buffer only ever held what arrived (one read chunk), rather
        // than the 200 MiB the header claimed.
        let mut framed = Vec::new();
        framed.extend_from_slice(&(200u32 * 1024 * 1024).to_be_bytes());
        framed.extend_from_slice(&[1, 2, 3]);
        let mut cursor = std::io::Cursor::new(framed);
        assert!(read_frame(&mut cursor).await.is_err());
    }
    use iroh::SecretKey;

    /// A node id whose string form is a valid Iroh endpoint id.
    fn node_id_for(endpoint: &Endpoint) -> NodeId {
        NodeId::new(endpoint.id().to_string()).expect("endpoint id is a valid node id")
    }

    async fn minimal_endpoint() -> Endpoint {
        Endpoint::builder(iroh::endpoint::presets::Minimal)
            .secret_key(SecretKey::generate())
            .bind()
            .await
            .unwrap()
    }

    /// Regression: the acceptance cluster configures peers as
    /// `node-b=<endpoint-id>@127.0.0.1:<port>`, so the directory entry carries
    /// a direct IP that a Raft `BasicNode` address (endpoint id only) does
    /// not. Preferring the `BasicNode` fallback discarded that IP and pushed
    /// every Raft RPC onto discovery, which broke leadership-sensitive reads
    /// in `acceptance-phase3.sh`.
    #[tokio::test]
    async fn a_directory_entry_outranks_a_bare_endpoint_id_fallback() {
        let dir = tempfile::tempdir().unwrap();
        let local = minimal_endpoint().await;
        let peer = minimal_endpoint().await;
        let blobs = FsStore::load(dir.path().join("blobs")).await.unwrap();
        let target = NodeId::new("node-b").unwrap();
        let with_ip = EndpointAddr::new(peer.id()).with_ip_addr("127.0.0.1:9".parse().unwrap());
        let mut entries = BTreeMap::new();
        entries.insert(target.clone(), with_ip.clone());
        let transport = Transport::new(local, Arc::new(PeerDirectory::new(entries)), blobs);

        // The `BasicNode` fallback is endpoint-id-only and must NOT win.
        let bare = EndpointAddr::new(peer.id());
        assert_eq!(
            transport.resolve_target(&target, Some(bare)).unwrap(),
            with_ip
        );
        assert_eq!(transport.resolve_target(&target, None).unwrap(), with_ip);
    }

    #[tokio::test]
    async fn endpoint_addr_from_id_needs_no_peer_directory_entry() {
        let dir = tempfile::tempdir().unwrap();
        let endpoint = minimal_endpoint().await;
        let blobs = FsStore::load(dir.path().join("blobs")).await.unwrap();
        // An empty directory is exactly the post-restart state of a node whose
        // peers were learned dynamically (no `--cluster-peer` entries).
        let transport = Transport::new(
            endpoint.clone(),
            Arc::new(PeerDirectory::new(Vec::new())),
            blobs,
        );
        let target = node_id_for(&endpoint);

        // Before the fix this returned `unknown peer`; Raft then could not
        // reach a committed voter at all.
        let resolved = transport
            .resolve_target(&target, None)
            .expect("a committed voter must be resolvable without a directory entry");
        assert_eq!(resolved.id, endpoint.id());
        assert!(
            transport.peers.get(target.as_str()).is_none(),
            "the directory itself must remain untouched"
        );

        // With no directory entry, the durable `BasicNode` fallback is used.
        let explicit = EndpointAddr::new(endpoint.id());
        assert_eq!(
            transport
                .resolve_target(&target, Some(explicit.clone()))
                .unwrap(),
            explicit
        );
    }

    /// Regression: a restart of a dynamically joined node must be able to dial
    /// its peers. `BasicNode.addr` is the only address information Raft
    /// persists, so it has to carry the direct addresses — an endpoint-id-only
    /// address cannot be dialled when Iroh discovery is disabled.
    #[test]
    fn node_addr_round_trips_endpoint_id_and_direct_addrs() {
        let id = "00".repeat(32);
        let encoded = encode_node_addr(&id, &["127.0.0.1:9".to_owned(), "10.0.0.1:10".to_owned()]);
        assert_eq!(encoded, format!("{id}@127.0.0.1:9,10.0.0.1:10"));

        let addr = endpoint_addr_from_id(&encoded).unwrap();
        assert_eq!(addr.id.to_string(), id);
        assert_eq!(addr.addrs.len(), 2, "{addr:?}");

        // The legacy endpoint-id-only form still decodes, so a raft.sqlite3
        // written before the addresses were persisted keeps working.
        let legacy = endpoint_addr_from_id(&id).unwrap();
        assert_eq!(legacy.id.to_string(), id);
        assert!(legacy.addrs.is_empty());

        // No usable addresses degrades to the legacy form rather than emitting
        // a trailing `@`.
        assert_eq!(encode_node_addr(&id, &[]), id);
        assert_eq!(encode_node_addr(&id, &[String::new()]), id);

        // A malformed address is rejected rather than silently dropped.
        assert!(endpoint_addr_from_id(&format!("{id}@not-a-socket")).is_err());
    }

    #[test]
    fn endpoint_addr_from_id_rejects_a_non_endpoint_node_id() {
        // `NodeId` accepts characters Iroh endpoint ids do not (for example
        // uppercase), so the fallback must fail loudly rather than silently
        // targeting a wrong peer.
        let bogus = NodeId::new("NotAnEndpointId").unwrap();
        assert!(endpoint_addr_from_id(bogus.as_str()).is_err());
    }

    use std::sync::atomic::{AtomicUsize, Ordering};

    /// An endpoint bound to loopback so it can actually be dialled by IP.
    async fn loopback_endpoint(alpns: Vec<Vec<u8>>) -> Endpoint {
        Endpoint::builder(iroh::endpoint::presets::Minimal)
            .secret_key(SecretKey::generate())
            .alpns(alpns)
            .bind_addr("127.0.0.1:0".parse::<std::net::SocketAddr>().unwrap())
            .unwrap()
            .bind()
            .await
            .unwrap()
    }

    /// The direct address of a loopback endpoint.
    fn direct_addr(endpoint: &Endpoint) -> EndpointAddr {
        let socket = endpoint
            .bound_sockets()
            .into_iter()
            .next()
            .expect("a bound socket");
        EndpointAddr::new(endpoint.id()).with_ip_addr(socket)
    }

    /// A peer that answers every control request with an empty `WireReply::Ok`
    /// and counts how many connections it accepted.
    async fn counting_peer() -> (Endpoint, Arc<AtomicUsize>) {
        let endpoint = loopback_endpoint(vec![ALPN_CONTROL.to_vec()]).await;
        let accepted = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&accepted);
        let server = endpoint.clone();
        tokio::spawn(async move {
            while let Some(incoming) = server.accept().await {
                let Ok(connection) = incoming.await else {
                    continue;
                };
                counter.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    while let Ok((mut send, mut recv)) = connection.accept_bi().await {
                        if read_frame(&mut recv).await.is_err() {
                            break;
                        }
                        let Ok(reply) = bincode::serialize(&WireReply::Ok(Vec::new())) else {
                            break;
                        };
                        let _ = write_frame(&mut send, &reply).await;
                        let _ = send.finish();
                    }
                });
            }
        });
        (endpoint, accepted)
    }

    /// Reuse: three consecutive RPCs to one peer must share a single connection
    /// instead of dialling one per RPC.
    #[tokio::test]
    async fn consecutive_rpcs_to_one_peer_reuse_one_connection() {
        let (server, accepted) = counting_peer().await;
        let client = loopback_endpoint(Vec::new()).await;
        let dir = tempfile::tempdir().unwrap();
        let blobs = FsStore::load(dir.path().join("blobs")).await.unwrap();
        let target = node_id_for(&server);
        let peers = Arc::new(PeerDirectory::new(vec![(
            target.clone(),
            direct_addr(&server),
        )]));
        let transport = Transport::new(client, peers, blobs);

        for _ in 0..3 {
            let reply: () = transport
                .call(&target, ALPN_CONTROL, &())
                .await
                .expect("rpc succeeds");
            assert_eq!(reply, ());
        }

        assert_eq!(
            accepted.load(Ordering::SeqCst),
            1,
            "three RPCs to one peer must reuse a single connection"
        );
        assert_eq!(transport.cached_connection_count(), 1);
    }

    /// A peer that closes the connection after one RPC must be reconnected for
    /// the next one: the stale handle must not keep failing every call.
    #[tokio::test]
    async fn a_peer_that_closed_the_connection_is_reconnected() {
        let server = loopback_endpoint(vec![ALPN_CONTROL.to_vec()]).await;
        let accepted = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&accepted);
        let accept_endpoint = server.clone();
        tokio::spawn(async move {
            while let Some(incoming) = accept_endpoint.accept().await {
                let Ok(connection) = incoming.await else {
                    continue;
                };
                counter.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    if let Ok((mut send, mut recv)) = connection.accept_bi().await
                        && read_frame(&mut recv).await.is_ok()
                        && let Ok(reply) = bincode::serialize(&WireReply::Ok(Vec::new()))
                    {
                        let _ = write_frame(&mut send, &reply).await;
                        let _ = send.finish();
                    }
                    // Let the reply be read, then drop the connection so the
                    // client's cached handle goes stale.
                    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
                    connection.close(1u32.into(), b"stale");
                });
            }
        });

        let client = loopback_endpoint(Vec::new()).await;
        let dir = tempfile::tempdir().unwrap();
        let blobs = FsStore::load(dir.path().join("blobs")).await.unwrap();
        let target = node_id_for(&server);
        let peers = Arc::new(PeerDirectory::new(vec![(
            target.clone(),
            direct_addr(&server),
        )]));
        let transport = Transport::new(client, peers, blobs);

        let _: () = transport
            .call(&target, ALPN_CONTROL, &())
            .await
            .expect("first rpc");
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        let _: () = transport
            .call(&target, ALPN_CONTROL, &())
            .await
            .expect("second rpc after the peer closed the cached connection");

        assert_eq!(
            accepted.load(Ordering::SeqCst),
            2,
            "the stale connection must be replaced, not reused"
        );
    }

    /// The reuse assertion above is only meaningful because a disabled cache
    /// dials once per RPC, which is the pre-cache behaviour the default must
    /// remain able to fall back to.
    #[tokio::test]
    async fn a_disabled_cache_dials_once_per_rpc() {
        let (server, accepted) = counting_peer().await;
        let client = loopback_endpoint(Vec::new()).await;
        let dir = tempfile::tempdir().unwrap();
        let blobs = FsStore::load(dir.path().join("blobs")).await.unwrap();
        let target = node_id_for(&server);
        let peers = Arc::new(PeerDirectory::new(vec![(
            target.clone(),
            direct_addr(&server),
        )]));
        let transport = Transport::new(client, peers, blobs)
            .with_connection_cache(0, std::time::Duration::from_secs(300));

        for _ in 0..3 {
            let _: () = transport
                .call(&target, ALPN_CONTROL, &())
                .await
                .expect("rpc succeeds");
        }

        assert_eq!(accepted.load(Ordering::SeqCst), 3);
        assert_eq!(transport.cached_connection_count(), 0);
    }

    /// A failure after the request was fully written must not be retried: the
    /// peer may already have executed it, and retrying could apply it twice.
    /// The dead connection must still be dropped so the next call reconnects.
    #[tokio::test]
    async fn a_delivered_request_is_not_retried() {
        let server = loopback_endpoint(vec![ALPN_CONTROL.to_vec()]).await;
        let accepted = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&accepted);
        let accept_endpoint = server.clone();
        tokio::spawn(async move {
            while let Some(incoming) = accept_endpoint.accept().await {
                let Ok(connection) = incoming.await else {
                    continue;
                };
                counter.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    let mut served = 0usize;
                    while let Ok((mut send, mut recv)) = connection.accept_bi().await {
                        if read_frame(&mut recv).await.is_err() {
                            break;
                        }
                        served += 1;
                        if served == 1 {
                            let Ok(reply) = bincode::serialize(&WireReply::Ok(Vec::new())) else {
                                break;
                            };
                            let _ = write_frame(&mut send, &reply).await;
                            let _ = send.finish();
                        } else {
                            // Read the request, then drop the connection without
                            // replying: the client sees a failure after the
                            // request was fully delivered.
                            connection.close(1u32.into(), b"dropped");
                            break;
                        }
                    }
                });
            }
        });

        let client = loopback_endpoint(Vec::new()).await;
        let dir = tempfile::tempdir().unwrap();
        let blobs = FsStore::load(dir.path().join("blobs")).await.unwrap();
        let target = node_id_for(&server);
        let peers = Arc::new(PeerDirectory::new(vec![(
            target.clone(),
            direct_addr(&server),
        )]));
        let transport = Transport::new(client, peers, blobs);

        let _: () = transport
            .call(&target, ALPN_CONTROL, &())
            .await
            .expect("first rpc");
        let second: Result<(), _> = transport.call(&target, ALPN_CONTROL, &()).await;
        assert!(
            second.is_err(),
            "a failure after delivery must be reported, not retried"
        );
        assert_eq!(
            accepted.load(Ordering::SeqCst),
            1,
            "a delivered failure must not reconnect"
        );
        assert_eq!(transport.cached_connection_count(), 0);

        // The dead connection was dropped, so the next call reconnects.
        let _: () = transport
            .call(&target, ALPN_CONTROL, &())
            .await
            .expect("third rpc reconnects");
        assert_eq!(accepted.load(Ordering::SeqCst), 2);
    }

    /// A peer whose endpoint id changed under the same node id must not be
    /// served the previous peer's connection.
    #[tokio::test]
    async fn a_changed_peer_endpoint_id_drops_the_cached_connection() {
        let (server_a, accepted_a) = counting_peer().await;
        let (server_b, accepted_b) = counting_peer().await;
        let client = loopback_endpoint(Vec::new()).await;
        let dir = tempfile::tempdir().unwrap();
        let blobs = FsStore::load(dir.path().join("blobs")).await.unwrap();
        let target = NodeId::new("node-a").unwrap();
        let peers = Arc::new(PeerDirectory::new(vec![(
            target.clone(),
            direct_addr(&server_a),
        )]));
        let transport = Transport::new(client, peers, blobs);

        let _: () = transport
            .call(&target, ALPN_CONTROL, &())
            .await
            .expect("rpc to the first endpoint");
        assert_eq!(accepted_a.load(Ordering::SeqCst), 1);

        // The node id now resolves to a different endpoint (the peer restarted
        // with a new key, or the address was reassigned).
        transport.peers.insert(&target, direct_addr(&server_b));
        let _: () = transport
            .call(&target, ALPN_CONTROL, &())
            .await
            .expect("rpc to the second endpoint");

        assert_eq!(
            accepted_a.load(Ordering::SeqCst),
            1,
            "the old endpoint must not serve the new peer's RPCs"
        );
        assert_eq!(accepted_b.load(Ordering::SeqCst), 1);
    }

    /// The loopback socket an endpoint is actually bound to.
    fn loopback_socket(endpoint: &Endpoint) -> std::net::SocketAddr {
        endpoint
            .bound_sockets()
            .into_iter()
            .next()
            .expect("a bound socket")
    }

    /// A transparent UDP relay in front of a peer's endpoint.
    ///
    /// Stage 2.1 of `docs/next-steps.md` needs a peer that dies *without* a
    /// graceful close: the endpoint must stay alive, so no QUIC
    /// `CONNECTION_CLOSE` is ever sent, while none of its packets get through.
    /// A relay gives exactly that — after [`Self::cut`] it keeps reading
    /// datagrams off its socket and drops them, in both directions.
    struct SilentBlackhole {
        socket: Arc<tokio::net::UdpSocket>,
        forward: Arc<std::sync::atomic::AtomicBool>,
    }

    impl SilentBlackhole {
        /// Binds a relay that forwards to `server` until [`Self::cut`].
        async fn in_front_of(server: std::net::SocketAddr) -> Self {
            let socket = Arc::new(
                tokio::net::UdpSocket::bind("127.0.0.1:0")
                    .await
                    .expect("bind the relay"),
            );
            let forward = Arc::new(std::sync::atomic::AtomicBool::new(true));
            let relay = Arc::clone(&socket);
            let enabled = Arc::clone(&forward);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 64 * 1024];
                let mut client: Option<std::net::SocketAddr> = None;
                loop {
                    let Ok((len, from)) = relay.recv_from(&mut buf).await else {
                        break;
                    };
                    if !enabled.load(Ordering::SeqCst) {
                        // The peer is "dead" but nothing was closed: the packet
                        // is consumed and dropped, so the client sees no ACK
                        // and no close.
                        continue;
                    }
                    if from == server {
                        if let Some(client) = client {
                            let _ = relay.send_to(&buf[..len], client).await;
                        }
                    } else {
                        client = Some(from);
                        let _ = relay.send_to(&buf[..len], server).await;
                    }
                }
            });
            Self { socket, forward }
        }

        /// The relay's own address, which the peer directory advertises.
        fn addr(&self) -> std::net::SocketAddr {
            self.socket.local_addr().expect("relay local addr")
        }

        /// Stops forwarding in both directions without touching either endpoint.
        fn cut(&self) {
            self.forward.store(false, Ordering::SeqCst);
        }
    }

    /// Stage 2.1: how long does the first control RPC take when the path to a
    /// peer dies without a graceful close?
    ///
    /// The connection cache keeps a `(node id, alpn)` connection alive, so a
    /// peer that is gone but never closed its QUIC connection is only noticed
    /// when the connection itself fails or the RPC budget runs out. The peer's
    /// endpoint stays alive behind [`SilentBlackhole`], so nothing is closed;
    /// only its packets stop arriving.
    ///
    /// Run at production settings — Iroh's own keep-alive (5s) and direct-path
    /// idle timeout (15s), and the transport's [`RPC_TIMEOUT`] — and prints what
    /// it measures, so the decision in `docs/next-steps.md` §2.1 rests on data
    /// rather than a guess. `--nocapture` shows the numbers.
    ///
    /// The assertion is the *bound*, not a particular outcome: Iroh's multipath
    /// can route around a single dead path, so the first call either spends the
    /// whole budget and fails, or succeeds quickly — depending on whether path
    /// migration won the race. The worst case is recorded in
    /// `docs/operations.md` §6.1.
    ///
    /// `SYSTEMW_DEAD_PEER_PATH_IDLE_MS` lowers the client's per-path idle
    /// timeout for re-measuring whether that knob bounds the first call; unset
    /// means the production default.
    #[tokio::test]
    async fn a_silently_dead_path_costs_at_most_one_rpc_budget() {
        let (server, accepted) = counting_peer().await;
        let relay = SilentBlackhole::in_front_of(loopback_socket(&server)).await;
        let mut builder = Endpoint::builder(iroh::endpoint::presets::Minimal)
            .secret_key(SecretKey::generate())
            .bind_addr("127.0.0.1:0".parse::<std::net::SocketAddr>().unwrap())
            .unwrap();
        if let Some(ms) = std::env::var("SYSTEMW_DEAD_PEER_PATH_IDLE_MS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
        {
            builder = builder.transport_config(
                iroh::endpoint::QuicTransportConfig::builder()
                    .default_path_max_idle_timeout(std::time::Duration::from_millis(ms))
                    .build(),
            );
        }
        let client = builder.bind().await.unwrap();
        let dir = tempfile::tempdir().unwrap();
        let blobs = FsStore::load(dir.path().join("blobs")).await.unwrap();
        let target = node_id_for(&server);
        let peers = Arc::new(PeerDirectory::new(vec![(
            target.clone(),
            EndpointAddr::new(server.id()).with_ip_addr(relay.addr()),
        )]));
        let transport = Transport::new(client, peers, blobs);

        // A healthy RPC through the relay caches the connection.
        let _: () = transport
            .call(&target, ALPN_CONTROL, &())
            .await
            .expect("healthy rpc");
        assert_eq!(transport.cached_connection_count(), 1);

        // The peer is now unreachable, but its endpoint is still alive and has
        // sent no close: the cached connection looks healthy to the transport.
        relay.cut();

        let first_started = std::time::Instant::now();
        let first: Result<(), _> = transport.call(&target, ALPN_CONTROL, &()).await;
        let first_elapsed = first_started.elapsed();

        // The second call starts from a fresh dial. It is printed, not asserted:
        // Iroh's multipath may have learned the peer's real address during the
        // first handshake and can route around a single dead path, which is the
        // difference between "this path died" and "the whole peer died".
        let second_started = std::time::Instant::now();
        let second: Result<(), _> = transport.call(&target, ALPN_CONTROL, &()).await;
        let second_elapsed = second_started.elapsed();

        println!(
            "silently dead path: first RPC {first_elapsed:?} (failed: {}), second RPC \
             {second_elapsed:?} (failed: {}), accepted connections {}",
            first.is_err(),
            second.is_err(),
            accepted.load(Ordering::SeqCst)
        );

        // Whichever way Iroh reacts, the operator-visible wait for the first
        // call after the path dies is bounded by the transport's own budget.
        //
        // There are two outcomes and both are acceptable:
        //  * no alternate path — the call spends the whole budget and fails,
        //    which is the recorded worst case in `docs/operations.md` §6.1; or
        //  * Iroh's multipath already learned the peer's real address during the
        //    handshake and routes around the dead path, so the call succeeds
        //    quickly. Whether that migration has happened by the time the path
        //    is cut is a race, so the test must not assert either outcome.
        //
        // What must never happen is a call that outlives `RPC_TIMEOUT`: that
        // would mean failover detection regressed.
        assert!(
            first_elapsed <= RPC_TIMEOUT + std::time::Duration::from_secs(1),
            "the first RPC after a silent path death took {first_elapsed:?}, over the {RPC_TIMEOUT:?} rpc budget"
        );
        assert!(
            second_elapsed <= RPC_TIMEOUT + std::time::Duration::from_secs(1),
            "the second RPC after a silent path death took {second_elapsed:?}, over the {RPC_TIMEOUT:?} rpc budget"
        );
    }

    /// Only failing to open the stream is safe to retry: once frame writing
    /// starts, the peer may already have received and acted on the request.
    #[test]
    fn only_an_open_stream_failure_is_undelivered() {
        let stages = [
            (AttemptStage::OpenStream, false),
            (AttemptStage::WriteRequest, true),
            (AttemptStage::FinishRequest, true),
            (AttemptStage::ReadReply, true),
        ];
        for (stage, expected) in stages {
            let failure = attempt_failure(stage, "test failure".to_owned());
            assert_eq!(
                failure.delivered, expected,
                "stage {stage:?} must have delivered={expected}"
            );
        }
    }
}
