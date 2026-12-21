//! Iroh transport: four ALPN-separated channels and length-prefixed RPC
//! framing (systemw.md §5.6).

use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::{Arc, RwLock};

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
        let reply = tokio::time::timeout(
            timeout,
            send_request(&self.endpoint, addr, alpn, &payload),
        )
        .await
        .map_err(|_| RpcCallError {
            message: "rpc timed out".to_owned(),
            not_leader: None,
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
        tokio::time::timeout(
            self.rpc_timeout,
            send_request(&self.endpoint, addr, alpn, payload),
        )
        .await
        .map_err(|_| RpcCallError {
            message: "rpc timed out".to_owned(),
            not_leader: None,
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
        let connection = tokio::time::timeout(
            self.blob_connect_timeout,
            self.endpoint.connect(addr, iroh_blobs::ALPN),
        )
        .await
        .map_err(|_| ClusterError::Unavailable("blob connection timed out".to_owned()))?
        .map_err(|error| ClusterError::Unavailable(format!("blob connection failed: {error}")))?;
        let progress = iroh_blobs::get::request::get_blob(connection, hash);
        let (bytes, _stats) = tokio::time::timeout(
            self.blob_transfer_timeout,
            progress.bytes_and_stats(),
        )
        .await
        .map_err(|_| ClusterError::Unavailable("blob transfer timed out".to_owned()))?
        .map_err(|error| ClusterError::Unavailable(format!("blob transfer failed: {error}")))?;
        let bytes = bytes.to_vec();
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

/// Opens a stream, sends one framed request, and receives one framed reply.
pub async fn send_request(
    endpoint: &Endpoint,
    addr: EndpointAddr,
    alpn: &[u8],
    payload: &[u8],
) -> Result<WireReply, RpcCallError> {
    // The connection-establishment slice of an RPC is kept below the whole-call
    // budget on purpose: it is an implementation detail of `send_request`, not
    // a deployment threshold, so it is not separately configurable.
    let connection = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        endpoint.connect(addr, alpn),
    )
    .await
    .map_err(|_| RpcCallError {
        message: "connection timed out".to_owned(),
        not_leader: None,
    })?
    .map_err(|error| RpcCallError {
        message: format!("connect failed: {error}"),
        not_leader: None,
    })?;
    let (mut send, mut recv) = connection.open_bi().await.map_err(|error| RpcCallError {
        message: format!("open stream failed: {error}"),
        not_leader: None,
    })?;
    write_frame(&mut send, payload)
        .await
        .map_err(|error| RpcCallError {
            message: format!("write request failed: {error}"),
            not_leader: None,
        })?;
    send.finish().map_err(|error| RpcCallError {
        message: format!("finish request failed: {error}"),
        not_leader: None,
    })?;
    let reply_bytes = read_frame(&mut recv).await.map_err(|error| RpcCallError {
        message: format!("read reply failed: {error}"),
        not_leader: None,
    })?;
    bincode::deserialize(&reply_bytes).map_err(|error| RpcCallError {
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
        let transport =
            Transport::new(local, Arc::new(PeerDirectory::new(entries)), blobs);

        // The `BasicNode` fallback is endpoint-id-only and must NOT win.
        let bare = EndpointAddr::new(peer.id());
        assert_eq!(transport.resolve_target(&target, Some(bare)).unwrap(), with_ip);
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
        let encoded = encode_node_addr(
            &id,
            &["127.0.0.1:9".to_owned(), "10.0.0.1:10".to_owned()],
        );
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
}
