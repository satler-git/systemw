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

const MAX_FRAME_BYTES: usize = 512 * 1024 * 1024;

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
}

impl Transport {
    /// Creates a transport over an endpoint and blob store.
    pub fn new(endpoint: Endpoint, peers: Arc<PeerDirectory>, blobs: FsStore) -> Self {
        Self {
            endpoint,
            peers,
            blobs,
        }
    }

    /// Sends a framed RPC to `target` on `alpn` and decodes the reply.
    pub async fn call<T: Serialize, R: DeserializeOwned>(
        &self,
        target: &NodeId,
        alpn: &[u8],
        request: &T,
    ) -> Result<R, RpcCallError> {
        let addr = self
            .peers
            .get(target.as_str())
            .ok_or_else(|| RpcCallError {
                message: format!("unknown peer `{target}`"),
                not_leader: None,
            })?;
        let payload = bincode::serialize(request).map_err(|error| RpcCallError {
            message: format!("serialize request: {error}"),
            not_leader: None,
        })?;
        let reply = tokio::time::timeout(
            std::time::Duration::from_secs(15),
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
        let addr = self
            .peers
            .get(target.as_str())
            .ok_or_else(|| RpcCallError {
                message: format!("unknown peer `{target}`"),
                not_leader: None,
            })?;
        tokio::time::timeout(
            std::time::Duration::from_secs(15),
            send_request(&self.endpoint, addr, alpn, payload),
        )
        .await
        .map_err(|_| RpcCallError {
            message: "rpc timed out".to_owned(),
            not_leader: None,
        })?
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
            .ok_or_else(|| ClusterError::Unavailable(format!("unknown peer `{source}`")))?;
        let connection = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            self.endpoint.connect(addr, iroh_blobs::ALPN),
        )
        .await
        .map_err(|_| ClusterError::Unavailable("blob connection timed out".to_owned()))?
        .map_err(|error| ClusterError::Unavailable(format!("blob connection failed: {error}")))?;
        let progress = iroh_blobs::get::request::get_blob(connection, hash);
        let (bytes, _stats) = tokio::time::timeout(
            std::time::Duration::from_secs(60),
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
    if payload.len() > MAX_FRAME_BYTES {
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
    if len > MAX_FRAME_BYTES {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "frame exceeds maximum size",
        ));
    }
    let mut payload = vec![0u8; len];
    reader.read_exact(&mut payload).await?;
    Ok(payload)
}
