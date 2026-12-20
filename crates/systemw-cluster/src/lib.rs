//! Cluster control-plane boundary for `systemw` (systemw.md §7).
//!
//! Phase 1 provides [`control::StandaloneControlPlane`]; Phase 3 adds Iroh
//! transport (four ALPN channels), `iroh-blobs` distribution, an OpenRaft
//! 0.10.2 control plane, State Bundle transfer, the five-step graceful
//! handoff, Active Membership changes and the draining HTTP proxy.

pub mod cluster;
pub mod control;
pub mod host;
pub mod raft;
pub mod transport;

pub use cluster::{
    ClusterConfig, ClusterInfo, ClusterNode, MemberInfo, PeerConfig, ProxyError,
    endpoint_id_from_secret, generate_secret_key,
};
pub use control::{ClusterError, ControlPlane, StandaloneControlPlane};
pub use host::{Artifact, HandoffPackage, HostReadiness, NodeHost, ProxyRequest, ProxyResponse};
