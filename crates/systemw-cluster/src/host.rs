//! Node-side hooks invoked by the cluster control plane.
//!
//! `systemw-cluster` owns transport, Raft and handoff sequencing; the node
//! owns instance execution, storage and extensions. These DTOs and the
//! [`NodeHost`] trait are the boundary between them.

use std::collections::BTreeMap;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use systemw_domain::{AlarmUpdate, CommittedControl, Epoch, InstanceId, KvDelta};

/// One content-addressed artifact (`.wasm` or assets bundle) moved through
/// `iroh-blobs` during handoff Prepare.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Artifact {
    /// `sha256:<64hex>` digest verified by the node CAS.
    pub digest: String,
    /// Raw artifact bytes.
    pub bytes: Vec<u8>,
}

/// Everything the target node needs to host an instance, except node-local
/// secrets and credentials (which never leave their node).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HandoffPackage {
    /// Node-defined metadata (app/instance manifests, revision, approvals).
    pub metadata: Vec<u8>,
    /// Artifact bytes distributed via `iroh-blobs`.
    pub artifacts: Vec<Artifact>,
}

/// Whether a node can host an instance at handoff Prepare time.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum HostReadiness {
    /// Placement, secrets, extensions and health all satisfy the instance.
    Ready,
    /// Node cannot host the instance; the reason is safe to display.
    Unavailable(String),
}

/// Proxied HTTP request forwarded to the current owner node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProxyRequest {
    /// Target instance.
    pub instance_id: InstanceId,
    /// Call chain for cross-node loop/hop detection.
    #[serde(default)]
    pub chain: Vec<InstanceId>,
    /// HTTP method.
    pub method: String,
    /// Path and query, without authority.
    pub path_with_query: String,
    /// Request headers.
    pub headers: Vec<(String, Vec<u8>)>,
    /// Request body.
    pub body: Vec<u8>,
}

/// Proxied HTTP response returned by the owner node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProxyResponse {
    /// Status code.
    pub status: u16,
    /// Response headers.
    pub headers: Vec<(String, Vec<u8>)>,
    /// Response body.
    pub body: Vec<u8>,
}

/// Hooks implemented by `systemw-node` and called by `systemw-cluster`.
///
/// All methods return `Err(String)` with a human-readable reason; errors are
/// never allowed to contain secret values.
#[async_trait]
pub trait NodeHost: Send + Sync {
    /// Exports metadata and artifacts for an instance owned by this node.
    async fn export_package(&self, instance: &InstanceId) -> Result<HandoffPackage, String>;

    /// Installs the package on the target and validates node type, secrets,
    /// extension provisioning and health. Must not start the instance yet.
    async fn prepare_package(
        &self,
        instance: &InstanceId,
        metadata: Vec<u8>,
        artifacts: Vec<Artifact>,
    ) -> Result<HostReadiness, String>;

    /// Stops admission, drains in-flight work, freezes state and returns an
    /// encoded `StateBundle` cut at `epoch`.
    async fn freeze_instance(&self, instance: &InstanceId, epoch: Epoch)
    -> Result<Vec<u8>, String>;

    /// Pre-commit failure: resumes the frozen owner (caller already verified
    /// the committed view still names this node and epoch).
    async fn resume_after_abort(&self, instance: &InstanceId) -> Result<(), String>;

    /// Durably stages the transferred bundle without activating it.
    async fn stage_bundle(
        &self,
        instance: &InstanceId,
        epoch: Epoch,
        bundle: Vec<u8>,
    ) -> Result<(), String>;

    /// Post-commit: installs the staged bundle (or replicated state after a
    /// takeover) under the committed ownership and starts triggers/routers.
    async fn activate_instance(
        &self,
        instance: &InstanceId,
        committed: CommittedControl,
        from_handoff: bool,
    ) -> Result<(), String>;

    /// Post-commit: source drops its frozen state and fences old execution.
    async fn release_instance(
        &self,
        instance: &InstanceId,
        committed: CommittedControl,
    ) -> Result<(), String>;

    /// Aborts staging on the target.
    async fn discard_staged(&self, instance: &InstanceId) -> Result<(), String>;

    /// Side-effect-free placement probe (health, secrets, extensions).
    async fn probe_readiness(&self, instance: &InstanceId) -> Result<HostReadiness, String>;

    /// Handles an HTTP request forwarded to this node as the owner.
    async fn handle_proxy(&self, request: ProxyRequest) -> Result<ProxyResponse, String>;

    /// Replaces replica state with a full snapshot from the current owner
    /// (asynchronous replication and strict resynchronization).
    async fn replicate_snapshot(
        &self,
        instance: &InstanceId,
        epoch: Epoch,
        kv_seq: u64,
        kv: BTreeMap<String, Vec<u8>>,
        alarm: Option<AlarmUpdate>,
    ) -> Result<(), String>;

    /// Applies a replicated checkpoint from the owner (strict replication).
    async fn replicate_checkpoint(
        &self,
        instance: &InstanceId,
        epoch: Epoch,
        kv_seq: u64,
        delta: KvDelta,
        alarm: Option<AlarmUpdate>,
    ) -> Result<(), String>;
}
