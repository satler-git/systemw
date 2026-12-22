//! Node service layer: artifact staging, publish/plan/apply orchestration,
//! approval enforcement, trigger execution, and management API operations.

use std::collections::{BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use sha2::{Digest, Sha256};
use systemw_cluster::{ControlPlane as _, ProxyError, ProxyRequest};
use systemw_domain::{AppId, Epoch, ExtId, InstanceId, TriggerName, UnixMicros};
use systemw_protocol::admin::{ArtifactRef, CapabilityApproval, InstancePlan, InstanceSummary};
use systemw_protocol::capability::EffectiveCapabilities;
use systemw_protocol::digest::{BlobId, ContentDigest, compute_revision_id};
use systemw_protocol::manifest::{
    AppManifest, Ingress, InstanceManifest, parse_app_manifest, parse_instance_manifest,
    validate_instance_against_app,
};
use systemw_protocol::wit::{WitContract, WitInterfaceRef, WitPolicy, validate_component_wit};
use systemw_runtime::{
    CheckpointSink, CompiledComponent, ComponentInterfaces, Extension, ExtensionCapabilities,
    ExtensionConfig, ExtensionContext, HttpEvent, HttpRequestData, HttpResponseData, HttpTimeouts,
    InternalHttpRequest, InternalHttpResponse, InternalHttpRouter, LeaseFence, LogRecord,
    OutgoingHttpPolicy, RunConfig, RunOutcome, SecretHeaderRule, SubscribeEvent, TriggerInvocation,
};
use systemw_store::{
    AppRevisionRecord, CapabilityApprovalRecord, InstanceCapabilitiesRecord, InstanceRecord,
    StoredLog,
};

use crate::clock::now_micros;
use crate::node::{Node, NodeError, stopped_setting_key};
use crate::trigger::TriggerKind;

pub(crate) use crate::trigger::node_type_allowed;

/// Summary returned after a node-triggered invocation.
#[derive(Debug, Clone)]
pub struct NodeRunSummary {
    /// Captured log entries (also appended to the store).
    pub logs: Vec<StoredLog>,
    /// Number of checkpoints committed during the invocation.
    pub checkpoints: u32,
    /// Outgoing HTTP audit events.
    pub http_events: Vec<HttpEvent>,
    /// Response for HTTP invocations.
    pub http_response: Option<HttpResponseData>,
}

/// Maximum number of distinct instances in one internal mesh call chain.
pub(crate) const MAX_INTERNAL_HTTP_HOPS: usize = 8;

/// `approved_by` marker recorded when an apply needs no explicit approval
/// because the effective capability set did not grow (systemw.md §3.5). It is
/// deliberately distinguishable from a human approver so audits can tell the
/// two apart.
pub const IMPLICIT_APPROVAL_APPROVER: &str = "implicit:no-new-capabilities";

/// Maps store failures to a `NodeError` the management API can present with a
/// meaningful code. A baseline without an approval is an approval problem, not
/// an internal error.
fn map_store_error(err: systemw_store::StoreError) -> NodeError {
    match err {
        systemw_store::StoreError::MissingCapabilityApproval { .. } => NodeError::ApprovalRequired,
        other => NodeError::Store(other),
    }
}

/// Routes `http://<instance>.systemw.internal/...` to a local instance's
/// `wasi:http/handler` while preventing cycles and unbounded chains.
struct NodeInternalHttpRouter {
    node: Weak<Node>,
    caller: InstanceId,
    chain: Arc<BTreeSet<InstanceId>>,
}

struct InternalWaitGuard {
    waits: Arc<Mutex<HashMap<InstanceId, Vec<InstanceId>>>>,
    caller: InstanceId,
    target: InstanceId,
}

impl Drop for InternalWaitGuard {
    fn drop(&mut self) {
        let mut waits = self
            .waits
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let remove_key = if let Some(targets) = waits.get_mut(&self.caller) {
            if let Some(position) = targets.iter().position(|target| target == &self.target) {
                targets.swap_remove(position);
            }
            targets.is_empty()
        } else {
            false
        };
        if remove_key {
            waits.remove(&self.caller);
        }
    }
}

fn internal_wait_creates_cycle(
    waits: &HashMap<InstanceId, Vec<InstanceId>>,
    caller: &InstanceId,
    target: &InstanceId,
) -> bool {
    let mut stack = vec![target.clone()];
    let mut visited = BTreeSet::new();
    while let Some(current) = stack.pop() {
        if &current == caller {
            return true;
        }
        if !visited.insert(current.clone()) {
            continue;
        }
        if let Some(next) = waits.get(&current) {
            stack.extend(next.iter().cloned());
        }
    }
    false
}

struct LeaseKeeperGuard {
    handle: Option<tokio::task::JoinHandle<()>>,
}

impl LeaseKeeperGuard {
    fn new(handle: tokio::task::JoinHandle<()>) -> Self {
        Self {
            handle: Some(handle),
        }
    }

    fn abort(&mut self) {
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

impl Drop for LeaseKeeperGuard {
    fn drop(&mut self) {
        self.abort();
    }
}

#[async_trait::async_trait]
impl InternalHttpRouter for NodeInternalHttpRouter {
    async fn route(&self, request: InternalHttpRequest) -> Result<InternalHttpResponse, String> {
        let Some(node) = self.node.upgrade() else {
            return Err("internal mesh router is shutting down".to_owned());
        };
        let InternalHttpRequest {
            instance_id,
            method,
            path_with_query,
            headers,
            body,
        } = request;
        if self.chain.contains(&instance_id) || self.chain.len() >= MAX_INTERNAL_HTTP_HOPS {
            return Err("internal mesh routing loop or hop limit".to_owned());
        }
        let mut chain = (*self.chain).clone();
        chain.insert(instance_id.clone());
        {
            let mut waits = node
                .internal_waits
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if internal_wait_creates_cycle(&waits, &self.caller, &instance_id) {
                return Err("internal mesh routing loop or hop limit".to_owned());
            }
            waits
                .entry(self.caller.clone())
                .or_default()
                .push(instance_id.clone());
        }
        let _wait_guard = InternalWaitGuard {
            waits: Arc::clone(&node.internal_waits),
            caller: self.caller.clone(),
            target: instance_id.clone(),
        };
        let request = HttpRequestData {
            method,
            scheme: "http".to_owned(),
            authority: instance_id.internal_host(),
            path_with_query,
            headers,
            body,
        };
        if let Some(cluster) = node.cluster() {
            let proxy_request = ProxyRequest {
                instance_id: instance_id.clone(),
                // Only hops visited *before* the target travel on the wire:
                // the receiving node inserts itself into the chain when it
                // handles the proxy request.
                chain: self.chain.iter().cloned().collect(),
                method: request.method,
                path_with_query: request.path_with_query,
                headers: request.headers,
                body: request.body,
            };
            let response = cluster
                .proxy_http(&instance_id, proxy_request)
                .await
                .map_err(|error| match error {
                    ProxyError::RetryAfter => {
                        "internal mesh target is in handoff; retry shortly".to_owned()
                    }
                    ProxyError::Unavailable(message) => {
                        format!("internal target unavailable: {message}")
                    }
                })?;
            return Ok(InternalHttpResponse {
                status: response.status,
                headers: response.headers,
                body: response.body,
            });
        }
        let timeout = node
            .runtime
            .config()
            .invocation_timeout
            .max(Duration::from_millis(1));
        let summary = tokio::time::timeout(
            timeout,
            node.handle_http_with_chain(&instance_id, request, Arc::new(chain)),
        )
        .await
        .map_err(|_| "internal target invocation timed out".to_owned())?
        .map_err(|error| match error {
            NodeError::NotFound(_) => "internal target instance not found".to_owned(),
            NodeError::Conflict(message) => {
                format!("internal target unavailable: {message}")
            }
            _ => {
                tracing::warn!(
                    target = %instance_id,
                    "internal HTTP target invocation failed"
                );
                "internal target invocation failed".to_owned()
            }
        })?;
        let response = summary
            .http_response
            .ok_or_else(|| "internal target returned no HTTP response".to_owned())?;
        Ok(InternalHttpResponse {
            status: response.status,
            headers: response.headers,
            body: response.body,
        })
    }
}

/// Resolved instance definition together with its App revision, WIT contract
/// metadata, effective capabilities, and compiled component.
#[derive(Clone)]
pub struct ResolvedInstance {
    /// Parsed instance manifest.
    pub instance: InstanceManifest,
    /// Parsed App manifest of the selected revision.
    pub app: AppManifest,
    /// Selected App revision record.
    pub revision: AppRevisionRecord,
    /// WIT contract extracted from the component.
    pub contract: WitContract,
    /// Effective capability set (approval-grade).
    pub capabilities: EffectiveCapabilities,
    /// Fingerprint of the effective capability set.
    pub fingerprint: ContentDigest,
    /// Compiled component ready for invocation.
    pub compiled: Arc<CompiledComponent>,
    /// Registered extensions configured by this instance with their contexts.
    pub(crate) extension_contexts: Vec<(Arc<dyn Extension>, ExtensionContext)>,
}

fn sha256_digest(bytes: &[u8]) -> ContentDigest {
    let digest = Sha256::digest(bytes);
    let mut hex = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{b:02x}");
    }
    ContentDigest::parse(format!("sha256:{hex}")).expect("sha256 digest is canonical")
}

fn contract_from_interfaces(interfaces: &ComponentInterfaces) -> Result<WitContract, NodeError> {
    let parse = |names: &[String]| -> Result<Vec<WitInterfaceRef>, NodeError> {
        names
            .iter()
            .map(|name| {
                WitInterfaceRef::parse(name).map_err(|err| {
                    NodeError::Manifest(format!(
                        "component declares an interface outside the allowlist: {err}"
                    ))
                })
            })
            .collect()
    };
    Ok(WitContract {
        imports: parse(&interfaces.imports)?,
        exports: parse(&interfaces.exports)?,
    })
}

/// True when the component exports the WIT interface a trigger kind routes to.
///
/// Takes a [`TriggerKind`] rather than a string so a typo is a compile error
/// and the namespace/interface mapping lives only in `trigger.rs`.
pub(crate) fn instance_exports_trigger(contract: &WitContract, kind: &TriggerKind) -> bool {
    kind.is_exported_by(contract)
}

/// True when the component exports an interface given by its three segments.
///
/// Only used for extension-defined trigger interfaces (e.g.
/// `harmion:subscribe/trigger`), which are not part of the manifest trigger
/// table: their export set is owned by the registered Extension.
fn contract_has_export(
    contract: &WitContract,
    namespace: &str,
    package: &str,
    iface: &str,
) -> bool {
    contract
        .exports
        .iter()
        .any(|i| i.namespace() == namespace && i.package() == package && i.interface() == iface)
}

fn validate_trigger_exports(
    instance: &InstanceManifest,
    contract: &WitContract,
) -> Result<(), NodeError> {
    // Every configured kind is checked, enabled or not: a disabled endpoint can
    // be enabled later without re-uploading the component, so the export
    // requirement still holds (unchanged from the previous per-literal checks).
    for kind in TriggerKind::ALL {
        if !kind.is_configured(instance) {
            continue;
        }
        let Some(export) = kind.wit_export() else {
            continue;
        };
        if !instance_exports_trigger(contract, kind) {
            return Err(NodeError::Manifest(format!(
                "{} is configured but the component does not export `{export}`",
                kind.manifest_label()
            )));
        }
    }
    Ok(())
}

struct StoreCheckpointSink {
    store: Arc<Mutex<systemw_store::Store>>,
    node_id: systemw_domain::NodeId,
    cluster: Option<Arc<systemw_cluster::ClusterNode>>,
    control: Arc<dyn systemw_cluster::ControlPlane>,
    node: Option<Weak<Node>>,
}

#[async_trait::async_trait]
impl CheckpointSink for StoreCheckpointSink {
    async fn persist(
        &self,
        instance_id: &InstanceId,
        epoch: Epoch,
        delta: &systemw_domain::KvDelta,
        alarm: Option<systemw_domain::AlarmUpdate>,
    ) -> Result<(), String> {
        let result = self.persist_inner(instance_id, epoch, delta, alarm).await;
        if let Err(error) = &result {
            tracing::warn!(error = %error, "checkpoint persist failed");
        }
        result
    }
}

impl StoreCheckpointSink {
    /// Persists one checkpoint.
    ///
    /// Ordering contract for `strict`: the delta is replicated to a majority
    /// **before** it becomes the local committed cut. Replicating afterwards
    /// (as the previous implementation did) could leave this node holding a
    /// locally committed `kv_seq` that no peer ever acknowledged — the exact
    /// loss `strict` promises not to have.
    ///
    /// The `(owner, epoch, lease)` check and the local apply are not atomic
    /// with respect to each other, but they do not need to be: this runs
    /// inside the per-instance invocation lock
    /// (`Node::execute_invocation_with_drain`), so no handoff can commit and
    /// no other trigger can checkpoint for the same instance meanwhile.
    /// Lease renewal changes only `lease_until`, never the epoch, so the
    /// post-replication apply still sees the epoch it validated.
    async fn persist_inner(
        &self,
        instance_id: &InstanceId,
        epoch: Epoch,
        delta: &systemw_domain::KvDelta,
        alarm: Option<systemw_domain::AlarmUpdate>,
    ) -> Result<(), String> {
        let (strict, next) = {
            let store = self
                .store
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(control) = store.load_control(instance_id).map_err(|e| e.to_string())? else {
                return Err("no committed control record for instance".to_owned());
            };
            if control.owner != self.node_id {
                return Err(format!(
                    "node `{}` is not the committed owner (owner: `{}`)",
                    self.node_id, control.owner
                ));
            }
            if control.epoch != epoch {
                return Err(format!(
                    "control epoch changed from {:?} to {:?}",
                    epoch, control.epoch
                ));
            }
            let now = UnixMicros::new(now_micros() as u64);
            if now >= control.lease_until {
                return Err("ownership lease has expired".to_owned());
            }
            let current = store
                .load_kv_meta(instance_id)
                .map_err(|e| e.to_string())?
                .map(|meta| meta.kv_seq)
                .unwrap_or(0);
            let next = current
                .checked_add(1)
                .ok_or_else(|| "kv_seq overflow".to_owned())?;
            let strict = store
                .load_instance(instance_id)
                .map_err(|e| e.to_string())?
                .is_some_and(|record| {
                    record.consistency == systemw_domain::ConsistencyPolicy::Strict
                });
            (strict, next)
        };

        let Some(cluster) = &self.cluster else {
            return self.apply_local_checkpoint(instance_id, epoch, next, delta, alarm);
        };

        if strict {
            // Replicate first; only a majority acknowledgement makes this
            // delta durable enough to become the local cut.
            if let Err(error) = cluster
                .replicate_checkpoint(instance_id, epoch, next, delta, alarm)
                .await
            {
                if let Some(node) = self.node.as_ref().and_then(Weak::upgrade) {
                    node.fence_strict_failure(instance_id).await;
                }
                return Err(format!("strict replication failed: {error}"));
            }
            // Replication may have taken long enough for ownership to move or
            // the lease to expire. Re-read the authoritative control state
            // before advancing the local cut; a stale local apply would claim
            // durability under an epoch this node no longer owns.
            let state = self
                .control
                .read_control_state(instance_id)
                .await
                .map_err(|error| {
                    format!(
                        "strict checkpoint could not revalidate control state after replication: {error}"
                    )
                })?;
            let Some(state) = state else {
                return Err(
                    "strict checkpoint found no committed control state after replication"
                        .to_owned(),
                );
            };
            let committed = state.committed();
            let now = UnixMicros::new(now_micros().max(0) as u64);
            if committed.owner != self.node_id {
                return Err(format!(
                    "strict checkpoint rejected: node `{}` is no longer the committed owner (owner: `{}`)",
                    self.node_id, committed.owner
                ));
            }
            if committed.epoch != epoch {
                return Err(format!(
                    "strict checkpoint rejected: control epoch changed from {:?} to {:?}",
                    epoch, committed.epoch
                ));
            }
            if now >= committed.lease_until {
                return Err(
                    "strict checkpoint rejected: ownership lease expired after replication"
                        .to_owned(),
                );
            }
            return self.apply_local_checkpoint(instance_id, epoch, next, delta, alarm);
        }

        // Non-strict policies commit locally and replicate asynchronously;
        // missed deltas are repaired by periodic full snapshots in maintenance.
        self.apply_local_checkpoint(instance_id, epoch, next, delta, alarm)?;
        let cluster = Arc::clone(cluster);
        let instance = instance_id.clone();
        let delta = delta.clone();
        // Hold the node weakly so a failed replication can be recorded in the
        // instance log, not just dropped. The store rejects a stale `kv_seq`
        // with `SequenceRegression`, so an out-of-order async delta is refused
        // rather than applied — but it is then *lost* until the periodic full
        // snapshot repairs it, and that must be visible to an operator.
        let node = self.node.clone();
        tokio::spawn(async move {
            if let Err(error) = cluster
                .replicate_checkpoint(&instance, epoch, next, &delta, alarm)
                .await
            {
                tracing::warn!(
                    instance = %instance,
                    epoch = epoch.get(),
                    kv_seq = next,
                    error = %error,
                    "asynchronous checkpoint replication failed; the delta is lost until a full snapshot"
                );
                if let Some(node) = node.as_ref().and_then(Weak::upgrade) {
                    let entry = StoredLog {
                        timestamp_micros: now_micros(),
                        level: "warn".to_owned(),
                        message: format!(
                            "asynchronous checkpoint replication failed at kv_seq {next}: {error}"
                        ),
                    };
                    let _ = node.with_store(|store| {
                        store.append_logs(&instance, std::slice::from_ref(&entry))
                    });
                }
            }
        });
        Ok(())
    }

    /// Applies an already-validated checkpoint to the local store.
    fn apply_local_checkpoint(
        &self,
        instance_id: &InstanceId,
        epoch: Epoch,
        next: u64,
        delta: &systemw_domain::KvDelta,
        alarm: Option<systemw_domain::AlarmUpdate>,
    ) -> Result<(), String> {
        self.store
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .apply_checkpoint(instance_id, epoch, next, delta, alarm)
            .map_err(|e| e.to_string())
    }
}

impl Node {
    fn cas_dir(&self) -> PathBuf {
        self.data_dir.join("cas")
    }

    fn cas_path(&self, blob: &str) -> Result<PathBuf, NodeError> {
        let parsed = BlobId::parse(blob)
            .map_err(|e| NodeError::Artifact(format!("invalid blob id: {e}")))?;
        Ok(self.cas_dir().join(parsed.as_str()))
    }

    /// Writes an artifact into the node-local content-addressed store after
    /// verifying its SHA-256 digest.
    pub fn put_blob(&self, digest: &ContentDigest, bytes: &[u8]) -> Result<(), NodeError> {
        let actual = sha256_digest(bytes);
        if &actual != digest {
            return Err(NodeError::Artifact(format!(
                "artifact digest mismatch: declared {digest}, computed {actual}"
            )));
        }
        let dir = self.cas_dir();
        std::fs::create_dir_all(&dir)
            .map_err(|e| NodeError::Artifact(format!("failed to create CAS directory: {e}")))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700));
        }
        let path = dir.join(digest.as_str());
        if path.exists() {
            let existing = std::fs::read(&path)
                .map_err(|e| NodeError::Artifact(format!("failed to read existing blob: {e}")))?;
            if sha256_digest(&existing) == *digest {
                return Ok(());
            }
            return Err(NodeError::Artifact(format!(
                "CAS blob `{digest}` exists with different content"
            )));
        }
        let tmp = dir.join(format!(
            ".tmp-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        {
            use std::io::Write;
            let mut options = std::fs::OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            let mut file = options
                .open(&tmp)
                .map_err(|e| NodeError::Artifact(format!("failed to create temp blob: {e}")))?;
            file.write_all(bytes)
                .map_err(|e| NodeError::Artifact(format!("failed to write blob: {e}")))?;
            file.sync_all()
                .map_err(|e| NodeError::Artifact(format!("failed to sync blob: {e}")))?;
        }
        std::fs::rename(&tmp, &path)
            .map_err(|e| NodeError::Artifact(format!("failed to commit blob: {e}")))?;
        Ok(())
    }

    /// Loads a blob from the node-local CAS by its blob identifier.
    pub fn load_blob(&self, blob: &str) -> Result<Vec<u8>, NodeError> {
        let path = self.cas_path(blob)?;
        std::fs::read(&path)
            .map_err(|e| NodeError::Artifact(format!("blob `{blob}` is not staged: {e}")))
    }

    fn compiled_for(
        &self,
        digest: &ContentDigest,
        blob: &str,
    ) -> Result<Arc<CompiledComponent>, NodeError> {
        if let Some(found) = self
            .compiled
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(digest.as_str())
            .cloned()
        {
            return Ok(found);
        }
        let bytes = self.load_blob(blob)?;
        if sha256_digest(&bytes) != *digest {
            return Err(NodeError::Artifact(format!(
                "staged artifact `{blob}` does not match digest {digest}"
            )));
        }
        let compiled = Arc::new(
            self.runtime
                .compile_component(&bytes)
                .map_err(|e| NodeError::Artifact(e.to_string()))?,
        );
        self.compiled
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(digest.as_str().to_owned(), Arc::clone(&compiled));
        Ok(compiled)
    }

    fn interfaces_for(
        &self,
        digest: &ContentDigest,
        compiled: &CompiledComponent,
    ) -> ComponentInterfaces {
        let mut cache = self
            .inspected
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(found) = cache.get(digest.as_str()) {
            return found.clone();
        }
        let interfaces = self.runtime.inspect_compiled(compiled);
        cache.insert(digest.as_str().to_owned(), interfaces.clone());
        interfaces
    }

    fn load_app_revision(
        &self,
        instance: &InstanceManifest,
    ) -> Result<AppRevisionRecord, NodeError> {
        let app_id = &instance.instance.app;
        let pinned = instance.instance.app_revision.as_deref();
        self.with_store(|store| match pinned {
            Some(revision) => store.load_app_revision(app_id, revision),
            None => store.load_latest_app_revision(app_id),
        })
        .map_err(NodeError::Store)?
        .ok_or_else(|| {
            NodeError::NotFound(format!(
                "App `{app_id}`{} has not been published",
                pinned.map(|r| format!(" revision {r}")).unwrap_or_default()
            ))
        })
    }

    fn extension_contexts_for(
        &self,
        instance: &InstanceManifest,
    ) -> Result<Vec<(Arc<dyn Extension>, ExtensionContext)>, NodeError> {
        let mut contexts = Vec::new();
        for (name, table) in &instance.ext {
            let id = ExtId::parse(name).map_err(|err| {
                NodeError::Manifest(format!("invalid `[ext.{name}]` identifier: {err}"))
            })?;
            // A stable code, not a `Manifest` error: "this node does not have
            // the extension enabled" is an availability fact an operator acts
            // on (place the instance elsewhere, or enable the extension), not a
            // malformed manifest. Reporting it as a manifest error also made
            // the placement path look like a validation failure.
            let extension = self.extension(&id).ok_or_else(|| NodeError::ExtensionUnavailable {
                extension: id.to_string(),
                code: "extension_not_enabled".to_owned(),
                reason: format!(
                    "extension `{id}` is configured by `[ext.{name}]` but is not enabled on this node"
                ),
            })?;
            let raw = toml::to_string(table).map_err(|err| {
                NodeError::Manifest(format!(
                    "failed to serialize `[ext.{name}]` for validation: {err}"
                ))
            })?;
            let ctx = ExtensionContext::new(
                instance.instance.id.clone(),
                id,
                Some(ExtensionConfig::new(raw)),
                instance.instance.consistency,
            );
            extension
                .validate_config(&ctx)
                .map_err(|err| NodeError::Manifest(format!("ext.{name}: {err}")))?;
            contexts.push((extension, ctx));
        }
        Ok(contexts)
    }

    fn parse_wit_names(&self, names: &[String]) -> Result<BTreeSet<WitInterfaceRef>, NodeError> {
        names
            .iter()
            .map(|name| {
                WitInterfaceRef::parse(name).map_err(|err| {
                    NodeError::Manifest(format!(
                        "extension declares an invalid WIT interface `{name}`: {err}"
                    ))
                })
            })
            .collect()
    }

    fn extension_wit_sets(
        &self,
    ) -> Result<(BTreeSet<WitInterfaceRef>, BTreeSet<WitInterfaceRef>), NodeError> {
        let mut imports = BTreeSet::new();
        let mut exports = BTreeSet::new();
        for extension in self.extensions() {
            imports.extend(self.parse_wit_names(&extension.wit_imports())?);
            exports.extend(self.parse_wit_names(&extension.wit_exports())?);
        }
        Ok((imports, exports))
    }

    /// Resolves an `instance.toml` against the stored App revision, staged
    /// component metadata, and WIT allowlist.
    pub fn resolve_instance(&self, instance_toml: &str) -> Result<ResolvedInstance, NodeError> {
        let instance = parse_instance_manifest(instance_toml)
            .map_err(|e| NodeError::Manifest(e.to_string()))?;
        let revision = self.load_app_revision(&instance)?;
        let app = parse_app_manifest(&revision.manifest_toml)
            .map_err(|e| NodeError::Manifest(format!("stored App manifest: {e}")))?;
        validate_instance_against_app(&instance, &app)
            .map_err(|e| NodeError::Manifest(e.to_string()))?;

        let wasm_digest = ContentDigest::parse(revision.wasm_digest.clone())
            .map_err(|e| NodeError::Artifact(format!("stored wasm digest: {e}")))?;
        let compiled = self.compiled_for(&wasm_digest, &revision.wasm_path)?;
        let interfaces = self.interfaces_for(&wasm_digest, &compiled);
        let contract = contract_from_interfaces(&interfaces)?;
        let extension_contexts = self.extension_contexts_for(&instance)?;
        let component_imports: Vec<String> =
            contract.imports.iter().map(ToString::to_string).collect();
        let component_exports: Vec<String> =
            contract.exports.iter().map(ToString::to_string).collect();
        let mut allowed_extension_imports = BTreeSet::new();
        let mut allowed_extension_exports = BTreeSet::new();
        for (extension, ctx) in &extension_contexts {
            extension
                .validate_instance_contract(ctx, &component_imports, &component_exports)
                .map_err(|err| NodeError::Manifest(format!("ext.{}: {err}", ctx.extension_id)))?;
            allowed_extension_imports.extend(self.parse_wit_names(&extension.wit_imports())?);
            allowed_extension_exports.extend(self.parse_wit_names(&extension.wit_exports())?);
        }
        let policy = WitPolicy {
            http_outgoing_enabled: !app.capabilities.http_outgoing.is_empty(),
            allowed_extension_imports,
            allowed_extension_exports,
            ..WitPolicy::default()
        };
        validate_component_wit(&contract, &policy)
            .map_err(|e| NodeError::Manifest(e.to_string()))?;
        validate_trigger_exports(&instance, &contract)?;

        let capabilities = EffectiveCapabilities::from_manifests(&instance, &app, Some(&contract))
            .map_err(|e| NodeError::Manifest(e.to_string()))?;
        let fingerprint = capabilities.fingerprint();
        Ok(ResolvedInstance {
            instance,
            app,
            revision,
            contract,
            capabilities,
            fingerprint,
            compiled,
            extension_contexts,
        })
    }

    fn plan_from_resolved(&self, resolved: &ResolvedInstance) -> Result<InstancePlan, NodeError> {
        let instance_id = &resolved.instance.instance.id;
        let (exists, baseline) = self.with_store(|store| {
            let exists = store.load_instance(instance_id)?.is_some();
            let baseline = store.load_instance_capabilities(instance_id)?;
            Ok::<_, systemw_store::StoreError>((exists, baseline))
        })?;
        let previous = if exists {
            match baseline {
                Some(record) => {
                    serde_json::from_str::<EffectiveCapabilities>(&record.capabilities_json)
                        .map_err(|e| {
                            NodeError::Serialization(format!("stored capability baseline: {e}"))
                        })?
                }
                None => EffectiveCapabilities::default(),
            }
        } else {
            EffectiveCapabilities::default()
        };
        let capability_diff = resolved.capabilities.diff_against(&previous);
        Ok(InstancePlan {
            instance_id: resolved.instance.instance.id.clone(),
            app_id: resolved.instance.instance.app.clone(),
            app_revision_id: Some(
                ContentDigest::parse(resolved.revision.revision_id.clone()).map_err(|e| {
                    NodeError::Store(systemw_store::StoreError::InvalidData(e.to_string()))
                })?,
            ),
            consistency: resolved.instance.instance.consistency,
            requires_approval: capability_diff.requires_approval(),
            capability_diff,
            capability_fingerprint: resolved.fingerprint.clone(),
        })
    }

    /// Dry-runs an Instance manifest and computes the capability diff.
    pub fn plan_instance(&self, instance_toml: &str) -> Result<InstancePlan, NodeError> {
        let resolved = self.resolve_instance(instance_toml)?;
        self.plan_from_resolved(&resolved)
    }

    /// Stages and publishes an App revision. Artifacts must already be in the
    /// node-local CAS (see [`Node::put_blob`]).
    pub fn publish_app(
        &self,
        manifest_toml: &str,
        revision_id: ContentDigest,
        wasm: ArtifactRef,
        assets: Option<ArtifactRef>,
    ) -> Result<(), NodeError> {
        let app =
            parse_app_manifest(manifest_toml).map_err(|e| NodeError::Manifest(e.to_string()))?;
        if app.app.assets.is_some() != assets.is_some() {
            return Err(NodeError::Artifact(
                "assets artifact must be present exactly when the App manifest declares `app.assets`"
                    .to_owned(),
            ));
        }
        if wasm.blob.as_str() != wasm.digest.as_str() {
            return Err(NodeError::Artifact(
                "wasm blob id must equal its content digest".to_owned(),
            ));
        }
        let expected_revision = compute_revision_id(
            manifest_toml,
            &wasm.digest,
            assets.as_ref().map(|artifact| &artifact.digest),
        );
        if revision_id != expected_revision {
            return Err(NodeError::Artifact(format!(
                "revision id {revision_id} does not match the content-addressed revision {expected_revision}"
            )));
        }
        let wasm_bytes = self.load_blob(wasm.blob.as_str())?;
        if wasm_bytes.len() as u64 != wasm.size_bytes {
            return Err(NodeError::Artifact(format!(
                "wasm size mismatch: declared {}, staged {}",
                wasm.size_bytes,
                wasm_bytes.len()
            )));
        }
        if sha256_digest(&wasm_bytes) != wasm.digest {
            return Err(NodeError::Artifact(
                "staged wasm bytes do not match the declared digest".to_owned(),
            ));
        }
        let compiled = self
            .runtime
            .compile_component(&wasm_bytes)
            .map_err(|e| NodeError::Manifest(format!("failed to compile component: {e}")))?;
        let interfaces = self.runtime.inspect_compiled(&compiled);
        let contract = contract_from_interfaces(&interfaces)?;
        let (allowed_extension_imports, allowed_extension_exports) = self.extension_wit_sets()?;
        let policy = WitPolicy {
            http_outgoing_enabled: !app.capabilities.http_outgoing.is_empty(),
            allowed_extension_imports,
            allowed_extension_exports,
            ..WitPolicy::default()
        };
        validate_component_wit(&contract, &policy)
            .map_err(|e| NodeError::Manifest(e.to_string()))?;

        if let Some(assets) = &assets {
            if assets.blob.as_str() != assets.digest.as_str() {
                return Err(NodeError::Artifact(
                    "assets blob id must equal its content digest".to_owned(),
                ));
            }
            let bytes = self.load_blob(assets.blob.as_str())?;
            if bytes.len() as u64 != assets.size_bytes || sha256_digest(&bytes) != assets.digest {
                return Err(NodeError::Artifact(
                    "staged assets do not match the declared digest/size".to_owned(),
                ));
            }
        }

        let record = AppRevisionRecord {
            app_id: app.app.id.clone(),
            revision_id: revision_id.to_string(),
            manifest_toml: manifest_toml.to_owned(),
            wasm_path: wasm.blob.to_string(),
            wasm_digest: wasm.digest.to_string(),
            assets_digest: assets.map(|a| a.digest.to_string()),
            created_at_micros: now_micros(),
        };
        self.with_store(|store| store.upsert_app_revision(&record))?;
        Ok(())
    }

    /// Validates approval and applies an Instance manifest plus its ownership
    /// epoch-1 control record.
    pub async fn apply_instance(
        &self,
        instance_toml: &str,
        approval: Option<CapabilityApproval>,
    ) -> Result<InstancePlan, NodeError> {
        let parsed = parse_instance_manifest(instance_toml)
            .map_err(|e| NodeError::Manifest(e.to_string()))?;
        if let Some(cluster) = self.cluster()
            && let Ok(Some(state)) = cluster.read_control_state(&parsed.instance.id).await
            && state.handoff().is_some()
        {
            return Err(NodeError::Conflict(format!(
                "instance `{}` has a handoff in progress",
                parsed.instance.id
            )));
        }
        let resolved = self.resolve_instance(instance_toml)?;
        let plan = self.plan_from_resolved(&resolved)?;
        if let Some(approval) = &approval {
            if approval.fingerprint != plan.capability_fingerprint {
                return Err(NodeError::FingerprintMismatch);
            }
            if approval.approved_by.trim().is_empty() {
                return Err(NodeError::InvalidApproval(
                    "approved_by must not be empty".to_owned(),
                ));
            }
        }
        if plan.requires_approval && approval.is_none() {
            return Err(NodeError::ApprovalRequired);
        }
        let instance_id = resolved.instance.instance.id.clone();
        let exists = self
            .with_store(|store| store.load_instance(&instance_id))?
            .is_some();
        let previous_capabilities = match self
            .with_store(|store| store.load_instance_capabilities(&instance_id))?
        {
            Some(record) => serde_json::from_str::<EffectiveCapabilities>(
                &record.capabilities_json,
            )
            .map_err(|e| NodeError::Serialization(format!("stored capability baseline: {e}")))?,
            None => EffectiveCapabilities::default(),
        };
        let extension_changed = resolved
            .capabilities
            .extensions
            .iter()
            .any(|(id, config)| previous_capabilities.extensions.get(id) != Some(config));
        if !exists || self.is_stopped(&instance_id) || extension_changed {
            for (extension, ctx) in &resolved.extension_contexts {
                extension.check_provisioned(ctx).await.map_err(|err| {
                    // The provisioning error is a plain message; the stable
                    // code comes from the extension's health reason when it
                    // has one, otherwise a generic provisioning code.
                    let code = extension
                        .health()
                        .reason()
                        .map(|reason| reason.code.clone())
                        .unwrap_or_else(|| "extension_provisioning_failed".to_owned());
                    NodeError::ExtensionUnavailable {
                        extension: ctx.extension_id.to_string(),
                        code,
                        reason: err.to_string(),
                    }
                })?;
                if let Some(reason) = extension.health().reason() {
                    return Err(NodeError::ExtensionUnavailable {
                        extension: ctx.extension_id.to_string(),
                        code: reason.code.clone(),
                        reason: format!("{}: {}", reason.code, reason.message),
                    });
                }
            }
        }
        let capabilities_json = serde_json::to_string(&resolved.capabilities)
            .map_err(|e| NodeError::Serialization(e.to_string()))?;
        // Serialize apply with any in-flight invocation (resident or not)
        // before mutating state. New triggers are rejected from here on; if
        // the apply fails, the previous gate and local execution are restored.
        let was_draining = {
            let mut gate = self
                .cluster_gate
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let was = gate.draining.contains(&instance_id);
            gate.draining.insert(instance_id.clone());
            was
        };
        let was_stopped = self.is_stopped(&instance_id);
        let had_extension_triggers = self
            .extension_triggers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&instance_id)
            .is_some_and(|handles| !handles.is_empty());
        self.stop_extension_triggers(&instance_id);
        // Re-applying replaces any resident (`simple`) execution of the old
        // manifest before the daemon reconciles the new revision. The resident
        // task must be drained before taking the invocation lock it holds.
        let resident = self
            .residents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&instance_id);
        let had_resident = resident.is_some();
        if let Some((drain, mut task)) = resident {
            drain.store(true, std::sync::atomic::Ordering::SeqCst);
            let wait = self.runtime.config().drain_timeout + std::time::Duration::from_secs(2);
            if tokio::time::timeout(wait, &mut task).await.is_err() {
                task.abort();
            }
        }
        let lock = {
            let mut locks = self
                .instance_locks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            Arc::clone(
                locks
                    .entry(instance_id.clone())
                    .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
            )
        };
        let lock_wait = self
            .runtime
            .config()
            .invocation_timeout
            .max(Duration::from_millis(1));
        let _invocation_guard = match tokio::time::timeout(lock_wait, lock.lock()).await {
            Ok(guard) => guard,
            Err(_) => {
                self.restore_after_failed_apply(
                    &instance_id,
                    was_draining,
                    was_stopped,
                    had_resident,
                    had_extension_triggers,
                );
                return Err(NodeError::ServiceUnavailable(format!(
                    "timed out waiting for an in-flight invocation of instance `{instance_id}` to finish before apply"
                )));
            }
        };
        let now = now_micros();
        let committed_control = match self
            .control
            .ensure_initial_owner(&instance_id, &self.node_id, UnixMicros::new(now as u64))
            .await
        {
            Ok(control) => control,
            Err(error) => {
                self.restore_after_failed_apply(
                    &instance_id,
                    was_draining,
                    was_stopped,
                    had_resident,
                    had_extension_triggers,
                );
                return Err(error.into());
            }
        };
        let record = InstanceRecord {
            instance_id: instance_id.clone(),
            app_id: resolved.instance.instance.app.clone(),
            app_revision_id: resolved.instance.instance.app_revision.clone(),
            manifest_toml: instance_toml.to_owned(),
            consistency: resolved.instance.instance.consistency,
            applied_at_micros: now,
        };
        let baseline = InstanceCapabilitiesRecord {
            instance_id: instance_id.clone(),
            fingerprint: resolved.fingerprint.to_string(),
            capabilities_json,
            updated_at_micros: now,
        };
        let (approval_record, implicit_approval) = match &approval {
            Some(approval) => (
                CapabilityApprovalRecord {
                    instance_id: instance_id.clone(),
                    app_id: resolved.instance.instance.app.clone(),
                    app_revision_id: resolved.instance.instance.app_revision.clone(),
                    capability_fingerprint: approval.fingerprint.to_string(),
                    approved_by: approval.approved_by.clone(),
                    approved_at_micros: approval.approved_at_micros,
                },
                false,
            ),
            // No explicit approval is required only when the effective
            // capability set did not grow (a fresh instance with no
            // capabilities, or a deletion/shrink: systemw.md §3.5). Record
            // that decision explicitly so the baseline always has an approval
            // row to check at execution time. An already-approved fingerprint
            // keeps its original approver.
            None => (
                CapabilityApprovalRecord {
                    instance_id: instance_id.clone(),
                    app_id: resolved.instance.instance.app.clone(),
                    app_revision_id: resolved.instance.instance.app_revision.clone(),
                    capability_fingerprint: plan.capability_fingerprint.to_string(),
                    approved_by: IMPLICIT_APPROVAL_APPROVER.to_owned(),
                    approved_at_micros: now,
                },
                true,
            ),
        };
        // One transaction: the instance row, committed control state, the
        // approval row backing the baseline, the baseline and the stopped flag
        // must land together. Writing them separately leaves a crash window
        // where the baseline has no approval row to check, or still belongs to
        // the previous revision.
        let stopped_key = stopped_setting_key(&instance_id);
        let stored = self.with_store(|store| {
            store.apply_instance_atomic(
                &record,
                &committed_control,
                &approval_record,
                implicit_approval,
                &baseline,
                &stopped_key,
            )
        });
        if let Err(err) = stored {
            self.restore_after_failed_apply(
                &instance_id,
                was_draining,
                was_stopped,
                had_resident,
                had_extension_triggers,
            );
            return Err(map_store_error(err));
        }
        self.stopped
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&instance_id);
        {
            let mut gate = self
                .cluster_gate
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            gate.draining.remove(&instance_id);
            gate.frozen.remove(&instance_id);
            gate.unhealthy.remove(&instance_id);
            gate.strict_blocked.remove(&instance_id);
            gate.strict_resync_at.remove(&instance_id);
        }
        self.alarm_backoff
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&instance_id);
        self.drop_checkpoint_health(&instance_id);
        self.stop_extension_triggers(&instance_id);
        Ok(plan)
    }

    /// Undoes the temporary trigger block and restores local execution after
    /// an `apply_instance` attempt failed before mutating the store.
    fn restore_after_failed_apply(
        &self,
        instance_id: &InstanceId,
        was_draining: bool,
        was_stopped: bool,
        had_resident: bool,
        had_extension_triggers: bool,
    ) {
        if !was_draining {
            self.cluster_gate
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .draining
                .remove(instance_id);
        }
        if was_stopped || !(had_resident || had_extension_triggers) {
            return;
        }
        let Some(node) = self.self_ref.get().and_then(Weak::upgrade) else {
            return;
        };
        let instance_id = instance_id.clone();
        tokio::spawn(async move {
            node.warn_on_err(
                &instance_id,
                "resident reconcile after failed apply",
                node.reconcile_instance(&instance_id),
            )
            .await;
            node.warn_on_err(
                &instance_id,
                "extension trigger reconcile after failed apply",
                node.reconcile_extension_triggers(&instance_id),
            )
            .await;
        });
    }

    /// Lists instances with basic summary information.
    pub fn list_instances(&self) -> Result<Vec<InstanceSummary>, NodeError> {
        let records = self.with_store(|store| store.list_instances())?;
        Ok(records
            .into_iter()
            .map(|record| InstanceSummary {
                instance_id: record.instance_id,
                app_id: record.app_id,
                consistency: record.consistency,
            })
            .collect())
    }

    /// Returns recent logs for an instance.
    pub fn instance_logs(
        &self,
        instance_id: &InstanceId,
        tail: Option<u32>,
    ) -> Result<Vec<StoredLog>, NodeError> {
        let tail = tail.unwrap_or(100).min(10_000) as usize;
        Ok(self.with_store(|store| store.load_logs(instance_id, tail))?)
    }

    /// Lists committed KV keys (optionally paginated).
    pub fn kv_list_keys(
        &self,
        instance_id: &InstanceId,
        cursor: Option<u64>,
        limit: Option<u32>,
    ) -> Result<(Vec<String>, Option<u64>), NodeError> {
        let map = self.with_store(|store| store.load_kv(instance_id))?;
        let all: Vec<String> = map.into_keys().collect();
        let start = cursor.unwrap_or(0).min(all.len() as u64) as usize;
        let take = limit.unwrap_or(u32::MAX).min((all.len() - start) as u32) as usize;
        let end = start + take;
        let cursor = if take > 0 && end < all.len() {
            Some(end as u64)
        } else {
            None
        };
        Ok((all[start..end].to_vec(), cursor))
    }

    /// Reads a committed KV value.
    pub fn kv_get(
        &self,
        instance_id: &InstanceId,
        key: &str,
    ) -> Result<Option<Vec<u8>>, NodeError> {
        let map = self.with_store(|store| store.load_kv(instance_id))?;
        Ok(map.get(key).cloned())
    }

    /// Sets or rotates a node-local Secret.
    pub fn secret_set(&self, name: &str, value: &[u8]) -> Result<(), NodeError> {
        self.with_store(|store| store.secret_set(name, value))?;
        Ok(())
    }

    /// Reads a node-local Secret for extension-internal use. Never exposed
    /// through the management API.
    pub fn secret_get(&self, name: &str) -> Result<Option<Vec<u8>>, NodeError> {
        Ok(self.with_store(|store| store.secret_get(name))?)
    }

    /// Lists node-local Secret names.
    pub fn secret_list(&self) -> Result<Vec<String>, NodeError> {
        Ok(self.with_store(|store| store.secret_list())?)
    }

    /// Removes a node-local Secret.
    pub fn secret_remove(&self, name: &str) -> Result<bool, NodeError> {
        Ok(self.with_store(|store| store.secret_remove(name))?)
    }

    pub(crate) fn runtime_http_policy(
        &self,
        resolved: &ResolvedInstance,
    ) -> Result<OutgoingHttpPolicy, NodeError> {
        let patterns: Vec<String> = resolved
            .capabilities
            .http_outgoing
            .iter()
            .map(ToString::to_string)
            .collect();
        let mut rules = Vec::new();
        for header in &resolved.capabilities.secret_headers {
            let Some(secret_ref) = resolved.instance.secrets.get(&header.secret) else {
                return Err(NodeError::Conflict(format!(
                    "secret slot `{}` referenced by injection rule `{}` is not mapped",
                    header.secret, header.header
                )));
            };
            let value = self.with_store(|store| store.secret_get(secret_ref))?;
            let Some(value) = value else {
                return Err(NodeError::Conflict(format!(
                    "secret slot `{}` (node-local reference `{}`) is not registered on this node",
                    header.secret, secret_ref
                )));
            };
            let Ok(secret_value) = String::from_utf8(value) else {
                return Err(NodeError::Conflict(format!(
                    "secret slot `{}` is not valid UTF-8 for header injection",
                    header.secret
                )));
            };
            rules.push(SecretHeaderRule {
                secret_value,
                header: header.header.clone(),
                template: header.template.clone(),
                hosts: header.hosts.clone(),
            });
        }
        let invocation_timeout = self
            .runtime
            .config()
            .invocation_timeout
            .max(std::time::Duration::from_millis(1));
        // The connect ceiling is a named constant in `crate::config` rather
        // than a `NodeConfig`/`RuntimeConfig` field; see
        // `DEFAULT_HTTP_CONNECT_TIMEOUT` for why. The default is unchanged.
        OutgoingHttpPolicy::new(patterns, rules)
            .map_err(NodeError::Manifest)
            .map(|policy| {
                policy.with_timeouts(HttpTimeouts {
                    connect: invocation_timeout.min(crate::config::DEFAULT_HTTP_CONNECT_TIMEOUT),
                    total: invocation_timeout,
                })
            })
    }

    /// Continuously renews the ownership lease while an invocation runs and
    /// updates both the durable control row and the shared HTTP lease fence.
    fn spawn_lease_keeper(
        &self,
        instance_id: &InstanceId,
        epoch: Epoch,
        fence: Arc<LeaseFence>,
        interval: std::time::Duration,
    ) -> tokio::task::JoinHandle<()> {
        let control = Arc::clone(&self.control);
        let store = Arc::clone(&self.store);
        let node_id = self.node_id.clone();
        let instance_id = instance_id.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(interval).await;
                let now = UnixMicros::new(now_micros().max(0) as u64);
                let Ok(renewed) = control
                    .renew_lease(&instance_id, &node_id, epoch, now)
                    .await
                else {
                    break;
                };
                fence.update(renewed.lease_until);
                let committed = store
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .commit_control(&instance_id, &renewed)
                    .is_ok();
                if !committed {
                    break;
                }
            }
        })
    }

    fn append_logs(
        &self,
        instance_id: &InstanceId,
        entries: &[StoredLog],
    ) -> Result<(), NodeError> {
        self.with_store(|store| store.append_logs(instance_id, entries))?;
        Ok(())
    }

    fn outcome_logs(outcome: &RunOutcome) -> Vec<StoredLog> {
        let mut logs: Vec<StoredLog> = outcome
            .logs
            .iter()
            .map(|record: &LogRecord| StoredLog {
                timestamp_micros: record.timestamp_micros,
                level: record.level.clone(),
                message: record.message.clone(),
            })
            .collect();
        let now = now_micros();
        for event in &outcome.http_events {
            let message = match (event.allowed, event.status, &event.reason) {
                (true, Some(status), _) => format!("outgoing HTTP {} -> {status}", event.url),
                (true, None, Some(reason)) => {
                    format!("outgoing HTTP {} failed: {reason}", event.url)
                }
                (false, _, Some(reason)) => format!("outgoing HTTP {} denied: {reason}", event.url),
                _ => format!("outgoing HTTP {} event", event.url),
            };
            logs.push(StoredLog {
                timestamp_micros: now,
                level: if event.allowed {
                    "info".to_owned()
                } else {
                    "warn".to_owned()
                },
                message,
            });
        }
        logs
    }

    async fn current_epoch(&self, instance_id: &InstanceId) -> Result<Epoch, NodeError> {
        let now = UnixMicros::new(now_micros().max(0) as u64);
        let optimistic = self
            .optimistic_owners
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(instance_id)
            .cloned();
        if let Some(mut control) = optimistic
            && control.owner == self.node_id
        {
            // A local optimistic override may only be renewed while the
            // control plane is unreachable. A bounded read that succeeds and
            // shows another owner, a lower epoch, or a handoff means this
            // node must yield instead of extending its own lease.
            if let Ok(Ok(Some(state))) = tokio::time::timeout(
                Duration::from_millis(500),
                self.control.read_control_state(instance_id),
            )
            .await
            {
                let committed = state.committed();
                if committed.owner != self.node_id
                    || committed.epoch < control.epoch
                    || state.handoff().is_some()
                {
                    self.yield_optimistic_owner(instance_id, Some(committed), false)
                        .await;
                    return Err(NodeError::Control(format!(
                        "node `{}` no longer holds optimistic ownership of `{instance_id}` (control-plane owner: `{}`)",
                        self.node_id, committed.owner
                    )));
                }
            }
            if control.lease_until <= UnixMicros::new(now.get().saturating_add(1_000_000)) {
                control.lease_until =
                    UnixMicros::new(now.get().saturating_add(self.lease_ttl_micros));
                self.with_store(|store| store.commit_control(instance_id, &control))?;
                self.optimistic_owners
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .insert(instance_id.clone(), control.clone());
            }
            return Ok(control.epoch);
        }
        let control = match self.control.read_control_state(instance_id).await? {
            Some(state) => {
                if state.handoff().is_some() {
                    return Err(NodeError::Control(format!(
                        "instance `{instance_id}` has a handoff in progress; triggers are rejected"
                    )));
                }
                state.committed().clone()
            }
            None => {
                self.control
                    .ensure_initial_owner(instance_id, &self.node_id, now)
                    .await?
            }
        };
        if control.owner != self.node_id {
            return Err(NodeError::Control(format!(
                "node `{}` is not the committed owner of `{instance_id}` (owner: `{}`)",
                self.node_id, control.owner
            )));
        }
        // Renew before execution when the lease is expired or about to
        // expire; the control plane remains authoritative for ownership.
        let refreshed = if control.lease_until <= now.saturating_add(1_000_000) {
            let renewed = self
                .control
                .renew_lease(instance_id, &self.node_id, control.epoch, now)
                .await?;
            self.with_store(|store| store.commit_control(instance_id, &renewed))?;
            renewed
        } else {
            self.with_store(|store| store.commit_control(instance_id, &control))?;
            control
        };
        Ok(refreshed.epoch)
    }

    pub(crate) fn ensure_capabilities_covered(
        &self,
        resolved: &ResolvedInstance,
    ) -> Result<(), NodeError> {
        let instance_id = &resolved.instance.instance.id;
        let (baseline, approvals) = self.with_store(|store| {
            let baseline = store.load_instance_capabilities(instance_id)?;
            let approvals = store.load_capability_approvals(instance_id)?;
            Ok::<_, systemw_store::StoreError>((baseline, approvals))
        })?;
        let Some(record) = baseline else {
            // No applied baseline means this capability set was never
            // approved through `apply_instance`.
            return Err(NodeError::ApprovalRequired);
        };
        let previous = serde_json::from_str::<EffectiveCapabilities>(&record.capabilities_json)
            .map_err(|e| NodeError::Serialization(format!("stored capability baseline: {e}")))?;
        let diff = resolved.capabilities.diff_against(&previous);
        if diff.requires_approval() {
            return Err(NodeError::ApprovalRequired);
        }
        // The baseline must itself be backed by an approval row: a baseline
        // written without one (for example after the approval record was lost)
        // must not keep executing.
        if !approvals
            .iter()
            .any(|approval| approval.capability_fingerprint == record.fingerprint)
        {
            return Err(NodeError::ApprovalRequired);
        }
        Ok(())
    }

    async fn execute_invocation(
        &self,
        resolved: &ResolvedInstance,
        invocation: TriggerInvocation,
    ) -> Result<NodeRunSummary, NodeError> {
        self.execute_invocation_with_drain(resolved, invocation, None, Arc::new(BTreeSet::new()))
            .await
    }

    pub(crate) async fn execute_invocation_with_drain(
        &self,
        resolved: &ResolvedInstance,
        invocation: TriggerInvocation,
        drain: Option<Arc<std::sync::atomic::AtomicBool>>,
        internal_chain: Arc<BTreeSet<InstanceId>>,
    ) -> Result<NodeRunSummary, NodeError> {
        self.ensure_capabilities_covered(resolved)?;
        let instance_id = resolved.instance.instance.id.clone();
        if let Some(reason) = self.trigger_block_reason(&instance_id) {
            return Err(NodeError::Conflict(format!(
                "instance `{instance_id}` is not accepting triggers: {reason}"
            )));
        }
        let runtime_config = self.runtime.config().clone();
        let lock_wait = runtime_config
            .invocation_timeout
            .max(Duration::from_millis(1));
        let lock = {
            let mut locks = self
                .instance_locks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            Arc::clone(
                locks
                    .entry(instance_id.clone())
                    .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
            )
        };
        let _guard = tokio::time::timeout(lock_wait, lock.lock())
            .await
            .map_err(|_| {
                NodeError::TriggerFailed(format!(
                    "timed out waiting for instance `{instance_id}` invocation lock"
                ))
            })?;
        if self.is_stopped(&instance_id) {
            return Err(NodeError::Conflict(format!(
                "instance `{instance_id}` is stopped"
            )));
        }
        if let Some(reason) = self.trigger_block_reason(&instance_id) {
            return Err(NodeError::Conflict(format!(
                "instance `{instance_id}` is not accepting triggers: {reason}"
            )));
        }
        let epoch = self.current_epoch(&instance_id).await?;
        let lease_until = self
            .with_store(|store| store.load_control(&instance_id))?
            .map(|control| control.lease_until)
            .ok_or_else(|| {
                NodeError::Control("no committed control lease for instance".to_owned())
            })?;
        let lease_fence = Arc::new(LeaseFence::new(lease_until));
        let (kv_committed, committed_alarm) = self.with_store(|store| {
            let kv = store.load_kv(&instance_id)?;
            let alarm = store.load_alarm(&instance_id)?;
            Ok::<_, systemw_store::StoreError>((kv, alarm))
        })?;
        let http_policy = self
            .runtime_http_policy(resolved)?
            .with_lease_fence(Arc::clone(&lease_fence));
        let remaining = lease_until.get().saturating_sub(now_micros().max(0) as u64);
        // Bounds are named constants in `crate::config` (see
        // `DEFAULT_HTTP_CONNECT_TIMEOUT` for why they are not `NodeConfig`
        // fields). The defaults are unchanged.
        let renew_interval = std::time::Duration::from_micros((remaining / 3).clamp(
            crate::config::DEFAULT_LEASE_RENEW_INTERVAL_MIN.as_micros() as u64,
            crate::config::DEFAULT_LEASE_RENEW_INTERVAL_MAX.as_micros() as u64,
        ));
        let mut lease_keeper = LeaseKeeperGuard::new(self.spawn_lease_keeper(
            &instance_id,
            epoch,
            lease_fence,
            renew_interval,
        ));
        let mut config = RunConfig::new(
            instance_id.clone(),
            epoch,
            Arc::new(StoreCheckpointSink {
                store: Arc::clone(&self.store),
                node_id: self.node_id.clone(),
                cluster: self.cluster(),
                control: Arc::clone(&self.control),
                node: self.self_ref.get().cloned(),
            }),
        );
        config.kv_committed = kv_committed;
        config.committed_alarm = committed_alarm;
        config.config = resolved.instance.config.clone();
        config.http_policy = http_policy;
        // Resident `simple` handlers are the only ones the host keeps running
        // for a long time, so they are the only ones whose forgotten
        // `checkpoint()` the node's tick can observe (systemw.md §9).
        if let TriggerInvocation::Simple = &invocation {
            config.kv_limits = config
                .kv_limits
                .with_checkpoint_health(self.checkpoint_health_id(&instance_id));
        }
        if let Some(weak) = self.self_ref.get() {
            let mut chain = (*internal_chain).clone();
            chain.insert(instance_id.clone());
            config.internal_http = Some(Arc::new(NodeInternalHttpRouter {
                node: weak.clone(),
                caller: instance_id.clone(),
                chain: Arc::new(chain),
            }));
        }
        let mut registry = ExtensionCapabilities::new();
        for (extension, ctx) in &resolved.extension_contexts {
            extension
                .register_capabilities(ctx, &mut registry)
                .map_err(|err| {
                    NodeError::TriggerFailed(format!(
                        "extension `{}` capability registration failed: {err}",
                        ctx.extension_id
                    ))
                })?;
        }
        config.content_provider = registry.content_provider();
        if let Some(drain) = drain {
            config.drain_requested = drain;
        }
        config.max_memory_bytes = runtime_config.max_memory_bytes;
        config.fuel_per_call = runtime_config.fuel_per_call;
        config.drain_timeout = runtime_config.drain_timeout;
        config.invocation_timeout = runtime_config.invocation_timeout;
        let outcome = self
            .runtime
            .run_trigger(&resolved.compiled, config, invocation)
            .await
            .map_err(|e| NodeError::TriggerFailed(e.to_string()))?;
        lease_keeper.abort();
        let mut logs = Self::outcome_logs(&outcome);
        if let Some(trap) = &outcome.trap {
            logs.push(StoredLog {
                timestamp_micros: now_micros(),
                level: "error".to_owned(),
                message: format!("trigger failed: {trap}"),
            });
        }
        if let Some(Err(message)) = &outcome.simple_result {
            logs.push(StoredLog {
                timestamp_micros: now_micros(),
                level: "error".to_owned(),
                message: format!("simple handler exited with error: {message}"),
            });
        }
        if outcome.drain_timeout {
            logs.push(StoredLog {
                timestamp_micros: now_micros(),
                level: "warn".to_owned(),
                message: "simple drain timeout: forced epoch interruption; last committed checkpoint kept".to_owned(),
            });
        }
        self.append_logs(&instance_id, &logs)?;
        if let Some(trap) = outcome.trap {
            return Err(NodeError::TriggerFailed(trap));
        }
        Ok(NodeRunSummary {
            logs,
            checkpoints: outcome.checkpoints,
            http_events: outcome.http_events,
            http_response: outcome.http_response,
        })
    }

    /// Executes a host-managed Harmion subscribe event for one instance.
    pub async fn run_extension_subscribe(
        &self,
        instance_id: &InstanceId,
        event: SubscribeEvent,
    ) -> Result<NodeRunSummary, NodeError> {
        if self.is_stopped(instance_id) {
            return Err(NodeError::Conflict(format!(
                "instance `{instance_id}` is stopped"
            )));
        }
        let record = self
            .with_store(|store| store.load_instance(instance_id))?
            .ok_or_else(|| NodeError::NotFound(format!("instance `{instance_id}`")))?;
        let resolved = self.resolve_instance(&record.manifest_toml)?;
        if !contract_has_export(&resolved.contract, "harmion", "subscribe", "trigger") {
            return Err(NodeError::Conflict(
                "component does not export `harmion:subscribe/trigger@0.1.0`".to_owned(),
            ));
        }
        self.execute_invocation(&resolved, TriggerInvocation::Subscribe(event))
            .await
    }

    /// Executes a configured named oneshot trigger.
    pub async fn run_oneshot(
        &self,
        instance_id: &InstanceId,
        trigger: &TriggerName,
    ) -> Result<NodeRunSummary, NodeError> {
        if self.is_stopped(instance_id) {
            return Err(NodeError::Conflict(format!(
                "instance `{instance_id}` is stopped"
            )));
        }
        let record = self
            .with_store(|store| store.load_instance(instance_id))?
            .ok_or_else(|| NodeError::NotFound(format!("instance `{instance_id}`")))?;
        let resolved = self.resolve_instance(&record.manifest_toml)?;
        let Some(config) = resolved.instance.triggers.oneshot.get(trigger.as_str()) else {
            return Err(NodeError::NotFound(format!(
                "oneshot trigger `{trigger}` on instance `{instance_id}`"
            )));
        };
        if !config.enabled {
            return Err(NodeError::Conflict(format!(
                "oneshot trigger `{trigger}` is disabled"
            )));
        }
        if !node_type_allowed(self.node_type, &config.node_types) {
            return Err(NodeError::Conflict(format!(
                "oneshot trigger `{trigger}` is not allowed on node type `{}`",
                self.node_type.as_str()
            )));
        }
        if !instance_exports_trigger(&resolved.contract, &TriggerKind::Oneshot) {
            return Err(NodeError::Conflict(
                "component does not export `systemw:trigger/oneshot`".to_owned(),
            ));
        }
        let summary = self
            .execute_invocation(
                &resolved,
                TriggerInvocation::Oneshot {
                    trigger: trigger.to_string(),
                },
            )
            .await?;
        Ok(summary)
    }

    /// Executes a configured named scheduled trigger once.
    pub async fn run_scheduled(
        &self,
        instance_id: &InstanceId,
        trigger: &TriggerName,
    ) -> Result<NodeRunSummary, NodeError> {
        if self.is_stopped(instance_id) {
            return Err(NodeError::Conflict(format!(
                "instance `{instance_id}` is stopped"
            )));
        }
        let record = self
            .with_store(|store| store.load_instance(instance_id))?
            .ok_or_else(|| NodeError::NotFound(format!("instance `{instance_id}`")))?;
        let resolved = self.resolve_instance(&record.manifest_toml)?;
        let Some(config) = resolved.instance.triggers.scheduled.get(trigger.as_str()) else {
            return Err(NodeError::NotFound(format!(
                "scheduled trigger `{trigger}` on instance `{instance_id}`"
            )));
        };
        if !config.enabled {
            return Err(NodeError::Conflict(format!(
                "scheduled trigger `{trigger}` is disabled"
            )));
        }
        if !node_type_allowed(self.node_type, &config.node_types) {
            return Err(NodeError::Conflict(format!(
                "scheduled trigger `{trigger}` is not allowed on node type `{}`",
                self.node_type.as_str()
            )));
        }
        self.execute_invocation(
            &resolved,
            TriggerInvocation::Scheduled {
                trigger: trigger.to_string(),
            },
        )
        .await
    }

    /// Executes the dynamic alarm handler for a committed firing time,
    /// enforcing trigger enablement, node-type placement, and export checks.
    pub async fn run_alarm_firing(
        &self,
        instance_id: &InstanceId,
        at: UnixMicros,
    ) -> Result<NodeRunSummary, NodeError> {
        if self.is_stopped(instance_id) {
            return Err(NodeError::Conflict(format!(
                "instance `{instance_id}` is stopped"
            )));
        }
        let resolved = self.resolve_stored_instance(instance_id)?;
        if !instance_exports_trigger(&resolved.contract, &TriggerKind::Alarm) {
            return Err(NodeError::Conflict(
                "component does not export `systemw:trigger/alarm`".to_owned(),
            ));
        }
        if let Some(config) = &resolved.instance.triggers.alarm {
            if !config.enabled {
                return Err(NodeError::Conflict("alarm trigger is disabled".to_owned()));
            }
            if !node_type_allowed(self.node_type, &config.node_types) {
                return Err(NodeError::Conflict(format!(
                    "alarm trigger is not allowed on node type `{}`",
                    self.node_type.as_str()
                )));
            }
        }
        self.execute_invocation(&resolved, TriggerInvocation::Alarm { at })
            .await
    }

    /// Handles an incoming HTTP request for an instance's exported
    /// `wasi:http/handler`, proxying to the current owner when clustered.
    pub async fn handle_http(
        &self,
        instance_id: &InstanceId,
        request: HttpRequestData,
    ) -> Result<NodeRunSummary, NodeError> {
        if self.optimistic_owner(instance_id).is_some() {
            return self
                .handle_http_with_chain(instance_id, request, Arc::new(BTreeSet::new()))
                .await;
        }
        if let Some(cluster) = self.cluster() {
            let proxy_request = ProxyRequest {
                instance_id: instance_id.clone(),
                // A top-level Surface request has not visited any instance
                // yet; the owner adds itself when handling the proxy.
                chain: Vec::new(),
                method: request.method,
                path_with_query: request.path_with_query,
                headers: request.headers,
                body: request.body,
            };
            return match cluster.proxy_http(instance_id, proxy_request).await {
                Ok(response) => Ok(NodeRunSummary {
                    logs: Vec::new(),
                    checkpoints: 0,
                    http_events: Vec::new(),
                    http_response: Some(HttpResponseData {
                        status: response.status,
                        headers: response.headers,
                        body: response.body,
                    }),
                }),
                Err(ProxyError::RetryAfter) => Err(NodeError::ServiceUnavailable(format!(
                    "instance `{instance_id}` is in handoff; retry after the listed delay"
                ))),
                Err(ProxyError::Unavailable(message)) => Err(NodeError::ServiceUnavailable(
                    format!("HTTP proxy unavailable: {message}"),
                )),
            };
        }
        self.handle_http_with_chain(instance_id, request, Arc::new(BTreeSet::new()))
            .await
    }

    pub(crate) async fn handle_http_with_chain(
        &self,
        instance_id: &InstanceId,
        request: HttpRequestData,
        internal_chain: Arc<BTreeSet<InstanceId>>,
    ) -> Result<NodeRunSummary, NodeError> {
        if self.is_stopped(instance_id) {
            return Err(NodeError::Conflict(format!(
                "instance `{instance_id}` is stopped"
            )));
        }
        let record = self
            .with_store(|store| store.load_instance(instance_id))?
            .ok_or_else(|| NodeError::NotFound(format!("instance `{instance_id}`")))?;
        let resolved = self.resolve_instance(&record.manifest_toml)?;
        let Some(http_config) = &resolved.instance.triggers.http else {
            return Err(NodeError::Conflict(
                "HTTP trigger is not configured (`[triggers.http]` is absent)".to_owned(),
            ));
        };
        if !http_config.enabled {
            return Err(NodeError::Conflict("HTTP trigger is disabled".to_owned()));
        }
        if !node_type_allowed(self.node_type, &http_config.node_types) {
            return Err(NodeError::Conflict(format!(
                "HTTP trigger is not allowed on node type `{}`",
                self.node_type.as_str()
            )));
        }
        if !instance_exports_trigger(&resolved.contract, &TriggerKind::Http) {
            return Err(NodeError::Conflict(
                "component does not export `wasi:http/handler`".to_owned(),
            ));
        }
        self.execute_invocation_with_drain(
            &resolved,
            TriggerInvocation::Http(request),
            None,
            internal_chain,
        )
        .await
    }

    pub(crate) fn is_stopped(&self, instance_id: &InstanceId) -> bool {
        self.stopped
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains(instance_id)
    }

    /// Resolves an instance only when its local Surface ingress is explicitly
    /// enabled (`[triggers.http].ingress = "local"`) and it is not stopped.
    pub fn surface_instance(
        &self,
        instance_id: &InstanceId,
    ) -> Result<ResolvedInstance, NodeError> {
        // In cluster mode a handoff moves execution to another node while this
        // node keeps serving its loopback Surface as an ingress proxy.
        if self.cluster().is_none() && self.is_stopped(instance_id) {
            return Err(NodeError::Conflict(format!(
                "instance `{instance_id}` is stopped"
            )));
        }
        let resolved = self.resolve_stored_instance(instance_id)?;
        let exposed = resolved
            .instance
            .triggers
            .http
            .as_ref()
            .is_some_and(|http| http.enabled && http.ingress == Ingress::Local)
            && instance_exports_trigger(&resolved.contract, &TriggerKind::Http);
        if !exposed {
            return Err(NodeError::NotFound(format!(
                "instance `{instance_id}` does not expose a local Surface"
            )));
        }
        Ok(resolved)
    }

    /// Resolves an instance from its stored record.
    pub fn resolve_stored_instance(
        &self,
        instance_id: &InstanceId,
    ) -> Result<ResolvedInstance, NodeError> {
        let record = self
            .with_store(|store| store.load_instance(instance_id))?
            .ok_or_else(|| NodeError::NotFound(format!("instance `{instance_id}`")))?;
        self.resolve_instance(&record.manifest_toml)
    }

    /// Enumerates resolved instances whose stored manifest references the App.
    pub fn instances_for_app(&self, app_id: &AppId) -> Result<Vec<InstanceRecord>, NodeError> {
        Ok(self
            .with_store(|store| store.list_instances())?
            .into_iter()
            .filter(|record| &record.app_id == app_id)
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::NodeConfig;
    use std::time::Duration;
    use systemw_domain::{CommittedControl, ConsistencyPolicy, KvDelta, KvMutation, NodeId};
    use systemw_runtime::RuntimeConfig;

    fn instance(name: &str) -> InstanceId {
        InstanceId::parse(name).unwrap()
    }

    const AUDIT_APP: &str = r#"
[app]
id = "audit-app"
wasm = "guest_acceptance.wasm"

[config]
required = ["prompt_name"]

[capabilities]
http_outgoing = ["https://api.example.test/*"]
"#;

    const AUDIT_STRICT: &str = r#"
[instance]
id = "audit-inst"
app = "audit-app"
consistency = "strict"

[config]
prompt_name = "audit-prompt"

[triggers.oneshot.seed]
"#;

    const AUDIT_OPTIMISTIC: &str = r#"
[instance]
id = "audit-inst"
app = "audit-app"
consistency = "optimistic"

[config]
prompt_name = "audit-prompt"

[triggers.oneshot.seed]
"#;

    fn audit_fixture() -> Option<Vec<u8>> {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(
            "../../fixtures/guests/acceptance/target/wasm32-wasip3/release/guest_acceptance.wasm",
        );
        std::fs::read(path).ok()
    }

    fn digest_hex(bytes: &[u8]) -> ContentDigest {
        let digest = Sha256::digest(bytes);
        let mut hex = String::new();
        for byte in digest {
            use std::fmt::Write as _;
            let _ = write!(&mut hex, "{byte:02x}");
        }
        ContentDigest::parse(format!("sha256:{hex}")).unwrap()
    }

    fn artifact(digest: &ContentDigest, bytes: &[u8]) -> ArtifactRef {
        ArtifactRef {
            digest: digest.clone(),
            blob: BlobId::parse(digest.to_string()).unwrap(),
            size_bytes: bytes.len() as u64,
        }
    }

    fn publish_audit_app(node: &Node, wasm: &[u8]) {
        let digest = digest_hex(wasm);
        node.put_blob(&digest, wasm).unwrap();
        let revision_id = compute_revision_id(AUDIT_APP, &digest, None);
        node.publish_app(AUDIT_APP, revision_id, artifact(&digest, wasm), None)
            .unwrap();
    }

    async fn apply_audit_instance(node: &Node, manifest: &str) {
        let plan = node.plan_instance(manifest).unwrap();
        let approval = plan.requires_approval.then(|| CapabilityApproval {
            fingerprint: plan.capability_fingerprint.clone(),
            approved_by: "owner".to_owned(),
            approved_at_micros: 1,
        });
        node.apply_instance(manifest, approval).await.unwrap();
    }

    enum FakeControlReply {
        Committed(CommittedControl),
        Unavailable,
    }

    struct FakeControl {
        reply: Mutex<FakeControlReply>,
    }

    impl FakeControl {
        fn new(reply: FakeControlReply) -> Self {
            Self {
                reply: Mutex::new(reply),
            }
        }
    }

    #[async_trait::async_trait]
    impl systemw_cluster::ControlPlane for FakeControl {
        async fn read_control(
            &self,
            _instance_id: &InstanceId,
        ) -> Result<Option<CommittedControl>, systemw_cluster::ClusterError> {
            match &*self.reply.lock().unwrap() {
                FakeControlReply::Committed(control) => Ok(Some(control.clone())),
                FakeControlReply::Unavailable => Err(systemw_cluster::ClusterError::Unavailable(
                    "isolated".to_owned(),
                )),
            }
        }

        async fn ensure_initial_owner(
            &self,
            _instance_id: &InstanceId,
            _owner: &NodeId,
            _now: UnixMicros,
        ) -> Result<CommittedControl, systemw_cluster::ClusterError> {
            Err(systemw_cluster::ClusterError::Unimplemented(
                "ensure_initial_owner",
            ))
        }

        async fn renew_lease(
            &self,
            _instance_id: &InstanceId,
            _owner: &NodeId,
            _epoch: Epoch,
            _now: UnixMicros,
        ) -> Result<CommittedControl, systemw_cluster::ClusterError> {
            Err(systemw_cluster::ClusterError::Unimplemented("renew_lease"))
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn optimistic_epoch_yields_when_control_plane_reports_another_owner() {
        let dir = tempfile::tempdir().unwrap();
        let node_id = NodeId::new("node-a").unwrap();
        let other = NodeId::new("node-b").unwrap();
        let now = UnixMicros::new(now_micros().max(0) as u64);
        let authoritative = CommittedControl {
            owner: other.clone(),
            epoch: Epoch::INITIAL,
            lease_until: UnixMicros::new(now.get().saturating_add(30_000_000)),
        };
        let control = Arc::new(FakeControl::new(FakeControlReply::Committed(authoritative)));
        let node =
            Node::open_with_control(NodeConfig::new(node_id.clone(), dir.path()), control).unwrap();
        let instance = instance("audit-inst");
        let override_control = CommittedControl {
            owner: node_id.clone(),
            epoch: Epoch::INITIAL.next().unwrap(),
            lease_until: UnixMicros::new(now.get().saturating_add(500)),
        };
        node.with_store(|store| store.commit_control(&instance, &override_control))
            .unwrap();
        node.optimistic_owners
            .write()
            .unwrap()
            .insert(instance.clone(), override_control.clone());

        let error = node.current_epoch(&instance).await.expect_err(
            "a readable control plane naming another owner must not renew the override",
        );
        assert!(matches!(error, NodeError::Control(_)), "{error:?}");
        assert!(
            node.optimistic_owners
                .read()
                .unwrap()
                .get(&instance)
                .is_none(),
            "the optimistic override must be removed"
        );
        assert!(
            node.cluster_gate.lock().unwrap().frozen.contains(&instance),
            "local execution must be fenced after yielding"
        );
        let local = node
            .with_store(|store| store.load_control(&instance))
            .unwrap()
            .unwrap();
        assert_eq!(
            local.lease_until, override_control.lease_until,
            "the stale optimistic lease must not be extended"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn optimistic_epoch_still_renews_while_isolated() {
        let dir = tempfile::tempdir().unwrap();
        let node_id = NodeId::new("node-a").unwrap();
        let now = UnixMicros::new(now_micros().max(0) as u64);
        let control = Arc::new(FakeControl::new(FakeControlReply::Unavailable));
        let node = Node::open_with_control(
            NodeConfig::new(node_id.clone(), dir.path()).with_lease_ttl_micros(30_000_000),
            control,
        )
        .unwrap();
        let instance = instance("audit-inst");
        let override_control = CommittedControl {
            owner: node_id,
            epoch: Epoch::INITIAL.next().unwrap(),
            lease_until: UnixMicros::new(now.get().saturating_add(500)),
        };
        node.with_store(|store| store.commit_control(&instance, &override_control))
            .unwrap();
        node.optimistic_owners
            .write()
            .unwrap()
            .insert(instance.clone(), override_control.clone());

        let epoch = node
            .current_epoch(&instance)
            .await
            .expect("isolation must keep the optimistic lease usable");
        assert_eq!(epoch, override_control.epoch);
        assert!(
            node.optimistic_owners
                .read()
                .unwrap()
                .get(&instance)
                .is_some(),
            "isolation must not yield the override"
        );
        let local = node
            .with_store(|store| store.load_control(&instance))
            .unwrap()
            .unwrap();
        assert!(
            local.lease_until > override_control.lease_until,
            "an isolated optimistic owner must still renew its local lease"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn strict_checkpoint_rejects_stale_authority_after_replication() {
        let Some(wasm) = audit_fixture() else {
            eprintln!("skipping: acceptance fixture wasm not built");
            return;
        };
        let dir = tempfile::tempdir().unwrap();
        let node_id = NodeId::new("node-a").unwrap();
        let node = Node::open(NodeConfig::new(node_id.clone(), dir.path())).unwrap();
        publish_audit_app(&node, &wasm);
        apply_audit_instance(&node, AUDIT_STRICT).await;
        let instance = instance("audit-inst");
        let control = node
            .with_store(|store| store.load_control(&instance))
            .unwrap()
            .unwrap();

        let cluster_config =
            systemw_cluster::ClusterConfig::new(node_id.clone(), dir.path().join("cluster"))
                .with_listen_addr("127.0.0.1:0".parse().unwrap())
                .with_secret_key(systemw_cluster::generate_secret_key())
                .with_lease_ttl_micros(30_000_000)
                .with_max_skew_micros(1_000);
        let cluster = systemw_cluster::ClusterNode::start(cluster_config)
            .await
            .unwrap();
        cluster.bootstrap().await.unwrap();
        cluster
            .wait_until_leader(Duration::from_secs(10))
            .await
            .unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while cluster
            .active_membership()
            .map(|members| members.len() == 1)
            .unwrap_or(false)
            == false
        {
            assert!(
                std::time::Instant::now() < deadline,
                "single-node membership did not become visible"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        let other = NodeId::new("node-b").unwrap();
        let now = UnixMicros::new(now_micros().max(0) as u64);
        let fake: Arc<dyn systemw_cluster::ControlPlane> = Arc::new(FakeControl::new(
            FakeControlReply::Committed(CommittedControl {
                owner: other,
                epoch: control.epoch,
                lease_until: UnixMicros::new(now.get().saturating_add(30_000_000)),
            }),
        ));
        let sink = StoreCheckpointSink {
            store: Arc::clone(&node.store),
            node_id: node_id.clone(),
            cluster: Some(cluster.clone()),
            control: fake,
            node: None,
        };
        let delta = KvDelta::new(vec![KvMutation::Put {
            key: "audit-key".to_owned(),
            value: b"value".to_vec(),
        }]);
        let error = sink
            .persist_inner(&instance, control.epoch, &delta, None)
            .await
            .expect_err("a strict checkpoint must revalidate ownership after replication");
        assert!(
            error.contains("no longer the committed owner"),
            "unexpected error: {error}"
        );
        assert!(
            node.with_store(|store| store.load_kv(&instance))
                .unwrap()
                .is_empty(),
            "a rejected strict checkpoint must not advance the local cut"
        );
        cluster.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reapply_clears_strict_failure_fence() {
        let Some(wasm) = audit_fixture() else {
            eprintln!("skipping: acceptance fixture wasm not built");
            return;
        };
        let dir = tempfile::tempdir().unwrap();
        let node = Node::open(NodeConfig::new(NodeId::new("node-a").unwrap(), dir.path())).unwrap();
        publish_audit_app(&node, &wasm);
        apply_audit_instance(&node, AUDIT_STRICT).await;
        let instance = instance("audit-inst");
        node.cluster_gate
            .lock()
            .unwrap()
            .strict_blocked
            .insert(instance.clone());
        assert!(node.trigger_block_reason(&instance).is_some());

        apply_audit_instance(&node, AUDIT_OPTIMISTIC).await;
        assert!(
            !node
                .cluster_gate
                .lock()
                .unwrap()
                .strict_blocked
                .contains(&instance),
            "re-applying an instance must clear a stale strict failure fence"
        );
        assert!(node.trigger_block_reason(&instance).is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn apply_waits_for_in_flight_invocation_before_mutating_state() {
        let Some(wasm) = audit_fixture() else {
            eprintln!("skipping: acceptance fixture wasm not built");
            return;
        };
        let dir = tempfile::tempdir().unwrap();
        let runtime = RuntimeConfig {
            invocation_timeout: Duration::from_millis(50),
            drain_timeout: Duration::from_millis(50),
            ..RuntimeConfig::default()
        };
        let node = Node::open(
            NodeConfig::new(NodeId::new("node-a").unwrap(), dir.path()).with_runtime(runtime),
        )
        .unwrap();
        publish_audit_app(&node, &wasm);
        apply_audit_instance(&node, AUDIT_STRICT).await;
        let instance = instance("audit-inst");
        let lock = {
            let mut locks = node.instance_locks.lock().unwrap();
            Arc::clone(
                locks
                    .entry(instance.clone())
                    .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
            )
        };
        let _held = lock.lock().await;

        let error = node
            .apply_instance(AUDIT_OPTIMISTIC, None)
            .await
            .expect_err("apply must wait for an in-flight invocation before mutating");
        assert!(
            matches!(error, NodeError::ServiceUnavailable(_)),
            "{error:?}"
        );
        let record = node
            .with_store(|store| store.load_instance(&instance))
            .unwrap()
            .unwrap();
        assert_eq!(
            record.consistency,
            ConsistencyPolicy::Strict,
            "a failed apply must not mutate the instance while an invocation is in flight"
        );
        assert!(
            !node
                .cluster_gate
                .lock()
                .unwrap()
                .draining
                .contains(&instance),
            "a failed apply must release its temporary trigger block"
        );
    }

    #[test]
    fn internal_wait_graph_detects_simultaneous_mutual_calls() {
        let a = instance("a");
        let b = instance("b");
        let c = instance("c");
        let mut waits: HashMap<InstanceId, Vec<InstanceId>> = HashMap::new();
        // A is already waiting for B.
        waits.insert(a.clone(), vec![b.clone()]);
        // B calling A would close the cycle.
        assert!(internal_wait_creates_cycle(&waits, &b, &a));
        // A fan-out call from A to C is not a cycle.
        assert!(!internal_wait_creates_cycle(&waits, &a, &c));
        // B calling C is allowed; C calling A closes a longer cycle.
        assert!(!internal_wait_creates_cycle(&waits, &b, &c));
        waits.insert(b.clone(), vec![c.clone()]);
        assert!(internal_wait_creates_cycle(&waits, &c, &a));
        // Dropping the wait guard removes only its own edge, preserving a
        // parallel internal call from the same caller.
        let table = Arc::new(Mutex::new(waits));
        let guard = InternalWaitGuard {
            waits: Arc::clone(&table),
            caller: a.clone(),
            target: b.clone(),
        };
        table
            .lock()
            .unwrap()
            .insert(a.clone(), vec![b.clone(), c.clone()]);
        drop(guard);
        assert_eq!(table.lock().unwrap().get(&a), Some(&vec![c.clone()]));
        assert!(table.lock().unwrap().contains_key(&b));
    }
}
