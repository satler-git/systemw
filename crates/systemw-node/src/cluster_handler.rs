//! Phase 3 node side of the cluster: handoff package export, drain/freeze,
//! State Bundle staging/activation, strict replication and health-driven
//! migration (systemw.md §7.4, §8.6).

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::{Arc, Weak};
use std::time::Duration;

use async_trait::async_trait;
use systemw_cluster::{
    Artifact, ClusterNode, ControlPlane, HandoffPackage, HostReadiness, NodeHost, ProxyRequest,
    ProxyResponse,
};
use systemw_domain::{
    AlarmUpdate, CommittedControl, ConsistencyPolicy, Epoch, InstanceId, KvDelta, StateBundle,
    UnixMicros,
};
use systemw_protocol::admin::{ArtifactRef, ClusterPeerInfo, ClusterStatusInfo};
use systemw_protocol::digest::{BlobId, ContentDigest};
use systemw_protocol::manifest::parse_instance_manifest;
use systemw_runtime::HttpRequestData;
use systemw_store::{CapabilityApprovalRecord, InstanceCapabilitiesRecord, InstanceRecord};

use crate::clock::now_micros;
use crate::node::{Node, NodeError, stopped_setting_key};
use crate::service::{MAX_INTERNAL_HTTP_HOPS, ResolvedInstance};
use crate::trigger::{TriggerKind, configured_triggers};

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct InstanceDto {
    instance_id: String,
    app_id: String,
    app_revision_id: Option<String>,
    manifest_toml: String,
    consistency: String,
    applied_at_micros: i64,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct RevisionDto {
    app_id: String,
    revision_id: String,
    manifest_toml: String,
    wasm_path: String,
    wasm_digest: String,
    assets_digest: Option<String>,
    created_at_micros: i64,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct BaselineDto {
    fingerprint: String,
    capabilities_json: String,
    updated_at_micros: i64,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct ApprovalDto {
    app_id: String,
    app_revision_id: Option<String>,
    capability_fingerprint: String,
    approved_by: String,
    approved_at_micros: i64,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct HandoffMetadata {
    instance: InstanceDto,
    revision: RevisionDto,
    baseline: Option<BaselineDto>,
    approvals: Vec<ApprovalDto>,
}

/// `NodeHost` implementation backed by a weak node handle.
pub struct NodeClusterHost {
    node: Weak<Node>,
}

impl NodeClusterHost {
    /// Creates a handler for `node`.
    pub fn new(node: Weak<Node>) -> Self {
        Self { node }
    }

    fn upgrade(&self) -> Result<Arc<Node>, String> {
        self.node
            .upgrade()
            .ok_or_else(|| "node service is shutting down".to_owned())
    }
}

fn staged_path(node: &Node, instance: &InstanceId) -> PathBuf {
    node.data_dir
        .join("handoff")
        .join(format!("{instance}.bundle"))
}

fn write_staged(node: &Node, instance: &InstanceId, bytes: &[u8]) -> Result<(), String> {
    let path = staged_path(node, instance);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| format!("create handoff dir: {e}"))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700));
        }
    }
    let tmp = path.with_extension(format!("tmp-{}", std::process::id()));
    {
        use std::io::Write;
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create(true).truncate(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options
            .open(&tmp)
            .map_err(|e| format!("create staged bundle: {e}"))?;
        file.write_all(bytes)
            .map_err(|e| format!("write staged bundle: {e}"))?;
        file.sync_all()
            .map_err(|e| format!("sync staged bundle: {e}"))?;
    }
    std::fs::rename(&tmp, &path).map_err(|e| format!("commit staged bundle: {e}"))?;
    Ok(())
}

fn decode_bundle(bytes: &[u8]) -> Result<StateBundle, String> {
    bincode::deserialize(bytes).map_err(|e| format!("decode state bundle: {e}"))
}

fn instance_placeable_on_node(node: &Node, resolved: &ResolvedInstance) -> bool {
    let instance = &resolved.instance;
    // Configured-ness ignores `enabled`: an instance whose triggers are all
    // disabled is still bound to their `node_types`, so it stays unplaceable
    // on a node no configured trigger allows. An instance with no trigger
    // configuration at all is placeable everywhere (systemw.md §3.4).
    let any_configured = TriggerKind::ALL
        .iter()
        .any(|kind| kind.is_configured(instance));
    let any_allowed = configured_triggers(instance)
        .iter()
        .any(|trigger| trigger.allows_node(node.node_type));
    !any_configured || any_allowed
}

impl Node {
    /// Fences local execution after strict replication failed. Recovery is
    /// attempted by maintenance once a full replica snapshot can be sent to a
    /// majority of the Active set.
    pub(crate) async fn fence_strict_failure(&self, instance: &InstanceId) {
        {
            let mut gate = self
                .cluster_gate
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            gate.strict_blocked.insert(instance.clone());
        }
        self.stop_extension_triggers(instance);
        let resident = self
            .residents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(instance);
        if let Some((drain, mut task)) = resident {
            drain.store(true, std::sync::atomic::Ordering::SeqCst);
            let wait = self.runtime.config().drain_timeout + Duration::from_secs(2);
            if tokio::time::timeout(wait, &mut task).await.is_err() {
                task.abort();
            }
        }
        tracing::error!(
            instance = %instance,
            "strict replication failed; local instance fenced until replica resync"
        );
    }

    /// Clears the strict failure fence after replica resynchronization.
    pub(crate) async fn unblock_strict_failed(self: &Arc<Self>, instance: &InstanceId) {
        {
            let mut gate = self
                .cluster_gate
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            gate.strict_blocked.remove(instance);
            gate.strict_resync_at.remove(instance);
        }
        self.warn_on_err(
            instance,
            "resident reconcile",
            self.reconcile_instance(instance),
        )
        .await;
        self.warn_on_err(
            instance,
            "extension trigger reconcile",
            self.reconcile_extension_triggers(instance),
        )
        .await;
    }

    /// Awaits a recovery step, logging (but not failing on) its error.
    ///
    /// Recovery steps used to be written as `let _ = ...`, which made a
    /// recovery that silently did not happen indistinguishable from one that
    /// did. Keeping the error non-fatal is intentional — the caller is usually
    /// already unwinding — but the failure must be observable.
    pub(crate) async fn warn_on_err<T, E, F>(
        &self,
        instance: &InstanceId,
        what: &str,
        result: F,
    ) -> Option<T>
    where
        F: std::future::Future<Output = Result<T, E>>,
        E: std::fmt::Display,
    {
        match result.await {
            Ok(value) => Some(value),
            Err(error) => {
                tracing::warn!(
                    instance = %instance,
                    step = %what,
                    error = %error,
                    "recovery step failed"
                );
                let entry = systemw_store::StoredLog {
                    timestamp_micros: now_micros(),
                    level: "warn".to_owned(),
                    message: format!("recovery step `{what}` failed: {error}"),
                };
                let _ = self
                    .with_store(|store| store.append_logs(instance, std::slice::from_ref(&entry)));
                None
            }
        }
    }
    async fn check_host_readiness(&self, resolved: &ResolvedInstance) -> HostReadiness {
        if !instance_placeable_on_node(self, resolved) {
            return HostReadiness::Unavailable(format!(
                "no trigger allows node type `{}`",
                self.node_type.as_str()
            ));
        }
        if let Err(error) = self.runtime_http_policy(resolved) {
            return HostReadiness::Unavailable(format!(
                "node-local secrets are not ready: {error}"
            ));
        }
        for (slot, reference) in &resolved.instance.secrets {
            match self.with_store(|store| store.secret_get(reference)) {
                Ok(Some(_)) => {}
                Ok(None) => {
                    return HostReadiness::Unavailable(format!(
                        "secret slot `{slot}` (node-local reference `{reference}`) is not registered on this node"
                    ));
                }
                Err(error) => {
                    return HostReadiness::Unavailable(format!(
                        "failed to read secret slot `{slot}`: {error}"
                    ));
                }
            }
        }
        for (extension, ctx) in &resolved.extension_contexts {
            if let Err(error) = extension.check_provisioned(ctx).await {
                return HostReadiness::Unavailable(format!(
                    "extension `{}` is not provisioned: {error}",
                    ctx.extension_id
                ));
            }
            let health = extension.health();
            if let Some(reason) = health.reason() {
                return HostReadiness::Unavailable(format!(
                    "extension `{}` is unhealthy: {}: {}",
                    ctx.extension_id, reason.code, reason.message
                ));
            }
        }
        HostReadiness::Ready
    }

    async fn prepare_local_package(
        &self,
        instance: &InstanceId,
        metadata: Vec<u8>,
        artifacts: Vec<Artifact>,
    ) -> Result<HostReadiness, String> {
        let metadata: HandoffMetadata =
            bincode::deserialize(&metadata).map_err(|e| format!("decode handoff metadata: {e}"))?;
        if metadata.instance.instance_id != instance.as_str() {
            return Err("handoff metadata names a different instance".to_owned());
        }
        for artifact in &artifacts {
            let digest = ContentDigest::parse(artifact.digest.clone())
                .map_err(|e| format!("invalid artifact digest: {e}"))?;
            self.put_blob(&digest, &artifact.bytes)
                .map_err(|e| e.to_string())?;
        }
        let revision_digest = ContentDigest::parse(metadata.revision.revision_id.clone())
            .map_err(|e| format!("invalid revision id: {e}"))?;
        let wasm_blob = BlobId::parse(metadata.revision.wasm_path.clone())
            .map_err(|e| format!("invalid wasm blob id: {e}"))?;
        let wasm_digest = ContentDigest::parse(metadata.revision.wasm_digest.clone())
            .map_err(|e| format!("invalid wasm digest: {e}"))?;
        let wasm_size = self
            .load_blob(wasm_blob.as_str())
            .map_err(|e| e.to_string())?
            .len() as u64;
        let wasm = ArtifactRef {
            digest: wasm_digest,
            blob: wasm_blob,
            size_bytes: wasm_size,
        };
        let assets = match &metadata.revision.assets_digest {
            Some(digest) => {
                let digest_parsed = ContentDigest::parse(digest.clone())
                    .map_err(|e| format!("invalid assets digest: {e}"))?;
                let blob = BlobId::parse(digest.clone())
                    .map_err(|e| format!("invalid assets blob id: {e}"))?;
                let size = self
                    .load_blob(blob.as_str())
                    .map_err(|e| e.to_string())?
                    .len() as u64;
                Some(ArtifactRef {
                    digest: digest_parsed,
                    blob,
                    size_bytes: size,
                })
            }
            None => None,
        };
        self.publish_app(
            &metadata.revision.manifest_toml,
            revision_digest.clone(),
            wasm,
            assets,
        )
        .map_err(|e| e.to_string())?;
        let parsed_instance = parse_instance_manifest(&metadata.instance.manifest_toml)
            .map_err(|e| format!("invalid instance manifest: {e}"))?;
        if parsed_instance.instance.id != *instance {
            return Err("instance manifest names a different instance".to_owned());
        }
        let resolved = match self.resolve_instance(&metadata.instance.manifest_toml) {
            Ok(resolved) => resolved,
            Err(error) => return Ok(HostReadiness::Unavailable(error.to_string())),
        };
        let Some(baseline) = &metadata.baseline else {
            return Err("handoff package is missing the capability baseline".to_owned());
        };
        let expected_capabilities_json = serde_json::to_string(&resolved.capabilities)
            .map_err(|e| format!("serialize resolved capabilities: {e}"))?;
        if baseline.fingerprint != resolved.fingerprint.to_string()
            || baseline.capabilities_json != expected_capabilities_json
        {
            return Err(format!(
                "capability baseline mismatch: package {} vs local {}",
                baseline.fingerprint, resolved.fingerprint
            ));
        }
        if !metadata.approvals.iter().any(|approval| {
            approval.capability_fingerprint == resolved.fingerprint.to_string()
                && !approval.approved_by.trim().is_empty()
        }) {
            return Err("handoff package is missing a matching owner approval".to_owned());
        }
        let readiness = self.check_host_readiness(&resolved).await;
        if !matches!(readiness, HostReadiness::Ready) {
            return Ok(readiness);
        }
        let consistency =
            ConsistencyPolicy::parse(&metadata.instance.consistency).ok_or_else(|| {
                format!(
                    "invalid consistency policy `{}`",
                    metadata.instance.consistency
                )
            })?;
        let app_id = systemw_domain::AppId::parse(metadata.instance.app_id.clone())
            .map_err(|e| format!("invalid app id: {e}"))?;
        let record = InstanceRecord {
            instance_id: instance.clone(),
            app_id,
            app_revision_id: metadata.instance.app_revision_id.clone(),
            manifest_toml: metadata.instance.manifest_toml.clone(),
            consistency,
            applied_at_micros: now_micros(),
        };
        let baseline = InstanceCapabilitiesRecord {
            instance_id: instance.clone(),
            fingerprint: baseline.fingerprint.clone(),
            capabilities_json: baseline.capabilities_json.clone(),
            updated_at_micros: baseline.updated_at_micros,
        };
        let approvals: Vec<CapabilityApprovalRecord> = metadata
            .approvals
            .iter()
            .map(|approval| {
                Ok(CapabilityApprovalRecord {
                    instance_id: instance.clone(),
                    app_id: systemw_domain::AppId::parse(approval.app_id.clone())
                        .map_err(|e| format!("invalid approval app id: {e}"))?,
                    app_revision_id: approval.app_revision_id.clone(),
                    capability_fingerprint: approval.capability_fingerprint.clone(),
                    approved_by: approval.approved_by.clone(),
                    approved_at_micros: approval.approved_at_micros,
                })
            })
            .collect::<Result<_, String>>()?;
        // One transaction: a crash between these writes would leave the target
        // holding a baseline whose approvals never arrived.
        self.with_store(|store| {
            store.prepare_instance_atomic(
                &record,
                &baseline,
                &approvals,
                &stopped_setting_key(instance),
            )
        })
        .map_err(|e| e.to_string())?;
        // Keep the in-memory stopped set in sync so a not-yet-activated
        // target cannot serve proxy/trigger traffic.
        self.stopped
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(instance.clone());
        Ok(HostReadiness::Ready)
    }

    async fn drain_instance_for_handoff(&self, instance: &InstanceId) -> Result<(), String> {
        {
            let mut gate = self
                .cluster_gate
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            gate.draining.insert(instance.clone());
        }
        self.stop_extension_triggers(instance);
        let resident = self
            .residents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(instance);
        if let Some((drain, mut task)) = resident {
            drain.store(true, std::sync::atomic::Ordering::SeqCst);
            let wait = self.runtime.config().drain_timeout + Duration::from_secs(2);
            if tokio::time::timeout(wait, &mut task).await.is_err() {
                task.abort();
            }
        }
        // Wait for an in-flight invocation (serialized per instance) to finish.
        let lock = {
            let mut locks = self
                .instance_locks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            Arc::clone(
                locks
                    .entry(instance.clone())
                    .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
            )
        };
        let wait = self
            .runtime
            .config()
            .invocation_timeout
            .max(self.runtime.config().drain_timeout)
            + Duration::from_secs(2);
        let guard = tokio::time::timeout(wait, lock.lock())
            .await
            .map_err(|_| "timed out waiting for in-flight invocation to drain".to_owned())?;
        drop(guard);
        Ok(())
    }

    async fn freeze_local_bundle(
        &self,
        instance: &InstanceId,
        epoch: Epoch,
    ) -> Result<Vec<u8>, String> {
        let record = self
            .with_store(|store| store.load_instance(instance))
            .map_err(|e| e.to_string())?
            .ok_or_else(|| format!("instance `{instance}` is not installed"))?;
        let resolved = self
            .resolve_instance(&record.manifest_toml)
            .map_err(|e| e.to_string())?;
        let (kv_data, kv_seq, alarm) = self
            .with_store(|store| {
                let kv = store.load_kv(instance)?;
                let seq = store
                    .load_kv_meta(instance)?
                    .map(|meta| meta.kv_seq)
                    .unwrap_or(0);
                let alarm = store.load_alarm(instance)?;
                Ok::<_, systemw_store::StoreError>((kv, seq, alarm))
            })
            .map_err(|e| e.to_string())?;
        let mut ext_state = BTreeMap::new();
        for (extension, ctx) in &resolved.extension_contexts {
            let state = extension
                .on_freeze(ctx)
                .await
                .map_err(|e| format!("extension `{}` on_freeze failed: {e}", ctx.extension_id))?;
            if let Some(state) = state {
                ext_state.insert(extension.id().clone(), state);
            }
        }
        let bundle = StateBundle {
            instance_id: instance.clone(),
            epoch,
            kv_seq,
            kv_data: bincode::serialize(&kv_data).map_err(|e| e.to_string())?,
            alarm,
            ext_state,
        };
        bincode::serialize(&bundle).map_err(|e| e.to_string())
    }

    async fn stage_local_bundle(
        &self,
        instance: &InstanceId,
        epoch: Epoch,
        bundle_bytes: Vec<u8>,
    ) -> Result<(), String> {
        let bundle = decode_bundle(&bundle_bytes)?;
        if bundle.instance_id != *instance {
            return Err("state bundle belongs to a different instance".to_owned());
        }
        if bundle.epoch != epoch {
            return Err(format!(
                "state bundle epoch mismatch: expected {epoch:?}, got {:?}",
                bundle.epoch
            ));
        }
        let resolved = self
            .resolve_stored_instance(instance)
            .map_err(|e| format!("instance package is not prepared: {e}"))?;
        for (extension, ctx) in &resolved.extension_contexts {
            extension
                .on_before_resume(ctx, bundle.ext_state.get(extension.id()).map(Vec::as_slice))
                .await
                .map_err(|e| {
                    format!(
                        "extension `{}` on_before_resume failed: {e}",
                        ctx.extension_id
                    )
                })?;
        }
        write_staged(self, instance, &bundle_bytes)
    }

    async fn activate_local_instance(
        self: &Arc<Self>,
        instance: &InstanceId,
        committed: CommittedControl,
        from_handoff: bool,
        local_recovery: bool,
    ) -> Result<(), String> {
        let cluster = self
            .cluster()
            .ok_or_else(|| "node is not attached to a cluster".to_owned())?;
        if committed.owner != self.node_id {
            return Err(format!(
                "committed owner is `{}`, not `{}`",
                committed.owner, self.node_id
            ));
        }
        let activation_lock = self.activation_lock(instance);
        let _activation_guard = activation_lock.lock().await;
        if from_handoff {
            let path = staged_path(self, instance);
            if !path.exists() {
                // A concurrent activation (maintenance recovery vs. the
                // source's Activate RPC) already finished this handoff.
                let state = cluster
                    .read_control_state(instance)
                    .await
                    .map_err(|e| e.to_string())?
                    .ok_or_else(|| "instance has no control state".to_owned())?;
                if state.committed().owner == self.node_id
                    && state.handoff().is_none()
                    && !self.is_stopped(instance)
                {
                    return Ok(());
                }
                return Err(format!("staged bundle {} is missing", path.display()));
            }
        }
        // Defense in depth: the caller-supplied control record must match the
        // authoritative control state, and the handoff conditions must allow
        // this activation. A stale or forged `committed` must never be
        // committed into the local store.
        let state = cluster
            .read_control_state(instance)
            .await
            .map_err(|e| e.to_string())?
            .ok_or_else(|| "instance has no control state".to_owned())?;
        if state.committed() != &committed {
            return Err(format!(
                "control state committed {:?} does not match supplied {:?}",
                state.committed(),
                committed
            ));
        }
        if from_handoff {
            let committed_handoff_to_self = state.handoff().is_some_and(|handoff| {
                handoff.stage == systemw_domain::HandoffStage::Committed
                    && handoff.to == self.node_id
            });
            // Pure local recovery after the Raft Activate commit: the handoff
            // is already cleared but the staged bundle still has to be
            // installed before the instance can run.
            let already_activated = local_recovery
                && state.handoff().is_none()
                && state.committed().owner == self.node_id;
            if !committed_handoff_to_self && !already_activated {
                return Err(
                    "activation from handoff requires a committed handoff to this node".to_owned(),
                );
            }
        } else if state.handoff().is_some() || state.committed().owner != self.node_id {
            return Err(
                "activation without a handoff requires no handoff and local ownership".to_owned(),
            );
        }
        // Keep the instance stopped until local state is fully installed and
        // the control-plane handoff has been cleared.
        self.stopped
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(instance.clone());
        self.with_store(|store| store.commit_control(instance, &committed))
            .map_err(|e| e.to_string())?;
        if from_handoff {
            let path = staged_path(self, instance);
            let bytes = std::fs::read(&path)
                .map_err(|e| format!("read staged bundle {}: {e}", path.display()))?;
            let bundle = decode_bundle(&bytes)?;
            if bundle.instance_id != *instance {
                return Err("staged bundle belongs to a different instance".to_owned());
            }
            if bundle.epoch.get().checked_add(1) != Some(committed.epoch.get()) {
                return Err(format!(
                    "staged bundle epoch {:?} does not precede committed epoch {:?}",
                    bundle.epoch, committed.epoch
                ));
            }
            let kv: BTreeMap<String, Vec<u8>> = if bundle.kv_data.is_empty() {
                BTreeMap::new()
            } else {
                bincode::deserialize(&bundle.kv_data)
                    .map_err(|e| format!("decode bundle kv data: {e}"))?
            };
            self.with_store(|store| {
                store.install_state_bundle(
                    instance,
                    committed.epoch,
                    bundle.epoch,
                    bundle.kv_seq,
                    &kv,
                    bundle.alarm,
                )
            })
            .map_err(|e| format!("install state bundle: {e}"))?;
            // Clear the handoff only after the bundle is durably installed;
            // if activation had already been committed before a crash, the
            // linearizable state has no handoff and this is a pure local
            // recovery.
            let state = cluster
                .read_control_state(instance)
                .await
                .map_err(|e| e.to_string())?
                .ok_or_else(|| "instance has no control state".to_owned())?;
            if let Some(handoff) = state.handoff()
                && handoff.stage == systemw_domain::HandoffStage::Committed
                && handoff.to == self.node_id
            {
                let local_now = UnixMicros::new(now_micros().max(0) as u64);
                let refreshed = cluster
                    .activate(instance, &self.node_id, &committed, local_now)
                    .await
                    .map_err(|e| format!("control-plane activate failed: {e}"))?;
                self.with_store(|store| store.commit_control(instance, &refreshed))
                    .map_err(|e| e.to_string())?;
            }
        }
        self.with_store(|store| {
            store.set_setting(&stopped_setting_key(instance), "0")?;
            Ok::<_, systemw_store::StoreError>(())
        })
        .map_err(|e| e.to_string())?;
        self.stopped
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(instance);
        // Minimum residency (systemw.md §7.5): an instance that just arrived
        // here must not be moved again by an automatic, health-driven handoff
        // for the cooldown window, so a flapping extension cannot ping-pong it
        // between nodes. Read the configured window before taking the gate lock
        // so the two mutexes are never nested.
        let handoff_cooldown = from_handoff.then(|| {
            *self
                .health_handoff_cooldown
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
        });
        {
            let mut gate = self
                .cluster_gate
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            gate.draining.remove(instance);
            gate.frozen.remove(instance);
            gate.unhealthy.remove(instance);
            gate.strict_blocked.remove(instance);
            gate.strict_resync_at.remove(instance);
            if let Some(cooldown) = handoff_cooldown {
                if cooldown.is_zero() {
                    gate.health_handoff_cooldown_until.remove(instance);
                } else {
                    gate.health_handoff_cooldown_until
                        .insert(instance.clone(), std::time::Instant::now() + cooldown);
                }
            }
        }
        if from_handoff {
            let _ = std::fs::remove_file(staged_path(self, instance));
        }
        let entry = systemw_store::StoredLog {
            timestamp_micros: now_micros(),
            level: "info".to_owned(),
            message: format!(
                "instance activated on node `{}` at epoch {:?}",
                self.node_id, committed.epoch
            ),
        };
        let _ = self.with_store(|store| store.append_logs(instance, std::slice::from_ref(&entry)));
        self.warn_on_err(
            instance,
            "resident reconcile",
            self.reconcile_instance(instance),
        )
        .await;
        self.warn_on_err(
            instance,
            "extension trigger reconcile",
            self.reconcile_extension_triggers(instance),
        )
        .await;
        Ok(())
    }

    async fn release_local_instance(
        &self,
        instance: &InstanceId,
        committed: CommittedControl,
    ) -> Result<(), String> {
        self.with_store(|store| {
            store.commit_control(instance, &committed)?;
            store.set_setting(&stopped_setting_key(instance), "1")?;
            Ok::<_, systemw_store::StoreError>(())
        })
        .map_err(|e| e.to_string())?;
        self.stop_extension_triggers(instance);
        self.stopped
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(instance.clone());
        {
            let mut gate = self
                .cluster_gate
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            gate.draining.remove(instance);
            gate.frozen.insert(instance.clone());
        }
        let resident = self
            .residents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(instance);
        if let Some((drain, mut task)) = resident {
            drain.store(true, std::sync::atomic::Ordering::SeqCst);
            let wait = self.runtime.config().drain_timeout + Duration::from_secs(2);
            if tokio::time::timeout(wait, &mut task).await.is_err() {
                task.abort();
            }
        }
        let entry = systemw_store::StoredLog {
            timestamp_micros: now_micros(),
            level: "info".to_owned(),
            message: format!(
                "instance released to node `{}` at epoch {:?}",
                committed.owner, committed.epoch
            ),
        };
        let _ = self.with_store(|store| store.append_logs(instance, std::slice::from_ref(&entry)));
        Ok(())
    }

    async fn resume_local_instance(self: &Arc<Self>, instance: &InstanceId) -> Result<(), String> {
        {
            let mut gate = self
                .cluster_gate
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            gate.draining.remove(instance);
            gate.frozen.remove(instance);
        }
        let entry = systemw_store::StoredLog {
            timestamp_micros: now_micros(),
            level: "info".to_owned(),
            message: "handoff aborted before commit; resuming instance".to_owned(),
        };
        let _ = self.with_store(|store| store.append_logs(instance, std::slice::from_ref(&entry)));
        self.warn_on_err(
            instance,
            "resident reconcile",
            self.reconcile_instance(instance),
        )
        .await;
        self.warn_on_err(
            instance,
            "extension trigger reconcile",
            self.reconcile_extension_triggers(instance),
        )
        .await;
        Ok(())
    }

    /// Returns a read-only cluster status snapshot for the management API.
    pub async fn cluster_status(&self) -> Result<ClusterStatusInfo, NodeError> {
        let cluster = self.cluster().ok_or_else(|| {
            NodeError::ServiceUnavailable("cluster mode is not enabled on this node".to_owned())
        })?;
        let info = cluster.cluster_info().await;
        let active: BTreeSet<_> = info.active_members.iter().cloned().collect();
        let mut peers: BTreeMap<_, _> = info
            .peers
            .into_iter()
            .map(|peer| {
                let node_id = peer.node_id.clone();
                (
                    node_id,
                    ClusterPeerInfo {
                        active: active.contains(&peer.node_id),
                        is_self: peer.node_id == info.node_id,
                        node_id: peer.node_id,
                        endpoint_id: peer.endpoint_id,
                        direct_addrs: peer.direct_addrs,
                    },
                )
            })
            .collect();
        // The native node itself is an Active member but is not stored in its
        // own peer directory; include it so member listings cover the whole
        // committed set.
        peers
            .entry(info.node_id.clone())
            .or_insert_with(|| ClusterPeerInfo {
                node_id: info.node_id.clone(),
                endpoint_id: info.endpoint_id.clone(),
                direct_addrs: Vec::new(),
                active: active.contains(&info.node_id),
                is_self: true,
            });
        for member in &active {
            peers
                .entry(member.clone())
                .or_insert_with(|| ClusterPeerInfo {
                    node_id: member.clone(),
                    endpoint_id: String::new(),
                    direct_addrs: Vec::new(),
                    active: true,
                    is_self: *member == info.node_id,
                });
        }
        Ok(ClusterStatusInfo {
            node_id: info.node_id,
            endpoint_id: info.endpoint_id,
            role: info.role,
            leader: info.leader,
            active_members: active.into_iter().collect(),
            peers: peers.into_values().collect(),
        })
    }

    /// Manually leave the cluster: hand off all owned instances, then remove
    /// this node from the Active Membership through Raft.
    pub async fn leave_cluster(&self) -> Result<String, NodeError> {
        let cluster = self.cluster().ok_or_else(|| {
            NodeError::ServiceUnavailable("cluster mode is not enabled on this node".to_owned())
        })?;
        if !self
            .optimistic_owners
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_empty()
        {
            return Err(NodeError::Conflict(
                "optimistic local ownership is active; reconcile with the cluster before leaving"
                    .to_owned(),
            ));
        }
        let membership = cluster.active_membership().map_err(NodeError::from)?;
        if !membership.contains(&self.node_id) {
            return Err(NodeError::Conflict(format!(
                "node `{}` is not an active member",
                self.node_id
            )));
        }
        if membership.len() <= 1 {
            return Err(NodeError::Conflict(
                "cannot leave a single-node Active Membership".to_owned(),
            ));
        }
        let records = self.with_store(|store| store.list_instances())?;
        let mut handed_off = Vec::new();
        for record in records {
            let state = cluster
                .read_control_state(&record.instance_id)
                .await
                .map_err(NodeError::from)?;
            let Some(state) = state else {
                continue;
            };
            if state.handoff().is_some() {
                return Err(NodeError::Conflict(format!(
                    "instance `{}` has a handoff in progress; finish it before leaving",
                    record.instance_id
                )));
            }
            if state.committed().owner == self.node_id {
                let committed = self.handoff_instance(&record.instance_id, None).await?;
                handed_off.push(format!(
                    "{}->{}@epoch{}",
                    record.instance_id,
                    committed.owner,
                    committed.epoch.get()
                ));
            }
        }
        cluster
            .remove_member(&self.node_id)
            .await
            .map_err(NodeError::from)?;
        let handed_off = if handed_off.is_empty() {
            "none".to_owned()
        } else {
            handed_off.join(", ")
        };
        Ok(format!(
            "node `{}` left the Active Membership (handed off: {handed_off})",
            self.node_id
        ))
    }

    /// Requests a graceful handoff of `instance` to `target` (or scheduler
    /// choice). Returns the new committed control state.
    pub async fn handoff_instance(
        &self,
        instance: &InstanceId,
        target: Option<systemw_domain::NodeId>,
    ) -> Result<CommittedControl, NodeError> {
        let cluster = self.cluster().ok_or_else(|| {
            NodeError::ServiceUnavailable(
                "graceful handoff requires a multi-node cluster (this node is stand-alone)"
                    .to_owned(),
            )
        })?;
        self.resolve_stored_instance(instance)?;
        cluster
            .request_handoff(instance, target)
            .await
            .map_err(NodeError::from)
    }

    /// Force-releases a `Committed` handoff whose target is lost, returning
    /// ownership to a live node (the handoff source when `target` is `None`).
    ///
    /// This is the operator recovery path: without it a committed handoff whose
    /// target never activates leaves the instance permanently unable to start.
    /// Unlike [`Self::handoff_instance`] this does not require the instance to
    /// be stored on this node, so the operator can run it from whichever node
    /// the management socket is reachable on.
    pub async fn force_release_instance(
        &self,
        instance: &InstanceId,
        target: Option<systemw_domain::NodeId>,
    ) -> Result<CommittedControl, NodeError> {
        let cluster = self.cluster().ok_or_else(|| {
            NodeError::ServiceUnavailable(
                "forced handoff release requires a multi-node cluster (this node is stand-alone)"
                    .to_owned(),
            )
        })?;
        cluster
            .force_release_handoff(instance, target)
            .await
            .map_err(NodeError::from)
    }

    /// Renews the local optimistic ownership lease without contacting Raft.
    fn renew_local_optimistic(&self, instance: &InstanceId) -> Option<CommittedControl> {
        let now = UnixMicros::new(now_micros().max(0) as u64);
        let mut guard = self
            .optimistic_owners
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let control = guard.get_mut(instance)?;
        if control.owner != self.node_id {
            return None;
        }
        if control.lease_until <= UnixMicros::new(now.get().saturating_add(1_000_000)) {
            control.lease_until = UnixMicros::new(now.get().saturating_add(self.lease_ttl_micros));
            let updated = control.clone();
            drop(guard);
            if let Err(error) = self.with_store(|store| store.commit_control(instance, &updated)) {
                tracing::warn!(
                    instance = %instance,
                    error = %error,
                    "failed to persist the optimistic lease renewal"
                );
            }
            return Some(updated);
        }
        Some(control.clone())
    }

    /// Drops a local optimistic override and fences local execution after the
    /// control plane became readable and showed that this node no longer owns
    /// the instance (or owns an older epoch than the override).
    pub(crate) async fn yield_optimistic_owner(
        &self,
        instance: &InstanceId,
        authoritative: Option<&CommittedControl>,
        drain_residents: bool,
    ) {
        let removed = self
            .optimistic_owners
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(instance)
            .is_some();
        {
            let mut gate = self
                .cluster_gate
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            gate.draining.remove(instance);
            gate.frozen.insert(instance.clone());
        }
        if let Some(committed) = authoritative
            && let Err(error) = self.with_store(|store| store.commit_control(instance, committed))
        {
            tracing::warn!(
                instance = %instance,
                error = %error,
                "failed to persist the authoritative control state while yielding optimistic ownership"
            );
        }
        self.stop_extension_triggers(instance);
        if removed {
            tracing::warn!(
                instance = %instance,
                "optimistic local ownership yielded to the control plane; local execution fenced"
            );
        }
        if !drain_residents {
            // Called from inside an invocation (which may itself be the
            // resident task): waiting on its handle would deadlock. The gate
            // fence stops it from starting another run after this one returns.
            return;
        }
        let resident = self
            .residents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(instance);
        if let Some((drain, mut task)) = resident {
            drain.store(true, std::sync::atomic::Ordering::SeqCst);
            let wait = self.runtime.config().drain_timeout + Duration::from_secs(2);
            if tokio::time::timeout(wait, &mut task).await.is_err() {
                task.abort();
            }
        }
    }

    /// Finishes a takeover attempt for an optimistic override: adopts the new
    /// authoritative ownership when it succeeded, otherwise yields and fences.
    async fn finish_optimistic_takeover(
        &self,
        instance: &InstanceId,
        override_control: &CommittedControl,
        authoritative: &CommittedControl,
        takeover: Result<Option<CommittedControl>, systemw_cluster::ClusterError>,
    ) -> bool {
        match takeover {
            Ok(Some(new_committed))
                if new_committed.owner == self.node_id
                    && new_committed.epoch >= override_control.epoch =>
            {
                if let Err(error) =
                    self.with_store(|store| store.commit_control(instance, &new_committed))
                {
                    tracing::warn!(
                        instance = %instance,
                        error = %error,
                        "failed to persist the reconciled takeover control record"
                    );
                }
                self.optimistic_owners
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .remove(instance);
                tracing::info!(instance = %instance, "optimistic ownership advanced via Raft takeover");
                true
            }
            _ => {
                self.yield_optimistic_owner(instance, Some(authoritative), true)
                    .await;
                false
            }
        }
    }

    /// Optimistic policy: start from the locally replicated latest state while
    /// isolated from the control quorum.
    async fn try_optimistic_start(self: &Arc<Self>, instance: &InstanceId) -> bool {
        let Some(cluster) = self.cluster() else {
            return false;
        };
        let Ok(record) = self.resolve_stored_instance(instance) else {
            return false;
        };
        if record.instance.instance.consistency != systemw_domain::ConsistencyPolicy::Optimistic {
            return false;
        }
        let control = self
            .with_store(|store| store.load_control(instance))
            .ok()
            .flatten();
        let kv_meta = self
            .with_store(|store| store.load_kv_meta(instance))
            .ok()
            .flatten();
        if control.is_none() && kv_meta.is_none() {
            return false;
        }
        let now = UnixMicros::new(now_micros().max(0) as u64);
        let committed = if let Some(existing) = control.as_ref()
            && existing.owner == self.node_id
        {
            CommittedControl {
                owner: self.node_id.clone(),
                epoch: existing.epoch,
                lease_until: UnixMicros::new(now.get().saturating_add(cluster.lease_ttl_micros())),
            }
        } else {
            let base = control
                .clone()
                .map(|c| c.epoch)
                .into_iter()
                .chain(kv_meta.map(|m| m.epoch))
                .max()
                .unwrap_or(systemw_domain::Epoch::INITIAL);
            let Ok(epoch) = base.next() else {
                return false;
            };
            CommittedControl {
                owner: self.node_id.clone(),
                epoch,
                lease_until: UnixMicros::new(now.get().saturating_add(cluster.lease_ttl_micros())),
            }
        };
        if self
            .with_store(|store| store.commit_control(instance, &committed))
            .is_err()
        {
            return false;
        }
        self.optimistic_owners
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(instance.clone(), committed.clone());
        if let Err(error) = self.with_store(|store| {
            store.set_setting(&stopped_setting_key(instance), "0")?;
            Ok::<_, systemw_store::StoreError>(())
        }) {
            tracing::warn!(
                instance = %instance,
                error = %error,
                "failed to clear the persisted stopped flag for an optimistic start"
            );
        }
        self.stopped
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(instance);
        {
            let mut gate = self
                .cluster_gate
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            gate.draining.remove(instance);
            gate.frozen.remove(instance);
            gate.unhealthy.remove(instance);
            gate.strict_blocked.remove(instance);
        }
        self.warn_on_err(
            instance,
            "resident reconcile",
            self.reconcile_instance(instance),
        )
        .await;
        self.warn_on_err(
            instance,
            "extension trigger reconcile",
            self.reconcile_extension_triggers(instance),
        )
        .await;
        tracing::warn!(
            instance = %instance,
            epoch = committed.epoch.get(),
            "optimistic local takeover started while isolated from control quorum"
        );
        true
    }

    /// Reconciles a local optimistic ownership override after quorum returns.
    async fn reconcile_optimistic_owner(
        &self,
        instance: &InstanceId,
        cluster: &Arc<ClusterNode>,
        state: &systemw_domain::ControlState,
    ) -> bool {
        let Some(override_control) = self
            .optimistic_owners
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(instance)
            .cloned()
        else {
            return false;
        };
        let committed = state.committed();
        let authority_lost =
            committed.owner != self.node_id || committed.epoch < override_control.epoch;
        if state.handoff().is_some() {
            if authority_lost {
                self.yield_optimistic_owner(instance, Some(committed), true)
                    .await;
            }
            return false;
        }
        if committed.owner == self.node_id && committed.epoch >= override_control.epoch {
            if let Err(error) = self.with_store(|store| store.commit_control(instance, committed)) {
                tracing::warn!(
                    instance = %instance,
                    error = %error,
                    "failed to reconcile the optimistic control record with the control plane"
                );
            }
            self.optimistic_owners
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(instance);
            tracing::info!(instance = %instance, "optimistic ownership reconciled with control plane");
            return true;
        }
        if committed.owner != self.node_id {
            let takeover = cluster.try_takeover(instance).await;
            return self
                .finish_optimistic_takeover(instance, &override_control, committed, takeover)
                .await;
        }
        // The control plane still names this node but at an older epoch than
        // the optimistic override: the override is not authoritative.
        self.yield_optimistic_owner(instance, Some(committed), true)
            .await;
        false
    }

    /// Periodic cluster maintenance: activation/handoff recovery, idle lease
    /// renewal, health-driven migration and failure takeover.
    ///
    /// The 500 ms quick-read timeout and the 1 s / 2 s resync backoffs below are
    /// poll/backoff details of this maintenance loop rather than deployment
    /// thresholds, so they stay literals (the daemon's tick interval that drives
    /// Removes staged handoff bundles that no longer belong to a pending
    /// handoff.
    ///
    /// Staging is not cancel-safe on its own: the leader wraps the state
    /// transfer in a hold budget, and when that expires while the target is
    /// still writing the bundle, the leader's `Discard` can arrive *before* the
    /// write finishes — so the discard is a no-op and an orphan file stays
    /// behind. Re-checking here closes that window, because a staged bundle is
    /// only useful while a handoff still points at this node.
    ///
    /// An unreadable control state keeps the file: we cannot tell whether a
    /// committed handoff still needs it, and deleting it would break
    /// activation.
    async fn reconcile_staged_bundles(&self, cluster: &Arc<systemw_cluster::ClusterNode>) {
        let Ok(entries) = std::fs::read_dir(self.data_dir.join("handoff")) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Some(instance) = path
                .file_name()
                .and_then(|name| name.to_str())
                .and_then(|name| name.strip_suffix(".bundle"))
                .and_then(|id| InstanceId::parse(id).ok())
            else {
                continue;
            };
            let keep = match tokio::time::timeout(
                Duration::from_millis(500),
                cluster.read_control_state(&instance),
            )
            .await
            {
                // No control state at all also means no pending handoff, so the
                // bundle is an orphan too.
                Ok(Ok(state)) => state
                    .as_ref()
                    .and_then(|state| state.handoff())
                    .is_some_and(|handoff| handoff.to == self.node_id),
                // Could not read the control plane: keep the file, because a
                // committed handoff may still need it for activation.
                _ => true,
            };
            if keep {
                continue;
            }
            tracing::info!(
                instance = %instance,
                path = %path.display(),
                "removing an orphaned staged handoff bundle"
            );
            let _ = std::fs::remove_file(&path);
        }
    }

    /// the loop *is* configurable, via `--tick-interval-ms`).
    pub async fn maintain_cluster(self: &Arc<Self>) {
        let Some(cluster) = self.cluster() else {
            return;
        };
        self.reconcile_staged_bundles(&cluster).await;
        let records = match self.with_store(|store| store.list_instances()) {
            Ok(records) => records,
            Err(_) => return,
        };
        let local_now = UnixMicros::new(now_micros().max(0) as u64);
        for record in records {
            let instance = record.instance_id.clone();
            let has_optimistic_override = self
                .optimistic_owners
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .contains_key(&instance);
            if has_optimistic_override {
                let quick = tokio::time::timeout(
                    Duration::from_millis(500),
                    cluster.read_control_state(&instance),
                )
                .await;
                match quick {
                    Ok(Ok(Some(state))) => {
                        if self
                            .reconcile_optimistic_owner(&instance, &cluster, &state)
                            .await
                        {
                            // Re-evaluate next tick using the authoritative state.
                        }
                    }
                    _ => {
                        self.renew_local_optimistic(&instance);
                    }
                }
                continue;
            }
            let state = if record.consistency == ConsistencyPolicy::Optimistic {
                match tokio::time::timeout(
                    Duration::from_millis(500),
                    cluster.read_control_state(&instance),
                )
                .await
                {
                    Ok(Ok(Some(state))) => state,
                    _ => {
                        let _ = self.try_optimistic_start(&instance).await;
                        continue;
                    }
                }
            } else {
                match cluster.read_control_state(&instance).await {
                    Ok(Some(state)) => state,
                    _ => continue,
                }
            };
            let committed = state.committed().clone();
            if let Some(handoff) = state.handoff() {
                if committed.owner == self.node_id {
                    if handoff.stage == systemw_domain::HandoffStage::Committed
                        && handoff.to == self.node_id
                    {
                        self.warn_on_err(
                            &instance,
                            "handoff activation recovery",
                            self.activate_local_instance(&instance, committed.clone(), true, false),
                        )
                        .await;
                    } else if handoff.stage.is_pre_commit()
                        && handoff.from == self.node_id
                        && !cluster.is_handoff_running(&instance)
                    {
                        // Source restarted while Draining/Frozen/Staged: abort
                        // using the linearizable observed view and resume.
                        if cluster.abort_handoff(&instance, &committed).await.is_ok() {
                            if handoff.to != self.node_id {
                                cluster.discard_staged_on(&handoff.to, &instance).await;
                            }
                            self.warn_on_err(
                                &instance,
                                "resume after aborted handoff",
                                self.resume_local_instance(&instance),
                            )
                            .await;
                        }
                    }
                }
                continue;
            }
            if committed.owner == self.node_id {
                // Finish an activation interrupted after the Raft Activate
                // commit (staged bundle still on disk, instance still stopped).
                let staged = staged_path(self, &instance).exists();
                let stopped_setting = self
                    .with_store(|store| store.get_setting(&stopped_setting_key(&instance)))
                    .ok()
                    .flatten()
                    .as_deref()
                    == Some("1");
                if staged && stopped_setting {
                    self.warn_on_err(
                        &instance,
                        "staged activation recovery",
                        self.activate_local_instance(&instance, committed.clone(), true, true),
                    )
                    .await;
                    continue;
                }
                // Refresh an idle owner's lease before it expires so proxy
                // requests, handoffs and strict checkpoints stay possible.
                let renew_before =
                    self.runtime
                        .config()
                        .drain_timeout
                        .as_micros()
                        .min(u128::from(cluster.lease_ttl_micros() / 2)) as u64;
                if committed.lease_until.get().saturating_sub(local_now.get()) <= renew_before {
                    let _ = cluster
                        .renew_lease(&instance, &self.node_id, committed.epoch, local_now)
                        .await;
                }
                let is_strict = record.consistency == systemw_domain::ConsistencyPolicy::Strict;
                let strict_blocked = self
                    .cluster_gate
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .strict_blocked
                    .contains(&instance);
                if is_strict && strict_blocked {
                    let should_try = {
                        let mut gate = self
                            .cluster_gate
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        match gate.strict_resync_at.get(&instance) {
                            Some(last) if last.elapsed() < Duration::from_secs(1) => false,
                            Some(_) | None => {
                                gate.strict_resync_at
                                    .insert(instance.clone(), std::time::Instant::now());
                                true
                            }
                        }
                    };
                    if should_try {
                        let snapshot = self.with_store(|store| {
                            let kv = store.load_kv(&instance)?;
                            let kv_seq = store
                                .load_kv_meta(&instance)?
                                .map(|meta| meta.kv_seq)
                                .unwrap_or(0);
                            let alarm = store.load_alarm(&instance)?;
                            Ok::<_, systemw_store::StoreError>((kv, kv_seq, alarm))
                        });
                        if let Ok((kv, kv_seq, alarm)) = snapshot {
                            let node = Arc::clone(self);
                            let cluster = Arc::clone(&cluster);
                            let task_instance = instance.clone();
                            let epoch = committed.epoch;
                            let alarm_update = Some(match alarm {
                                Some(at) => systemw_domain::AlarmUpdate::Set(at),
                                None => systemw_domain::AlarmUpdate::Clear,
                            });
                            tokio::spawn(async move {
                                if cluster
                                    .sync_full_state(
                                        &task_instance,
                                        epoch,
                                        kv_seq,
                                        &kv,
                                        alarm_update,
                                    )
                                    .await
                                    .is_ok()
                                {
                                    node.unblock_strict_failed(&task_instance).await;
                                }
                            });
                        }
                    }
                }
                if !is_strict {
                    let active_count = cluster.active_membership().map(|m| m.len()).unwrap_or(1);
                    if active_count > 1 {
                        let package_due = {
                            let mut gate = self
                                .cluster_gate
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            match gate.package_sync_at.get(&instance) {
                                Some(last) if last.elapsed() < Duration::from_secs(2) => false,
                                Some(_) | None => {
                                    gate.package_sync_at
                                        .insert(instance.clone(), std::time::Instant::now());
                                    true
                                }
                            }
                        };
                        if package_due {
                            let cluster = Arc::clone(&cluster);
                            let task_instance = instance.clone();
                            tokio::spawn(async move {
                                // Logged by `replicate_package_to_peers`; the
                                // error only matters for observability here,
                                // since this task is retried on the next tick.
                                if let Err(error) =
                                    cluster.replicate_package_to_peers(&task_instance).await
                                {
                                    tracing::debug!(
                                        instance = %task_instance,
                                        error = %error,
                                        "handoff package sync did not reach any peer"
                                    );
                                }
                            });
                        }
                        let snapshot_due = {
                            let mut gate = self
                                .cluster_gate
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            match gate.replica_sync_at.get(&instance) {
                                Some(last) if last.elapsed() < Duration::from_secs(1) => false,
                                Some(_) | None => {
                                    gate.replica_sync_at
                                        .insert(instance.clone(), std::time::Instant::now());
                                    true
                                }
                            }
                        };
                        if snapshot_due {
                            let snapshot = self.with_store(|store| {
                                let kv = store.load_kv(&instance)?;
                                let kv_seq = store
                                    .load_kv_meta(&instance)?
                                    .map(|meta| meta.kv_seq)
                                    .unwrap_or(0);
                                let alarm = store.load_alarm(&instance)?;
                                Ok::<_, systemw_store::StoreError>((kv, kv_seq, alarm))
                            });
                            if let Ok((kv, kv_seq, alarm)) = snapshot {
                                let cluster = Arc::clone(&cluster);
                                let task_instance = instance.clone();
                                let epoch = committed.epoch;
                                let alarm_update = Some(match alarm {
                                    Some(at) => systemw_domain::AlarmUpdate::Set(at),
                                    None => systemw_domain::AlarmUpdate::Clear,
                                });
                                tokio::spawn(async move {
                                    let _ = cluster
                                        .sync_full_state(
                                            &task_instance,
                                            epoch,
                                            kv_seq,
                                            &kv,
                                            alarm_update,
                                        )
                                        .await;
                                });
                            }
                        }
                    }
                }
                let resolved = match self.resolve_stored_instance(&instance) {
                    Ok(resolved) => resolved,
                    Err(_) => continue,
                };
                let unhealthy = resolved
                    .extension_contexts
                    .iter()
                    .find_map(|(extension, ctx)| {
                        let health = extension.health();
                        health.reason().map(|reason| {
                            format!(
                                "extension `{}`: {}: {}",
                                ctx.extension_id, reason.code, reason.message
                            )
                        })
                    });
                match unhealthy {
                    Some(reason) => {
                        let should_try = {
                            let mut gate = self
                                .cluster_gate
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            match gate.unhealthy_retry_at.get(&instance) {
                                Some(last) if last.elapsed() < Duration::from_secs(2) => false,
                                Some(_) | None => {
                                    gate.unhealthy_retry_at
                                        .insert(instance.clone(), std::time::Instant::now());
                                    true
                                }
                            }
                        };
                        if should_try {
                            if let Some(remaining) =
                                self.health_handoff_cooldown_remaining(&instance)
                            {
                                // The instance arrived here recently: hold it in
                                // place instead of migrating it again. Triggers
                                // stay gated while the local extension is
                                // unhealthy, exactly as when no healthy target
                                // exists; only the migration is deferred.
                                tracing::debug!(
                                    instance = %instance,
                                    reason = %reason,
                                    remaining_secs = remaining.as_secs(),
                                    "health-driven handoff suppressed by minimum residency"
                                );
                                self.block_unhealthy(&instance).await;
                            } else {
                                tracing::warn!(
                                    instance = %instance,
                                    reason = %reason,
                                    "local extension health degraded; attempting health-driven handoff"
                                );
                                match cluster.handoff(&instance, None).await {
                                    Ok(committed) => {
                                        tracing::info!(
                                            instance = %instance,
                                            owner = %committed.owner,
                                            "health-driven handoff committed"
                                        );
                                        self.cluster_gate
                                            .lock()
                                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                                            .unhealthy_retry_at
                                            .remove(&instance);
                                    }
                                    Err(error) => {
                                        tracing::warn!(
                                            instance = %instance,
                                            error = %error,
                                            "no healthy handoff target; stopping new triggers"
                                        );
                                        self.block_unhealthy(&instance).await;
                                    }
                                }
                            }
                        }
                    }
                    None => self.unblock_unhealthy(&instance).await,
                }
            } else if record.consistency != ConsistencyPolicy::Strict {
                if record.consistency == ConsistencyPolicy::Optimistic {
                    let quorum_ok = matches!(
                        tokio::time::timeout(
                            Duration::from_millis(500),
                            cluster.read_state_linearizable(&instance),
                        )
                        .await,
                        Ok(Ok(Some(_)))
                    );
                    if !quorum_ok && self.try_optimistic_start(&instance).await {
                        continue;
                    }
                }
                match cluster.try_takeover(&instance).await {
                    Ok(Some(committed)) => {
                        tracing::info!(
                            instance = %instance,
                            epoch = %committed.epoch.get(),
                            "failure takeover committed"
                        );
                    }
                    Ok(None) | Err(_) => {}
                }
            }
        }
    }

    /// Remaining minimum-residency window for `instance` when an automatic,
    /// health-driven handoff is currently suppressed (systemw.md §7.5).
    ///
    /// Returns `None` once the window has passed, dropping the expired entry so
    /// the map stays bounded by the instances this node owns.
    fn health_handoff_cooldown_remaining(
        &self,
        instance: &InstanceId,
    ) -> Option<std::time::Duration> {
        let mut gate = self
            .cluster_gate
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let deadline = *gate.health_handoff_cooldown_until.get(instance)?;
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        if remaining.is_zero() {
            gate.health_handoff_cooldown_until.remove(instance);
            return None;
        }
        Some(remaining)
    }

    async fn block_unhealthy(&self, instance: &InstanceId) {
        {
            let mut gate = self
                .cluster_gate
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            gate.unhealthy.insert(instance.clone());
        }
        self.stop_extension_triggers(instance);
        let resident = self
            .residents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(instance);
        if let Some((drain, mut task)) = resident {
            drain.store(true, std::sync::atomic::Ordering::SeqCst);
            let wait = self.runtime.config().drain_timeout + Duration::from_secs(2);
            if tokio::time::timeout(wait, &mut task).await.is_err() {
                task.abort();
            }
        }
    }

    async fn unblock_unhealthy(self: &Arc<Self>, instance: &InstanceId) {
        let removed = {
            let mut gate = self
                .cluster_gate
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            gate.unhealthy.remove(instance)
        };
        if removed {
            self.warn_on_err(
                instance,
                "resident reconcile",
                self.reconcile_instance(instance),
            )
            .await;
            self.warn_on_err(
                instance,
                "extension trigger reconcile",
                self.reconcile_extension_triggers(instance),
            )
            .await;
        }
    }

    /// Direct owner HTTP handling for a proxied request.
    pub(crate) async fn handle_proxied_http(
        &self,
        request: ProxyRequest,
    ) -> Result<ProxyResponse, String> {
        let instance_id = request.instance_id.clone();
        if request.chain.len() >= MAX_INTERNAL_HTTP_HOPS || request.chain.contains(&instance_id) {
            return Err("internal mesh routing loop or hop limit".to_owned());
        }
        let mut chain: BTreeSet<InstanceId> = request.chain.into_iter().collect();
        chain.insert(instance_id.clone());
        let http_request = HttpRequestData {
            method: request.method,
            scheme: "http".to_owned(),
            authority: instance_id.internal_host(),
            path_with_query: request.path_with_query,
            headers: request.headers,
            body: request.body,
        };
        let summary = self
            .handle_http_with_chain(&instance_id, http_request, Arc::new(chain))
            .await
            .map_err(|error| error.to_string())?;
        let response = summary
            .http_response
            .ok_or_else(|| "instance returned no HTTP response".to_owned())?;
        Ok(ProxyResponse {
            status: response.status,
            headers: response.headers,
            body: response.body,
        })
    }
}

#[async_trait]
impl NodeHost for NodeClusterHost {
    async fn export_package(&self, instance: &InstanceId) -> Result<HandoffPackage, String> {
        let node = self.upgrade()?;
        let record = node
            .with_store(|store| store.load_instance(instance))
            .map_err(|e| e.to_string())?
            .ok_or_else(|| format!("instance `{instance}` is not installed"))?;
        let revision = node
            .with_store(|store| match &record.app_revision_id {
                Some(revision_id) => store.load_app_revision(&record.app_id, revision_id),
                None => store.load_latest_app_revision(&record.app_id),
            })
            .map_err(|e| e.to_string())?
            .ok_or_else(|| format!("App revision for instance `{instance}` is missing"))?;
        let baseline = node
            .with_store(|store| store.load_instance_capabilities(instance))
            .map_err(|e| e.to_string())?
            .map(|baseline| BaselineDto {
                fingerprint: baseline.fingerprint,
                capabilities_json: baseline.capabilities_json,
                updated_at_micros: baseline.updated_at_micros,
            });
        let approvals = node
            .with_store(|store| store.load_capability_approvals(instance))
            .map_err(|e| e.to_string())?
            .into_iter()
            .map(|approval| ApprovalDto {
                app_id: approval.app_id.to_string(),
                app_revision_id: approval.app_revision_id,
                capability_fingerprint: approval.capability_fingerprint,
                approved_by: approval.approved_by,
                approved_at_micros: approval.approved_at_micros,
            })
            .collect();
        let metadata = HandoffMetadata {
            instance: InstanceDto {
                instance_id: record.instance_id.to_string(),
                app_id: record.app_id.to_string(),
                app_revision_id: record.app_revision_id.clone(),
                manifest_toml: record.manifest_toml.clone(),
                consistency: record.consistency.as_str().to_owned(),
                applied_at_micros: record.applied_at_micros,
            },
            revision: RevisionDto {
                app_id: revision.app_id.to_string(),
                revision_id: revision.revision_id.clone(),
                manifest_toml: revision.manifest_toml.clone(),
                wasm_path: revision.wasm_path.clone(),
                wasm_digest: revision.wasm_digest.clone(),
                assets_digest: revision.assets_digest.clone(),
                created_at_micros: revision.created_at_micros,
            },
            baseline,
            approvals,
        };
        let mut artifacts = Vec::new();
        let wasm_bytes = node
            .load_blob(&revision.wasm_path)
            .map_err(|e| e.to_string())?;
        artifacts.push(Artifact {
            digest: revision.wasm_digest.clone(),
            bytes: wasm_bytes,
        });
        if let Some(assets_digest) = &revision.assets_digest {
            let bytes = node.load_blob(assets_digest).map_err(|e| e.to_string())?;
            artifacts.push(Artifact {
                digest: assets_digest.clone(),
                bytes,
            });
        }
        Ok(HandoffPackage {
            metadata: bincode::serialize(&metadata).map_err(|e| e.to_string())?,
            artifacts,
        })
    }

    async fn prepare_package(
        &self,
        instance: &InstanceId,
        metadata: Vec<u8>,
        artifacts: Vec<Artifact>,
    ) -> Result<HostReadiness, String> {
        let node = self.upgrade()?;
        node.prepare_local_package(instance, metadata, artifacts)
            .await
    }

    async fn freeze_instance(
        &self,
        instance: &InstanceId,
        epoch: Epoch,
    ) -> Result<Vec<u8>, String> {
        let node = self.upgrade()?;
        node.drain_instance_for_handoff(instance).await?;
        node.freeze_local_bundle(instance, epoch).await
    }

    async fn resume_after_abort(&self, instance: &InstanceId) -> Result<(), String> {
        let node = self.upgrade()?;
        node.resume_local_instance(instance).await
    }

    async fn stage_bundle(
        &self,
        instance: &InstanceId,
        epoch: Epoch,
        bundle: Vec<u8>,
    ) -> Result<(), String> {
        let node = self.upgrade()?;
        node.stage_local_bundle(instance, epoch, bundle).await
    }

    async fn activate_instance(
        &self,
        instance: &InstanceId,
        committed: CommittedControl,
        from_handoff: bool,
    ) -> Result<(), String> {
        let node = self.upgrade()?;
        node.activate_local_instance(instance, committed, from_handoff, false)
            .await
    }

    async fn release_instance(
        &self,
        instance: &InstanceId,
        committed: CommittedControl,
    ) -> Result<(), String> {
        let node = self.upgrade()?;
        node.release_local_instance(instance, committed).await
    }

    async fn discard_staged(&self, instance: &InstanceId) -> Result<(), String> {
        let node = self.upgrade()?;
        let path = staged_path(&node, instance);
        match std::fs::remove_file(&path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(format!("remove staged bundle: {error}")),
        }
    }

    async fn probe_readiness(&self, instance: &InstanceId) -> Result<HostReadiness, String> {
        let node = self.upgrade()?;
        let resolved = match node.resolve_stored_instance(instance) {
            Ok(resolved) => resolved,
            Err(error) => return Ok(HostReadiness::Unavailable(error.to_string())),
        };
        Ok(node.check_host_readiness(&resolved).await)
    }

    async fn handle_proxy(&self, request: ProxyRequest) -> Result<ProxyResponse, String> {
        let node = self.upgrade()?;
        node.handle_proxied_http(request).await
    }

    async fn replicate_snapshot(
        &self,
        instance: &InstanceId,
        epoch: Epoch,
        kv_seq: u64,
        kv: BTreeMap<String, Vec<u8>>,
        alarm: Option<AlarmUpdate>,
    ) -> Result<(), String> {
        let node = self.upgrade()?;
        let cluster = node
            .cluster()
            .ok_or_else(|| "node is not attached to a cluster".to_owned())?;
        let state = cluster
            .read_control_state(instance)
            .await
            .map_err(|e| e.to_string())?
            .ok_or_else(|| "instance has no committed control record".to_owned())?;
        let committed = state.committed();
        if committed.epoch != epoch {
            return Err(format!(
                "snapshot epoch mismatch: committed {:?}, given {:?}",
                committed.epoch, epoch
            ));
        }
        if committed.owner == node.node_id {
            return Err("owner does not replicate to itself".to_owned());
        }
        if let Some(handoff) = state.handoff()
            && (!handoff.stage.is_pre_commit() || handoff.from != committed.owner)
        {
            return Err("instance is in handoff; snapshot replication rejected".to_owned());
        }
        let alarm_value = match alarm {
            Some(AlarmUpdate::Set(at)) => Some(at),
            Some(AlarmUpdate::Clear) | None => None,
        };
        node.with_store(|store| {
            store.install_replica_snapshot(instance, epoch, kv_seq, &kv, alarm_value)
        })
        .map_err(|e| format!("install replica snapshot: {e}"))
    }

    async fn replicate_checkpoint(
        &self,
        instance: &InstanceId,
        epoch: Epoch,
        kv_seq: u64,
        delta: KvDelta,
        alarm: Option<AlarmUpdate>,
    ) -> Result<(), String> {
        let node = self.upgrade()?;
        let cluster = node
            .cluster()
            .ok_or_else(|| "node is not attached to a cluster".to_owned())?;
        let state = cluster
            .read_control_state(instance)
            .await
            .map_err(|e| e.to_string())?
            .ok_or_else(|| "instance has no committed control record".to_owned())?;
        let committed = state.committed();
        if let Some(handoff) = state.handoff()
            && (!handoff.stage.is_pre_commit() || handoff.from != committed.owner)
        {
            return Err("instance is in handoff; replication rejected".to_owned());
        }
        if committed.epoch != epoch {
            return Err(format!(
                "replication epoch mismatch: committed {:?}, given {:?}",
                committed.epoch, epoch
            ));
        }
        if committed.owner == node.node_id {
            return Err("owner does not replicate to itself".to_owned());
        }
        node.with_store(|store| {
            store.apply_replica_checkpoint(instance, epoch, kv_seq, &delta, alarm)
        })
        .map_err(|e| format!("apply replica checkpoint: {e}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::time::Duration;
    use systemw_cluster::{ClusterConfig, ClusterNode, generate_secret_key};
    use systemw_domain::{ControlState, Epoch, InstanceId, NodeId};

    use crate::clock::now_micros;
    use crate::config::NodeConfig;
    use crate::node::Node;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn optimistic_owner_yields_when_authoritative_state_disagrees() {
        let dir = tempfile::tempdir().unwrap();
        let node_id = NodeId::new("node-a").unwrap();
        let cluster_config = ClusterConfig::new(node_id.clone(), dir.path().join("cluster"))
            .with_listen_addr("127.0.0.1:0".parse().unwrap())
            .with_secret_key(generate_secret_key())
            .with_lease_ttl_micros(30_000_000)
            .with_max_skew_micros(1_000);
        let cluster = ClusterNode::start(cluster_config).await.unwrap();
        let node = Arc::new(
            Node::open_with_control(
                NodeConfig::new(node_id.clone(), dir.path()).with_lease_ttl_micros(30_000_000),
                cluster.clone(),
            )
            .unwrap(),
        );
        node.bind_self();
        node.attach_cluster(cluster.clone());
        cluster.bootstrap().await.unwrap();
        cluster
            .wait_until_leader(Duration::from_secs(10))
            .await
            .unwrap();

        let now = UnixMicros::new(now_micros().max(0) as u64);
        let future = UnixMicros::new(now.get().saturating_add(30_000_000));
        let cases = [
            (
                "other-owner",
                CommittedControl {
                    owner: NodeId::new("node-b").unwrap(),
                    epoch: Epoch::INITIAL,
                    lease_until: future,
                },
            ),
            (
                "lower-epoch",
                CommittedControl {
                    owner: node_id.clone(),
                    epoch: Epoch::INITIAL,
                    lease_until: future,
                },
            ),
        ];
        for (name, authoritative) in cases {
            let instance = InstanceId::parse(name).unwrap();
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

            let state = ControlState::from_committed(authoritative);
            let reconciled = node
                .reconcile_optimistic_owner(&instance, &cluster, &state)
                .await;
            assert!(!reconciled, "{name}: must not claim reconciliation");
            assert!(
                node.optimistic_owners
                    .read()
                    .unwrap()
                    .get(&instance)
                    .is_none(),
                "{name}: the optimistic override must be removed"
            );
            assert!(
                node.cluster_gate.lock().unwrap().frozen.contains(&instance),
                "{name}: local execution must be fenced"
            );
            let local = node
                .with_store(|store| store.load_control(&instance))
                .unwrap()
                .unwrap();
            assert_eq!(
                local.lease_until, override_control.lease_until,
                "{name}: the stale optimistic lease must not be renewed"
            );
        }
        cluster.shutdown().await;
    }
}
