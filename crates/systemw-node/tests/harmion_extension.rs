//! Node-level integration for an optional extension providing
//! `harmion:content` and a host-managed subscribe trigger source.
//!
//! This exercises the runtime's Harmion host bindings, which are compiled only
//! under `systemw-runtime/ext-harmion`. The node crate forwards that as its own
//! `ext-harmion` feature, and it is *not* a default: the bindings are what makes
//! the core runtime depend on a concrete external system. Run this suite with
//! `cargo test -p systemw-node --features ext-harmion`, or as part of
//! `cargo test --workspace` (which unifies features and enables it through
//! `systemwd`'s default `ext-harmion`). Without the feature the guest cannot be
//! instantiated at all, so the suite is skipped rather than failing.
#![cfg(feature = "ext-harmion")]

use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use async_trait::async_trait;
use sha2::{Digest, Sha256};
use systemw_cluster::{HostReadiness, NodeHost};
use systemw_domain::{ExtId, InstanceId, NodeId, TriggerName};
use systemw_node::cluster_handler::NodeClusterHost;
use systemw_node::{Node, NodeConfig, NodeError};
use systemw_protocol::admin::{ArtifactRef, CapabilityApproval};
use systemw_protocol::digest::{BlobId, ContentDigest, compute_revision_id};
use systemw_runtime::{
    CapabilityRegistry, ContentBatchOperation, ContentBatchResult, ContentConflictView,
    ContentError, ContentProvider, ContentQueryPage, ContentReadView, ContentSaveCommand,
    ContentSaveResult, ContentSearchPage, Extension, ExtensionContext, ExtensionError,
    HealthStatus, SubscribeEvent, TriggerEvent, TriggerSource,
};

const APP: &str = r#"
[app]
id = "harmion-app"
wasm = "guest_harmion.wasm"
"#;

const INSTANCE: &str = r#"
[instance]
id = "harmion-inst"
app = "harmion-app"
consistency = "bounded-lease"

[ext.harmion]
read_kinds = ["mote"]

[ext.harmion.subscribe]
condition_json = '{"type":"kind","name":"mote"}'

[triggers.oneshot.fetch]
"#;

#[derive(Default)]
struct FakeProvider {
    calls: Mutex<Vec<String>>,
}

fn fake_view() -> ContentReadView {
    ContentReadView {
        id: vec![0x22; 32],
        body: "node-body".to_owned(),
        attributes: Vec::new(),
        kinds: vec!["mote".to_owned()],
        edit_token: Vec::new(),
        created_at: 10,
        updated_at: 20,
        body_update_id: Some(vec![0x33; 32]),
        conflicts: Vec::new(),
        deletion_conflict: false,
    }
}

#[async_trait]
impl ContentProvider for FakeProvider {
    async fn get(&self, id: Vec<u8>, edit_tokens: bool) -> Result<ContentReadView, ContentError> {
        self.calls
            .lock()
            .unwrap()
            .push(format!("get:{}:{edit_tokens}", id.len()));
        Ok(fake_view())
    }

    async fn query(
        &self,
        _condition_json: String,
        _limit: u32,
        _edit_tokens: bool,
    ) -> Result<ContentQueryPage, ContentError> {
        Err(ContentError::Unavailable)
    }

    async fn query_next(
        &self,
        _cursor: Vec<u8>,
        _limit: u32,
        _edit_tokens: bool,
    ) -> Result<ContentQueryPage, ContentError> {
        Err(ContentError::Unavailable)
    }

    async fn search(
        &self,
        _text: String,
        _fields: Option<Vec<systemw_runtime::ContentField>>,
        _condition_json: String,
        _limit: u32,
    ) -> Result<ContentSearchPage, ContentError> {
        Err(ContentError::Unavailable)
    }

    async fn search_next(
        &self,
        _cursor: Vec<u8>,
        _limit: u32,
    ) -> Result<ContentSearchPage, ContentError> {
        Err(ContentError::Unavailable)
    }

    async fn save(
        &self,
        _request_id: Vec<u8>,
        _content_id: Vec<u8>,
        _command: ContentSaveCommand,
    ) -> Result<ContentSaveResult, ContentError> {
        Err(ContentError::Unavailable)
    }

    async fn save_batch(
        &self,
        _request_id: Vec<u8>,
        _operations: Vec<ContentBatchOperation>,
    ) -> Result<ContentBatchResult, ContentError> {
        Err(ContentError::Unavailable)
    }

    async fn get_conflicts(
        &self,
        _id: Vec<u8>,
        _edit_tokens: bool,
    ) -> Result<ContentConflictView, ContentError> {
        Err(ContentError::Unavailable)
    }

    async fn original_prepare(
        &self,
        _content_id: Vec<u8>,
        _file_name: String,
        _media_type: String,
        _bytes: Vec<u8>,
    ) -> Result<Vec<u8>, ContentError> {
        Err(ContentError::Unavailable)
    }

    async fn original_commit(
        &self,
        _request_id: Vec<u8>,
        _content_id: Vec<u8>,
        _descriptors: Vec<Vec<u8>>,
        _command: ContentSaveCommand,
    ) -> Result<ContentSaveResult, ContentError> {
        Err(ContentError::Unavailable)
    }

    async fn original_open(&self, _content_id: Vec<u8>) -> Result<Vec<u8>, ContentError> {
        Err(ContentError::Unavailable)
    }
}

struct OneEventSource(Option<SubscribeEvent>);

#[async_trait]
impl TriggerSource for OneEventSource {
    fn name(&self) -> &str {
        "fake-subscribe"
    }

    async fn next_event(&mut self) -> Option<TriggerEvent> {
        self.0.take().map(TriggerEvent::Subscribe)
    }
}

struct FakeExtension {
    id: ExtId,
    provider: Arc<FakeProvider>,
    health: RwLock<HealthStatus>,
}

#[async_trait]
impl Extension for FakeExtension {
    fn id(&self) -> &ExtId {
        &self.id
    }

    fn wit_imports(&self) -> Vec<String> {
        vec!["harmion:content/content@0.1.0".to_owned()]
    }

    fn wit_exports(&self) -> Vec<String> {
        vec!["harmion:subscribe/trigger@0.1.0".to_owned()]
    }

    fn register_capabilities(
        &self,
        _ctx: &ExtensionContext,
        registry: &mut dyn CapabilityRegistry,
    ) -> Result<(), ExtensionError> {
        registry.register_content_provider(self.provider.clone());
        Ok(())
    }

    fn trigger_sources(
        &self,
        ctx: &ExtensionContext,
    ) -> Result<Vec<Box<dyn TriggerSource>>, ExtensionError> {
        if ctx
            .config
            .as_ref()
            .is_some_and(|config| config.as_str().contains("subscribe"))
        {
            Ok(vec![Box::new(OneEventSource(Some(SubscribeEvent {
                snapshot: true,
                snapshot_end: false,
                reset: false,
                sequence: 0,
                cursor: vec![0x01; 32],
                upserts: vec![fake_view()],
                removes: Vec::new(),
            })))])
        } else {
            Ok(Vec::new())
        }
    }

    fn health(&self) -> HealthStatus {
        self.health
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

fn digest_hex(bytes: &[u8]) -> ContentDigest {
    let digest = Sha256::digest(bytes);
    let mut hex = String::with_capacity(64);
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unhealthy_extension_rejects_placement_and_ready_extension_runs_triggers() {
    let wasm_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(
        "../../fixtures/guests/harmion_fixture/target/wasm32-wasip3/release/guest_harmion.wasm",
    );
    let Ok(wasm) = std::fs::read(wasm_path) else {
        eprintln!("skipping: harmion fixture wasm not built");
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let node =
        Arc::new(Node::open(NodeConfig::new(NodeId::new("node-a").unwrap(), dir.path())).unwrap());
    let provider = Arc::new(FakeProvider::default());
    let extension = Arc::new(FakeExtension {
        id: ExtId::parse("harmion").unwrap(),
        provider: Arc::clone(&provider),
        health: RwLock::new(HealthStatus::unavailable(
            "reauth_required",
            "test node has no Harmion credential",
        )),
    });
    node.register_extension(extension.clone());

    let digest = digest_hex(&wasm);
    node.put_blob(&digest, &wasm).unwrap();
    let revision_id = compute_revision_id(APP, &digest, None);
    node.publish_app(APP, revision_id, artifact(&digest, &wasm), None)
        .unwrap();
    let plan = node.plan_instance(INSTANCE).unwrap();
    assert!(plan.requires_approval);
    let approval = CapabilityApproval {
        fingerprint: plan.capability_fingerprint.clone(),
        approved_by: "owner".to_owned(),
        approved_at_micros: 1,
    };

    let error = node
        .apply_instance(INSTANCE, Some(approval.clone()))
        .await
        .unwrap_err();
    assert!(
        matches!(&error, NodeError::ExtensionUnavailable { extension, .. } if extension == "harmion"),
        "{error:?}"
    );
    assert!(error.to_string().contains("reauth_required"), "{error}");

    *extension.health.write().unwrap() = HealthStatus::Ready;
    node.apply_instance(INSTANCE, Some(approval)).await.unwrap();
    let id = InstanceId::parse("harmion-inst").unwrap();

    node.run_oneshot(&id, &TriggerName::parse("fetch").unwrap())
        .await
        .unwrap();
    assert_eq!(
        node.kv_get(&id, "body").unwrap().as_deref(),
        Some(b"node-body".as_slice())
    );
    assert_eq!(
        provider.calls.lock().unwrap().as_slice(),
        ["get:32:true".to_owned()]
    );

    node.reconcile_extension_triggers(&id).await.unwrap();
    let mut processed = None;
    for _ in 0..200 {
        if let Some(value) = node.kv_get(&id, "sub_processed").unwrap() {
            processed = Some(value);
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(processed.as_deref(), Some(b"1".as_slice()));
    assert_eq!(
        node.kv_get(&id, "sub_snapshot_events").unwrap().as_deref(),
        Some(b"1".as_slice())
    );
    assert_eq!(
        node.kv_get(&id, "sub_first_body").unwrap().as_deref(),
        Some(b"node-body".as_slice())
    );
    node.stop_extension_triggers(&id);

    // The placement gate that handoff target selection and takeover use is
    // `probe_readiness`. A healthy extension makes this node eligible; an
    // unhealthy one must make it ineligible, so an instance is never migrated
    // onto a node whose extension cannot serve it.
    let host = NodeClusterHost::new(Arc::downgrade(&node));
    assert!(
        matches!(
            host.probe_readiness(&id).await.unwrap(),
            HostReadiness::Ready
        ),
        "a node with a healthy extension must be a placement candidate"
    );
    *extension.health.write().unwrap() = HealthStatus::unavailable(
        "reauth_required",
        "the Harmion credential expired while the instance was running",
    );
    match host.probe_readiness(&id).await.unwrap() {
        HostReadiness::Unavailable(reason) => assert!(
            reason.contains("harmion") && reason.contains("reauth_required"),
            "the reason must name the unhealthy extension, got: {reason}"
        ),
        HostReadiness::Ready => panic!("an unhealthy extension must not be a placement candidate"),
    }
    *extension.health.write().unwrap() = HealthStatus::Ready;
}
