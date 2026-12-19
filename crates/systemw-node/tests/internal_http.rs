//! Local internal mesh routing (`http://<instance>.systemw.internal/...`).

use std::sync::Arc;

use sha2::{Digest, Sha256};
use systemw_domain::{InstanceId, NodeId, TriggerName};
use systemw_node::{Node, NodeConfig};
use systemw_protocol::admin::{ArtifactRef, CapabilityApproval};
use systemw_protocol::digest::{BlobId, ContentDigest, compute_revision_id};
use systemw_runtime::RuntimeConfig;

const APP: &str = r#"
[app]
id = "internal-app"
wasm = "guest_acceptance.wasm"

[capabilities]
http_outgoing = ["http://llm-gateway.systemw.internal/*"]
"#;

const TARGET: &str = r#"
[instance]
id = "llm-gateway"
app = "internal-app"

[triggers.http]
ingress = "none"
"#;

const CALLER: &str = r#"
[instance]
id = "caller"
app = "internal-app"

[triggers.oneshot.internal-http]

[triggers.http]
ingress = "none"
"#;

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

async fn apply(node: &Arc<Node>, manifest: &str) {
    let plan = node.plan_instance(manifest).unwrap();
    let approval = plan.requires_approval.then(|| CapabilityApproval {
        fingerprint: plan.capability_fingerprint.clone(),
        approved_by: "owner".to_owned(),
        approved_at_micros: 1,
    });
    node.apply_instance(manifest, approval).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn internal_http_routes_to_local_instance_and_audits_event() {
    let wasm_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(
        "../../fixtures/guests/acceptance/target/wasm32-wasip3/release/guest_acceptance.wasm",
    );
    let Ok(wasm) = std::fs::read(wasm_path) else {
        eprintln!("skipping: acceptance fixture wasm not built");
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let node = Arc::new(
        Node::open(
            NodeConfig::new(NodeId::new("node-a").unwrap(), dir.path())
                .with_runtime(RuntimeConfig::default()),
        )
        .unwrap(),
    );
    node.bind_self();

    let digest = digest_hex(&wasm);
    node.put_blob(&digest, &wasm).unwrap();
    let revision_id = compute_revision_id(APP, &digest, None);
    node.publish_app(APP, revision_id, artifact(&digest, &wasm), None)
        .unwrap();
    apply(&node, TARGET).await;
    apply(&node, CALLER).await;

    let caller = InstanceId::parse("caller").unwrap();
    let target = InstanceId::parse("llm-gateway").unwrap();
    let summary = node
        .run_oneshot(&caller, &TriggerName::parse("internal-http").unwrap())
        .await
        .unwrap();
    let status = node
        .kv_get(&caller, "internal_status")
        .unwrap()
        .unwrap_or_default();
    assert!(
        String::from_utf8_lossy(&status).starts_with("200:"),
        "{}",
        String::from_utf8_lossy(&status)
    );
    assert_eq!(
        node.kv_get(&target, "http_last_path").unwrap().as_deref(),
        Some(b"/v1/route?x=1".as_slice())
    );
    assert_eq!(
        node.kv_get(&target, "http_hits").unwrap().as_deref(),
        Some(b"1".as_slice())
    );
    let event = summary
        .http_events
        .iter()
        .find(|event| event.url.contains("llm-gateway.systemw.internal"))
        .expect("internal HTTP event");
    assert!(event.allowed);
    assert_eq!(event.status, Some(200));
}
