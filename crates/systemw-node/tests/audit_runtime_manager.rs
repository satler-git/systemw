//! Regression tests for runtime-manager audit findings.

use std::sync::Arc;
use std::time::Duration;

use sha2::{Digest, Sha256};
use systemw_domain::{InstanceId, NodeId};
use systemw_node::{Node, NodeConfig};
use systemw_protocol::admin::{ArtifactRef, CapabilityApproval};
use systemw_protocol::digest::{BlobId, ContentDigest, compute_revision_id};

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

fn simple_wasm() -> Option<Vec<u8>> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../fixtures/guests/simple/target/wasm32-wasip3/release/guest_simple.wasm");
    std::fs::read(path).ok()
}

fn digest_hex(bytes: &[u8]) -> ContentDigest {
    let d = Sha256::digest(bytes);
    let mut hex = String::new();
    for b in d {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{b:02x}");
    }
    ContentDigest::parse(format!("sha256:{hex}")).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stop_and_remove_work_when_the_stored_manifest_no_longer_resolves() {
    let Some(wasm) = simple_wasm() else {
        eprintln!("skipping: simple fixture wasm not built");
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let node =
        Arc::new(Node::open(NodeConfig::new(NodeId::new("node-a").unwrap(), dir.path())).unwrap());
    let digest = digest_hex(&wasm);
    node.put_blob(&digest, &wasm).unwrap();
    let wasm_ref = ArtifactRef {
        digest: digest.clone(),
        blob: BlobId::parse(digest.to_string()).unwrap(),
        size_bytes: wasm.len() as u64,
    };
    let revision_id = compute_revision_id(SIMPLE_APP, &digest, None);
    node.publish_app(SIMPLE_APP, revision_id, wasm_ref, None)
        .unwrap();
    let plan = node.plan_instance(SIMPLE_INSTANCE).unwrap();
    let approval = plan.requires_approval.then(|| CapabilityApproval {
        fingerprint: plan.capability_fingerprint.clone(),
        approved_by: "owner".to_owned(),
        approved_at_micros: 1,
    });
    node.apply_instance(SIMPLE_INSTANCE, approval)
        .await
        .unwrap();
    let id = InstanceId::parse("simple-svc").unwrap();

    // Break the stored manifest so resolving the instance fails; stop/remove
    // must only depend on the stored record.
    let mut record = node
        .with_store(|store| store.load_instance(&id))
        .unwrap()
        .unwrap();
    record.manifest_toml = "this is not a valid instance manifest [[[".to_owned();
    node.with_store(|store| store.upsert_instance(&record))
        .unwrap();
    assert!(node.resolve_stored_instance(&id).is_err());

    node.stop_instance(&id).await.unwrap();
    node.remove_instance(&id).await.unwrap();
    assert!(
        node.with_store(|store| store.load_instance(&id))
            .unwrap()
            .is_none()
    );
    tokio::time::sleep(Duration::from_millis(10)).await;
}
