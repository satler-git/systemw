//! Node vertical-slice tests using the prebuilt acceptance guest fixture.

use sha2::{Digest, Sha256};
use systemw_domain::{InstanceId, NodeId, TriggerName};
use systemw_node::{Node, NodeConfig, NodeError};
use systemw_protocol::admin::{ADMIN_PROTOCOL_VERSION, ArtifactRef, CapabilityApproval};
use systemw_protocol::digest::{BlobId, ContentDigest, compute_revision_id};
use systemw_runtime::{HttpRequestData, RuntimeConfig};

const APP: &str = r#"
[app]
id = "acceptance"
wasm = "guest_acceptance.wasm"

[config]
required = ["prompt_name"]

[capabilities]
http_outgoing = ["https://api.example.test/*"]
secrets = ["OPENAI_API_KEY"]

[[capabilities.secret_headers]]
secret = "OPENAI_API_KEY"
header = "Authorization"
template = "Bearer {secret}"
hosts = ["api.example.test"]
"#;

const INSTANCE: &str = r#"
[instance]
id = "demo"
app = "acceptance"
consistency = "bounded-lease"

[config]
prompt_name = "fixture-prompt"

[secrets]
OPENAI_API_KEY = "openai-personal"

[triggers.scheduled.kv]
cron = "* * * * *"

[triggers.scheduled.poll]
cron = "*/5 * * * *"

[triggers.scheduled.rollback]
cron = "0 * * * *"

[triggers.scheduled.panic]
cron = "0 0 * * *"

[triggers.scheduled.http-blocked]
cron = "0 0 * * *"

[triggers.oneshot.seed]

[triggers.http]
ingress = "none"
"#;

fn fixture() -> Option<Vec<u8>> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(
        "../../fixtures/guests/acceptance/target/wasm32-wasip3/release/guest_acceptance.wasm",
    );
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

fn artifact(bytes: &[u8]) -> (ContentDigest, ArtifactRef) {
    let digest = digest_hex(bytes);
    let blob = BlobId::parse(digest.to_string()).unwrap();
    let artifact = ArtifactRef {
        digest: digest.clone(),
        blob,
        size_bytes: bytes.len() as u64,
    };
    (digest, artifact)
}

fn open_node(dir: &std::path::Path) -> Node {
    let config =
        NodeConfig::new(NodeId::new("node-a").unwrap(), dir).with_runtime(RuntimeConfig::default());
    Node::open(config).unwrap()
}

async fn publish_and_apply(node: &Node, wasm: &[u8]) {
    let digest = digest_hex(wasm);
    node.put_blob(&digest, wasm).unwrap();
    let (_, wasm_ref) = artifact(wasm);
    let revision_id = compute_revision_id(APP, &digest, None);
    node.publish_app(APP, revision_id, wasm_ref, None).unwrap();
    let plan = node.plan_instance(INSTANCE).unwrap();
    assert_eq!(plan.instance_id, InstanceId::parse("demo").unwrap());
    assert!(
        plan.requires_approval,
        "first apply with capabilities needs approval: {:?}",
        plan.capability_diff
    );
    let approval = CapabilityApproval {
        fingerprint: plan.capability_fingerprint.clone(),
        approved_by: "owner".to_owned(),
        approved_at_micros: 1234,
    };
    let applied = node.apply_instance(INSTANCE, Some(approval)).await.unwrap();
    assert_eq!(applied.capability_fingerprint, plan.capability_fingerprint);
    // Same capabilities need no re-approval.
    let narrow_plan = node.plan_instance(INSTANCE).unwrap();
    assert!(
        !narrow_plan.requires_approval,
        "{:?}",
        narrow_plan.capability_diff
    );
    // Register the node-local secret referenced by the injection rule.
    node.secret_set("openai-personal", b"runtime-secret")
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn node_vertical_slice_publish_plan_apply_run_and_checkpoint() {
    let Some(wasm) = fixture() else {
        eprintln!("skipping: acceptance fixture wasm not built");
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let node = open_node(dir.path());
    assert_eq!(node.status().protocol_version, ADMIN_PROTOCOL_VERSION);
    publish_and_apply(&node, &wasm).await;

    // The baseline was saved by the previous apply, so re-applying the same
    // manifest needs no new approval.
    node.apply_instance(INSTANCE, None).await.unwrap();

    // Run the configured oneshot and verify checkpointed KV survives.
    let instance = InstanceId::parse("demo").unwrap();
    let summary = node
        .run_oneshot(&instance, &TriggerName::parse("seed").unwrap())
        .await
        .unwrap();
    assert!(summary.checkpoints >= 1);
    assert_eq!(
        node.kv_get(&instance, "seed_prompt").unwrap().as_deref(),
        Some(b"fixture-prompt".as_slice())
    );
    assert_eq!(
        node.kv_get(&instance, "seed_count").unwrap().as_deref(),
        Some(b"1".as_slice())
    );
    // Second run increments using committed state reloaded from the store.
    node.run_oneshot(&instance, &TriggerName::parse("seed").unwrap())
        .await
        .unwrap();
    assert_eq!(
        node.kv_get(&instance, "seed_count").unwrap().as_deref(),
        Some(b"2".as_slice())
    );

    // Scheduled trigger explicit checkpoint + automatic end-of-run checkpoint.
    node.run_scheduled(&instance, &TriggerName::parse("kv").unwrap())
        .await
        .unwrap();
    assert_eq!(
        node.kv_get(&instance, "counter").unwrap().as_deref(),
        Some(b"1".as_slice())
    );
    assert_eq!(
        node.kv_get(&instance, "after_checkpoint")
            .unwrap()
            .as_deref(),
        Some(b"2".as_slice())
    );
    node.run_scheduled(&instance, &TriggerName::parse("poll").unwrap())
        .await
        .unwrap();
    assert_eq!(
        node.kv_get(&instance, "schedule_prompt")
            .unwrap()
            .as_deref(),
        Some(b"fixture-prompt".as_slice())
    );

    // Rollback trigger.
    node.run_scheduled(&instance, &TriggerName::parse("rollback").unwrap())
        .await
        .unwrap();
    assert!(node.kv_get(&instance, "discard").unwrap().is_none());
    assert_eq!(
        node.kv_get(&instance, "kept").unwrap().as_deref(),
        Some(b"ok".as_slice())
    );

    // Trap keeps the store clean and records an error log.
    let err = node
        .run_scheduled(&instance, &TriggerName::parse("panic").unwrap())
        .await
        .unwrap_err();
    assert!(matches!(err, NodeError::TriggerFailed(_)), "{err:?}");
    assert!(node.kv_get(&instance, "uncommitted").unwrap().is_none());
    let logs = node.instance_logs(&instance, Some(50)).unwrap();
    assert!(
        logs.iter()
            .any(|l| l.level == "error" && l.message.contains("trigger failed"))
    );

    // Outgoing HTTP denial through the real store-backed node policy.
    node.run_scheduled(&instance, &TriggerName::parse("http-blocked").unwrap())
        .await
        .unwrap();
    let blocked = node
        .kv_get(&instance, "http-blocked")
        .unwrap()
        .unwrap_or_default();
    let text = String::from_utf8_lossy(&blocked);
    assert!(
        text.contains("HttpRequestDenied") || text.contains("http-request-denied"),
        "{text}"
    );
    let logs = node.instance_logs(&instance, Some(50)).unwrap();
    assert!(
        logs.iter()
            .any(|l| l.message.contains("blocked.example.test") && l.message.contains("denied"))
    );

    // Incoming HTTP handler through node orchestration + auto checkpoint.
    let summary = node
        .handle_http(
            &instance,
            HttpRequestData {
                method: "GET".to_owned(),
                scheme: "http".to_owned(),
                authority: "demo.localhost:8080".to_owned(),
                path_with_query: "/node/path?q=1".to_owned(),
                headers: Vec::new(),
                body: Vec::new(),
            },
        )
        .await
        .unwrap();
    let response = summary.http_response.unwrap();
    assert_eq!(response.status, 200);
    assert_eq!(
        node.kv_get(&instance, "http_last_path").unwrap().as_deref(),
        Some(b"/node/path?q=1".as_slice())
    );
    assert_eq!(
        node.kv_get(&instance, "http_hits").unwrap().as_deref(),
        Some(b"1".as_slice())
    );

    // KV listing pagination and logs are readable through node APIs.
    let (keys, _) = node.kv_list_keys(&instance, None, Some(2)).unwrap();
    assert_eq!(keys.len(), 2);
    assert!(!node.instance_logs(&instance, None).unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn approval_and_secret_store_are_enforced() {
    let Some(wasm) = fixture() else {
        eprintln!("skipping: acceptance fixture wasm not built");
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let node = open_node(dir.path());
    let digest = digest_hex(&wasm);
    node.put_blob(&digest, &wasm).unwrap();
    let (_, wasm_ref) = artifact(&wasm);
    let revision_id = compute_revision_id(APP, &digest, None);
    node.publish_app(APP, revision_id, wasm_ref, None).unwrap();
    let plan = node.plan_instance(INSTANCE).unwrap();
    assert!(plan.requires_approval);
    assert!(matches!(
        node.apply_instance(INSTANCE, None).await,
        Err(NodeError::ApprovalRequired)
    ));
    let wrong = CapabilityApproval {
        fingerprint: digest_hex(b"wrong"),
        approved_by: "owner".to_owned(),
        approved_at_micros: 1,
    };
    assert!(matches!(
        node.apply_instance(INSTANCE, Some(wrong)).await,
        Err(NodeError::FingerprintMismatch)
    ));
    let missing_approver = CapabilityApproval {
        fingerprint: plan.capability_fingerprint.clone(),
        approved_by: " ".to_owned(),
        approved_at_micros: 1,
    };
    assert!(matches!(
        node.apply_instance(INSTANCE, Some(missing_approver)).await,
        Err(NodeError::InvalidApproval(_))
    ));

    // Secret Store: encrypted at rest, rejected CR/LF/NUL, absent after rm.
    node.secret_set("openai-personal", b"super-secret-value")
        .unwrap();
    assert_eq!(
        node.secret_list().unwrap(),
        vec!["openai-personal".to_owned()]
    );
    let db_bytes = std::fs::read(dir.path().join("systemw.sqlite3")).unwrap();
    assert!(!String::from_utf8_lossy(&db_bytes).contains("super-secret-value"));
    assert!(node.secret_set("bad", b"line\nbreak").is_err());
    node.secret_remove("openai-personal").unwrap();
    assert!(node.secret_list().unwrap().is_empty());

    // Publish rejects artifacts whose bytes don't match the declared digest.
    let other = b"not wasm";
    let other_digest = digest_hex(other);
    assert!(node.put_blob(&digest, other).is_err());
    assert!(node.load_blob(&other_digest.to_string()).is_err());
}

/// Removing an instance has to leave nothing node-local behind, and has to
/// refuse while the instance is running: deleting the rows under a live guest
/// would break the single-execution guarantee.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn removing_an_instance_purges_its_node_local_state() {
    let Some(wasm) = fixture() else {
        eprintln!("skipping: acceptance fixture wasm not built");
        return;
    };
    let dir = tempfile::tempdir().unwrap().keep();
    let node = Node::open(NodeConfig::new(NodeId::new("node-a").unwrap(), &dir)).unwrap();
    publish_and_apply(&node, &wasm).await;
    let instance = InstanceId::parse("demo").unwrap();
    let seed = TriggerName::parse("seed").unwrap();
    node.run_oneshot(&instance, &seed).await.unwrap();

    // Running: refuse, and leave everything in place.
    let error = node.remove_instance(&instance).await.unwrap_err();
    assert!(matches!(error, NodeError::Conflict(_)), "{error:?}");
    assert!(
        node.with_store(|store| store.load_instance(&instance))
            .unwrap()
            .is_some()
    );

    node.stop_instance(&instance).await.unwrap();
    node.remove_instance(&instance).await.unwrap();

    // Every node-local trace is gone, so a re-apply of the same id cannot
    // resurrect the previous run's state.
    assert!(
        node.with_store(|store| store.load_instance(&instance))
            .unwrap()
            .is_none()
    );
    assert!(
        node.with_store(|store| store.load_kv(&instance))
            .unwrap()
            .is_empty()
    );
    assert!(
        node.with_store(|store| store.load_kv_meta(&instance))
            .unwrap()
            .is_none()
    );
    assert!(
        node.with_store(|store| store.load_capability_approvals(&instance))
            .unwrap()
            .is_empty()
    );
    assert!(
        node.with_store(|store| store.load_instance_capabilities(&instance))
            .unwrap()
            .is_none()
    );
    assert!(node.instance_logs(&instance, Some(10)).unwrap().is_empty());
    // The stopped flag goes too: leaving it would make the next apply of this
    // id start out stopped.
    assert_eq!(
        node.with_store(|store| store.get_setting("instance.stopped.demo"))
            .unwrap(),
        None
    );

    // Committed ownership is not the node's to delete, and a second remove
    // reports that there is nothing left.
    assert!(matches!(
        node.remove_instance(&instance).await.unwrap_err(),
        NodeError::NotFound(_)
    ));
}
