//! Resident/scheduler/alarm tests and approval-enforcement regression tests.

use std::sync::Arc;
use std::time::Duration;

use chrono::{TimeZone, Utc};
use sha2::{Digest, Sha256};
use systemw_domain::{InstanceId, NodeId, TriggerName};
use systemw_node::{Node, NodeConfig, NodeError};
use systemw_protocol::admin::{ArtifactRef, CapabilityApproval};
use systemw_protocol::digest::{BlobId, ContentDigest, compute_revision_id};
use systemw_runtime::RuntimeConfig;
use systemw_store::InstanceCapabilitiesRecord;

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
id = "sched"
app = "acceptance"
consistency = "bounded-lease"

[config]
prompt_name = "tick-prompt"

[secrets]
OPENAI_API_KEY = "openai-personal"

[triggers.scheduled.kv]
cron = "* * * * *"

[triggers.scheduled.alarm]
cron = "0 0 1 1 *"

[triggers.oneshot.seed]

[triggers.http]
ingress = "none"
"#;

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

fn wasm(name: &str, file: &str) -> Option<Vec<u8>> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../fixtures/guests")
        .join(name)
        .join("target/wasm32-wasip3/release")
        .join(file);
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

fn artifact(digest: &ContentDigest, bytes: &[u8]) -> ArtifactRef {
    ArtifactRef {
        digest: digest.clone(),
        blob: BlobId::parse(digest.to_string()).unwrap(),
        size_bytes: bytes.len() as u64,
    }
}

fn open_node(dir: &std::path::Path) -> Arc<Node> {
    Arc::new(
        Node::open(
            NodeConfig::new(NodeId::new("node-a").unwrap(), dir)
                .with_runtime(RuntimeConfig::default()),
        )
        .unwrap(),
    )
}

async fn publish_and_apply(
    node: &Arc<Node>,
    app_toml: &str,
    instance_toml: &str,
    wasm: &[u8],
    secret_name: Option<&str>,
) {
    let digest = digest_hex(wasm);
    node.put_blob(&digest, wasm).unwrap();
    let wasm_ref = artifact(&digest, wasm);
    let revision_id = compute_revision_id(app_toml, &digest, None);
    node.publish_app(app_toml, revision_id, wasm_ref, None)
        .unwrap();
    let plan = node.plan_instance(instance_toml).unwrap();
    let approval = plan.requires_approval.then(|| CapabilityApproval {
        fingerprint: plan.capability_fingerprint.clone(),
        approved_by: "owner".to_owned(),
        approved_at_micros: 1,
    });
    node.apply_instance(instance_toml, approval).await.unwrap();
    if let Some(secret) = secret_name {
        node.secret_set(secret, b"node-secret-value").unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn simple_resident_runs_persists_and_stops() {
    let Some(wasm) = wasm("simple", "guest_simple.wasm") else {
        eprintln!("skipping: simple fixture wasm not built");
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let node = open_node(dir.path());
    publish_and_apply(&node, SIMPLE_APP, SIMPLE_INSTANCE, &wasm, None).await;
    let id = InstanceId::parse("simple-svc").unwrap();
    node.reconcile_instance(&id).await.unwrap();

    let mut ticks = None;
    for _ in 0..200 {
        if let Some(value) = node.kv_get(&id, "ticks").unwrap() {
            ticks = Some(value);
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(ticks.is_some(), "simple handler did not checkpoint ticks");
    // The task keeps running independently after the first checkpoint.
    node.reconcile_instance(&id).await.unwrap();
    node.stop_instance(&id).await.unwrap();
    // Stopped instances stay stopped across reconcile calls.
    node.reconcile_instance(&id).await.unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    // Re-applying clears the stopped flag and resident work resumes.
    node.apply_instance(SIMPLE_INSTANCE, None).await.unwrap();
    node.reconcile_instance(&id).await.unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    node.stop_instance(&id).await.unwrap();
    // The stopped flag is persisted: a reopened node must not restart the
    // resident task until the instance is re-applied.
    let stopped_ticks = node.kv_get(&id, "ticks").unwrap();
    drop(node);
    let node = open_node(dir.path());
    node.reconcile_instance(&id).await.unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(
        node.kv_get(&id, "ticks").unwrap(),
        stopped_ticks,
        "stopped resident must not restart after daemon reopen"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tick_runs_scheduled_cron_once_per_minute_and_fires_due_alarm() {
    let Some(wasm) = wasm("acceptance", "guest_acceptance.wasm") else {
        eprintln!("skipping: acceptance fixture wasm not built");
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let node = open_node(dir.path());
    publish_and_apply(&node, APP, INSTANCE, &wasm, Some("openai-personal")).await;
    let id = InstanceId::parse("sched").unwrap();

    // 2026-12-19 23:05:00 UTC; `* * * * *` matches, and the same minute must
    // not fire twice.
    let now_secs = Utc
        .with_ymd_and_hms(2026, 12, 19, 23, 5, 0)
        .single()
        .unwrap()
        .timestamp();
    let now_micros = now_secs * 1_000_000;
    node.tick(now_micros).await;
    let count_scheduled_logs = || {
        node.instance_logs(&id, Some(500))
            .unwrap()
            .iter()
            .filter(|log| log.message.contains("scheduled:kv"))
            .count()
    };
    let first = count_scheduled_logs();
    assert_eq!(
        first,
        1,
        "kv cron should have fired once; logs: {:?}",
        node.instance_logs(&id, Some(50))
    );
    node.tick(now_micros + 1_000_000).await;
    assert_eq!(
        count_scheduled_logs(),
        1,
        "same UTC minute must not double-fire"
    );
    node.tick(now_micros + 60_000_000).await;
    assert_eq!(count_scheduled_logs(), 2, "next minute should fire again");

    // Dynamic alarm: set a reservation via the scheduled guest branch, then
    // fire it through tick once its due time is reached.
    node.run_scheduled(&id, &TriggerName::parse("alarm").unwrap())
        .await
        .unwrap();
    assert!(node.kv_get(&id, "alarm_set").unwrap().is_some());
    let real_now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros() as i64;
    node.tick(real_now + 10_000_000).await;
    assert!(
        node.kv_get(&id, "alarm_fired").unwrap().is_some(),
        "due alarm was not fired; logs: {:?}",
        node.instance_logs(&id, Some(50))
    );
    let alarm_logs = |node: &Node| {
        node.instance_logs(&id, Some(500))
            .unwrap()
            .iter()
            .filter(|log| log.message.contains("alarm:"))
            .count()
    };
    let after_fire = alarm_logs(&node);
    assert_eq!(after_fire, 1);
    node.tick(real_now + 12_000_000).await;
    assert_eq!(alarm_logs(&node), 1, "consumed alarm must not re-fire");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn expanded_app_revision_blocks_execution_until_reapproved() {
    let Some(wasm) = wasm("acceptance", "guest_acceptance.wasm") else {
        eprintln!("skipping: acceptance fixture wasm not built");
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let node = open_node(dir.path());
    publish_and_apply(&node, APP, INSTANCE, &wasm, Some("openai-personal")).await;
    let id = InstanceId::parse("sched").unwrap();
    node.run_oneshot(&id, &TriggerName::parse("seed").unwrap())
        .await
        .unwrap();

    // Publish a follow-latest App revision that broadens http_outgoing.
    let wider_app = APP.replace(
        "http_outgoing = [\"https://api.example.test/*\"]",
        "http_outgoing = [\"https://api.example.test/*\", \"https://second.example.test/*\"]",
    );
    assert_ne!(wider_app, APP);
    let digest = digest_hex(&wasm);
    let wasm_ref = artifact(&digest, &wasm);
    let new_revision = compute_revision_id(&wider_app, &digest, None);
    node.put_blob(&digest, &wasm).unwrap();
    node.publish_app(&wider_app, new_revision, wasm_ref, None)
        .unwrap();
    let plan = node.plan_instance(INSTANCE).unwrap();
    assert!(
        plan.requires_approval,
        "expanded app must require approval: {:?}",
        plan.capability_diff
    );

    // Execution must fail closed until owner approval is recorded via apply.
    let err = node
        .run_oneshot(&id, &TriggerName::parse("seed").unwrap())
        .await
        .unwrap_err();
    assert!(matches!(err, NodeError::ApprovalRequired), "{err:?}");

    let approval = CapabilityApproval {
        fingerprint: plan.capability_fingerprint.clone(),
        approved_by: "owner".to_owned(),
        approved_at_micros: 99,
    };
    node.apply_instance(INSTANCE, Some(approval)).await.unwrap();
    node.run_oneshot(&id, &TriggerName::parse("seed").unwrap())
        .await
        .unwrap();

    // Immutable revision IDs: publishing a modified manifest under an existing
    // revision ID is rejected by the content-addressed check.
    let bad_ref = artifact(&digest, &wasm);
    let err = node
        .publish_app(
            &wider_app,
            compute_revision_id(APP, &digest, None),
            bad_ref,
            None,
        )
        .unwrap_err();
    assert!(matches!(err, NodeError::Artifact(_)), "{err:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn apply_records_an_implicit_approval_when_no_capability_is_added() {
    let Some(wasm) = wasm("acceptance", "guest_acceptance.wasm") else {
        eprintln!("skipping: acceptance fixture wasm not built");
        return;
    };
    // The same instance with a narrower HTTP allowlist: narrowing adds no
    // capability, so no owner approval is needed (systemw.md §3.5).
    const NARROW_INSTANCE: &str = r#"
[instance]
id = "sched"
app = "acceptance"
consistency = "bounded-lease"

[config]
prompt_name = "tick-prompt"

[secrets]
OPENAI_API_KEY = "openai-personal"

[capabilities]
http_outgoing = []

[triggers.scheduled.kv]
cron = "* * * * *"

[triggers.oneshot.seed]

[triggers.http]
ingress = "none"
"#;
    let dir = tempfile::tempdir().unwrap();
    let node = open_node(dir.path());
    publish_and_apply(&node, APP, INSTANCE, &wasm, Some("openai-personal")).await;
    let id = InstanceId::parse("sched").unwrap();

    let plan = node.plan_instance(NARROW_INSTANCE).unwrap();
    assert!(
        !plan.requires_approval,
        "narrowing must not require approval: {:?}",
        plan.capability_diff
    );
    node.apply_instance(NARROW_INSTANCE, None).await.unwrap();

    let approvals = node
        .with_store(|store| store.load_capability_approvals(&id))
        .unwrap();
    let baseline = node
        .with_store(|store| store.load_instance_capabilities(&id))
        .unwrap()
        .expect("apply must store a baseline");
    assert!(
        approvals.iter().any(|approval| {
            approval.approved_by == systemw_node::service::IMPLICIT_APPROVAL_APPROVER
                && approval.capability_fingerprint == baseline.fingerprint
        }),
        "implicit approval for the baseline fingerprint is missing: {approvals:?}"
    );
    // The original explicit approver for the earlier fingerprint is preserved.
    assert!(
        approvals
            .iter()
            .any(|approval| approval.approved_by == "owner"),
        "the explicit approval was erased: {approvals:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_baseline_without_a_matching_approval_row_blocks_execution() {
    let Some(wasm) = wasm("acceptance", "guest_acceptance.wasm") else {
        eprintln!("skipping: acceptance fixture wasm not built");
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let node = open_node(dir.path());
    publish_and_apply(&node, APP, INSTANCE, &wasm, Some("openai-personal")).await;
    let id = InstanceId::parse("sched").unwrap();
    node.run_oneshot(&id, &TriggerName::parse("seed").unwrap())
        .await
        .unwrap();

    // Simulate a baseline that exists without its approval record: the
    // capability JSON is unchanged (so no *new* capability needs approval) but
    // the stored fingerprint has no approval row. Execution must fail closed.
    let baseline = node
        .with_store(|store| store.load_instance_capabilities(&id))
        .unwrap()
        .expect("baseline");
    node.with_store(|store| {
        store.save_instance_capabilities_unchecked(&InstanceCapabilitiesRecord {
            instance_id: id.clone(),
            fingerprint: "sha256:0000000000000000000000000000000000000000000000000000000000000000"
                .to_owned(),
            capabilities_json: baseline.capabilities_json,
            updated_at_micros: baseline.updated_at_micros,
        })
    })
    .unwrap();

    let err = node
        .run_oneshot(&id, &TriggerName::parse("seed").unwrap())
        .await
        .unwrap_err();
    assert!(matches!(err, NodeError::ApprovalRequired), "{err:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sdk_guest_attribute_macros_and_helpers_run_through_node() {
    let Some(wasm) = wasm("sdk_demo", "guest_sdk_demo.wasm") else {
        eprintln!("skipping: sdk_demo fixture wasm not built");
        return;
    };
    const SDK_APP: &str = r#"
[app]
id = "sdk-demo"
wasm = "guest_sdk_demo.wasm"
"#;
    const SDK_INSTANCE: &str = r#"
[instance]
id = "sdk-demo"
app = "sdk-demo"

[triggers.scheduled.work]
cron = "*/5 * * * *"

[triggers.oneshot.seed]
"#;
    let dir = tempfile::tempdir().unwrap();
    let node = open_node(dir.path());
    publish_and_apply(&node, SDK_APP, SDK_INSTANCE, &wasm, None).await;
    let id = InstanceId::parse("sdk-demo").unwrap();
    node.run_oneshot(&id, &TriggerName::parse("seed").unwrap())
        .await
        .unwrap();
    let value = node.kv_get(&id, "sdk_oneshot").unwrap().unwrap();
    let value: String = serde_json::from_slice(&value).unwrap();
    assert_eq!(value, "seed");
    node.run_scheduled(&id, &TriggerName::parse("work").unwrap())
        .await
        .unwrap();
    let value = node.kv_get(&id, "sdk_scheduled").unwrap().unwrap();
    let value: String = serde_json::from_slice(&value).unwrap();
    assert_eq!(value, "work");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn simple_resident_lease_is_continuously_renewed() {
    let Some(wasm) = wasm("simple", "guest_simple.wasm") else {
        eprintln!("skipping: simple fixture wasm not built");
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let node = Arc::new(
        Node::open(
            NodeConfig::new(NodeId::new("node-a").unwrap(), dir.path())
                .with_lease_ttl_micros(250_000)
                .with_runtime(RuntimeConfig::default()),
        )
        .unwrap(),
    );
    publish_and_apply(&node, SIMPLE_APP, SIMPLE_INSTANCE, &wasm, None).await;
    let id = InstanceId::parse("simple-svc").unwrap();
    node.reconcile_instance(&id).await.unwrap();
    let first = loop {
        if let Some(value) = node.kv_get(&id, "ticks").unwrap() {
            break value;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    // Well past several 250 ms lease TTLs: checkpoints must keep succeeding.
    tokio::time::sleep(Duration::from_millis(700)).await;
    let second = node.kv_get(&id, "ticks").unwrap().unwrap();
    assert!(
        second != first,
        "resident stopped checkpointing after lease TTL: {first:?} == {second:?}"
    );
    node.stop_instance(&id).await.unwrap();
    let logs = node.instance_logs(&id, Some(500)).unwrap();
    assert!(
        !logs
            .iter()
            .any(|log| log.level == "error" && log.message.contains("simple resident stopped")),
        "resident failed due to lease expiry: {:?}",
        logs.iter()
            .filter(|l| l.level == "error")
            .collect::<Vec<_>>()
    );
}
