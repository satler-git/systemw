//! Phase 3 integration: Node + Cluster handoff, state transfer, strict
//! replication and health-driven migration.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use sha2::{Digest, Sha256};
use systemw_cluster::{
    ClusterConfig, ClusterNode, ControlPlane, endpoint_id_from_secret, generate_secret_key,
};
use systemw_domain::{InstanceId, NodeId, TriggerName};
use systemw_node::cluster_handler::NodeClusterHost;
use systemw_node::{Node, NodeConfig};
use systemw_protocol::admin::{ArtifactRef, CapabilityApproval};
use systemw_protocol::digest::{BlobId, ContentDigest, compute_revision_id};
use systemw_runtime::extension::ExtensionError;
use systemw_runtime::{Extension, ExtensionContext, HealthStatus};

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
consistency = "strict"

[config]
prompt_name = "cluster-prompt"

[secrets]
OPENAI_API_KEY = "openai-personal"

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
    let digest = Sha256::digest(bytes);
    let mut hex = String::new();
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    ContentDigest::parse(format!("sha256:{hex}")).unwrap()
}

async fn start_node(
    name: &str,
    secret: [u8; 32],
    peer: Option<(NodeId, String, Vec<String>)>,
) -> (Arc<Node>, Arc<ClusterNode>) {
    let dir = tempfile::tempdir().unwrap().keep();
    let node_id = NodeId::new(name).unwrap();
    let mut cluster_config = ClusterConfig::new(node_id.clone(), dir.join("cluster"))
        .with_listen_addr("127.0.0.1:0".parse().unwrap())
        .with_secret_key(secret)
        .with_lease_ttl_micros(30_000_000)
        .with_max_skew_micros(1_000);
    if let Some((peer_node, peer_endpoint, peer_addrs)) = peer {
        cluster_config = cluster_config.with_peer(systemw_cluster::PeerConfig {
            node_id: peer_node,
            endpoint_id: peer_endpoint,
            direct_addrs: peer_addrs,
        });
    }
    let cluster = ClusterNode::start(cluster_config).await.unwrap();
    let node = Arc::new(
        Node::open_with_control(
            NodeConfig::new(node_id, &dir).with_lease_ttl_micros(30_000_000),
            cluster.clone(),
        )
        .unwrap(),
    );
    node.bind_self();
    node.attach_cluster(cluster.clone());
    cluster.attach_host(Arc::new(NodeClusterHost::new(Arc::downgrade(&node))));
    (node, cluster)
}

/// Deadline for "eventually consistent" assertions.
///
/// Non-strict replication is best-effort: the contract is eventual convergence,
/// not a latency bound. A loaded host can stretch the Iroh blob transfer plus
/// Raft catch-up well past a tight bound (observed: one run took 6x the time of
/// another), so this is generous and overridable in CI.
fn convergence_deadline() -> Duration {
    std::env::var("SYSTEMW_TEST_CONVERGENCE_SECS")
        .ok()
        .and_then(|value| value.parse().ok())
        .map(Duration::from_secs)
        .unwrap_or(Duration::from_secs(120))
}

async fn wait_until<F: Fn() -> bool>(what: &str, condition: F) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        if condition() {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn artifact(digest: &ContentDigest, bytes: &[u8]) -> ArtifactRef {
    ArtifactRef {
        digest: digest.clone(),
        blob: BlobId::parse(digest.to_string()).unwrap(),
        size_bytes: bytes.len() as u64,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_node_node_handoff_and_strict_replication() {
    let Some(wasm) = fixture() else {
        eprintln!("skipping: acceptance fixture wasm not built");
        return;
    };
    let secret_a = generate_secret_key();
    let secret_b = generate_secret_key();
    let endpoint_a = endpoint_id_from_secret(&secret_a);
    let endpoint_b = endpoint_id_from_secret(&secret_b);
    let node_a_id = NodeId::new("node-a").unwrap();
    let node_b_id = NodeId::new("node-b").unwrap();

    let (node_a, cluster_a) = start_node("node-a", secret_a, None).await;
    let (node_b, cluster_b) = start_node("node-b", secret_b, None).await;
    let a_addrs = cluster_a.direct_addrs();
    let b_addrs = cluster_b.direct_addrs();
    cluster_a
        .register_peer(&node_b_id, &endpoint_b, &b_addrs)
        .unwrap();
    cluster_b
        .register_peer(&node_a_id, &endpoint_a, &a_addrs)
        .unwrap();

    cluster_a.bootstrap().await.unwrap();
    cluster_a
        .wait_until_leader(Duration::from_secs(10))
        .await
        .unwrap();
    // B joins through the leader RPC (leader already knows B's endpoint).
    cluster_b.join(&node_a_id).await.unwrap();
    wait_until("two-node membership", || {
        cluster_b
            .active_membership()
            .map(|members| members.len() == 2)
            .unwrap_or(false)
    })
    .await;

    // Publish and apply on A (owner), and provision the node-local secret on
    // both nodes before handoff Prepare.
    let digest = digest_hex(&wasm);
    node_a.put_blob(&digest, &wasm).unwrap();
    let wasm_ref = artifact(&digest, &wasm);
    let revision_id = compute_revision_id(APP, &digest, None);
    node_a
        .publish_app(APP, revision_id, wasm_ref, None)
        .unwrap();
    let plan = node_a.plan_instance(INSTANCE).unwrap();
    let approval = CapabilityApproval {
        fingerprint: plan.capability_fingerprint.clone(),
        approved_by: "owner".to_owned(),
        approved_at_micros: 1,
    };
    node_a
        .apply_instance(INSTANCE, Some(approval))
        .await
        .unwrap();
    node_a.secret_set("openai-personal", b"secret-a").unwrap();
    node_b.secret_set("openai-personal", b"secret-b").unwrap();

    let instance = InstanceId::parse("demo").unwrap();
    let seed = TriggerName::parse("seed").unwrap();
    node_a.run_oneshot(&instance, &seed).await.unwrap();
    assert_eq!(
        node_a.kv_get(&instance, "seed_count").unwrap().as_deref(),
        Some(b"1".as_slice())
    );
    // Strict replication should have pushed the checkpoint to B (replica).
    wait_until("replica checkpoint", || {
        node_b
            .kv_get(&instance, "seed_count")
            .ok()
            .flatten()
            .as_deref()
            == Some(b"1".as_slice())
    })
    .await;

    // Handoff A -> B: package, state bundle, commit and activation.
    let committed = node_a
        .handoff_instance(&instance, Some(node_b_id.clone()))
        .await
        .unwrap();
    assert_eq!(committed.owner, node_b_id);
    assert_eq!(committed.epoch.get(), 2);
    assert_eq!(
        node_b.kv_get(&instance, "seed_count").unwrap().as_deref(),
        Some(b"1".as_slice())
    );
    // The new owner continues from the transferred state.
    node_b.run_oneshot(&instance, &seed).await.unwrap();
    assert_eq!(
        node_b.kv_get(&instance, "seed_count").unwrap().as_deref(),
        Some(b"2".as_slice())
    );
    wait_until("strict replication back to A", || {
        node_a
            .kv_get(&instance, "seed_count")
            .ok()
            .flatten()
            .as_deref()
            == Some(b"2".as_slice())
    })
    .await;
    // The old owner is fenced: its trigger fails.
    assert!(node_a.run_oneshot(&instance, &seed).await.is_err());

    // Handoff back B -> A (request forwarded from a non-owner node).
    let back = node_b
        .handoff_instance(&instance, Some(node_a_id.clone()))
        .await
        .unwrap();
    assert_eq!(back.owner, node_a_id);
    assert_eq!(back.epoch.get(), 3);
    node_a.run_oneshot(&instance, &seed).await.unwrap();
    assert_eq!(
        node_a.kv_get(&instance, "seed_count").unwrap().as_deref(),
        Some(b"3".as_slice())
    );

    cluster_a.shutdown().await;
    cluster_b.shutdown().await;
}

struct ToggleExtension {
    id: systemw_domain::ExtId,
    healthy: Arc<std::sync::atomic::AtomicBool>,
}

#[async_trait]
impl Extension for ToggleExtension {
    fn id(&self) -> &systemw_domain::ExtId {
        &self.id
    }
    fn validate_config(&self, _ctx: &ExtensionContext) -> Result<(), ExtensionError> {
        Ok(())
    }
    fn health(&self) -> HealthStatus {
        if self.healthy.load(std::sync::atomic::Ordering::SeqCst) {
            HealthStatus::Ready
        } else {
            HealthStatus::degraded("test_unhealthy", "simulated health degradation")
        }
    }
}

const EXT_INSTANCE: &str = r#"
[instance]
id = "migrated"
app = "acceptance"
consistency = "bounded-lease"

[config]
prompt_name = "migration-prompt"

[secrets]
OPENAI_API_KEY = "openai-personal"

[triggers.oneshot.seed]

[triggers.http]
ingress = "none"

[ext.toggle]
"#;

/// A two-node cluster running one `bounded-lease` instance with a
/// health-toggleable extension on each node, as used by the health-driven
/// migration tests.
struct TogglePair {
    node_a: Arc<Node>,
    cluster_a: Arc<ClusterNode>,
    node_b: Arc<Node>,
    cluster_b: Arc<ClusterNode>,
    node_a_id: NodeId,
    node_b_id: NodeId,
    healthy_a: Arc<std::sync::atomic::AtomicBool>,
    healthy_b: Arc<std::sync::atomic::AtomicBool>,
    instance: InstanceId,
    seed: TriggerName,
}

impl TogglePair {
    /// Boots both nodes, joins them, and installs `EXT_INSTANCE` on A with one
    /// `seed` run. Returns `None` when the acceptance fixture wasm is missing.
    async fn start() -> Option<Self> {
        let Some(wasm) = fixture() else {
            eprintln!("skipping: acceptance fixture wasm not built");
            return None;
        };
        let secret_a = generate_secret_key();
        let secret_b = generate_secret_key();
        let endpoint_a = endpoint_id_from_secret(&secret_a);
        let endpoint_b = endpoint_id_from_secret(&secret_b);
        let node_a_id = NodeId::new("node-a").unwrap();
        let node_b_id = NodeId::new("node-b").unwrap();
        let (node_a, cluster_a) = start_node("node-a", secret_a, None).await;
        let (node_b, cluster_b) = start_node("node-b", secret_b, None).await;
        let healthy_a = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let healthy_b = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let ext_id = systemw_domain::ExtId::parse("toggle").unwrap();
        node_a.register_extension(Arc::new(ToggleExtension {
            id: ext_id.clone(),
            healthy: Arc::clone(&healthy_a),
        }));
        node_b.register_extension(Arc::new(ToggleExtension {
            id: ext_id,
            healthy: Arc::clone(&healthy_b),
        }));
        let a_addrs = cluster_a.direct_addrs();
        let b_addrs = cluster_b.direct_addrs();
        cluster_a
            .register_peer(&node_b_id, &endpoint_b, &b_addrs)
            .unwrap();
        cluster_b
            .register_peer(&node_a_id, &endpoint_a, &a_addrs)
            .unwrap();
        cluster_a.bootstrap().await.unwrap();
        cluster_a
            .wait_until_leader(Duration::from_secs(10))
            .await
            .unwrap();
        cluster_b.join(&node_a_id).await.unwrap();
        wait_until("two-node membership", || {
            cluster_a
                .active_membership()
                .map(|members| members.len() == 2)
                .unwrap_or(false)
        })
        .await;

        let digest = digest_hex(&wasm);
        node_a.put_blob(&digest, &wasm).unwrap();
        let wasm_ref = artifact(&digest, &wasm);
        let revision_id = compute_revision_id(APP, &digest, None);
        node_a
            .publish_app(APP, revision_id, wasm_ref, None)
            .unwrap();
        let plan = node_a.plan_instance(EXT_INSTANCE).unwrap();
        let approval = CapabilityApproval {
            fingerprint: plan.capability_fingerprint.clone(),
            approved_by: "owner".to_owned(),
            approved_at_micros: 1,
        };
        node_a
            .apply_instance(EXT_INSTANCE, Some(approval))
            .await
            .unwrap();
        node_a.secret_set("openai-personal", b"secret-a").unwrap();
        node_b.secret_set("openai-personal", b"secret-b").unwrap();
        let instance = InstanceId::parse("migrated").unwrap();
        let seed = TriggerName::parse("seed").unwrap();
        node_a.run_oneshot(&instance, &seed).await.unwrap();
        Some(Self {
            node_a,
            cluster_a,
            node_b,
            cluster_b,
            node_a_id,
            node_b_id,
            healthy_a,
            healthy_b,
            instance,
            seed,
        })
    }

    /// The committed owner as observed by A's linearizable view.
    async fn owner(&self) -> NodeId {
        self.cluster_a
            .read_control_state(&self.instance)
            .await
            .unwrap()
            .unwrap()
            .committed()
            .owner
            .clone()
    }

    /// Waits until `expected` owns the instance and it is running normally.
    async fn wait_for_owner(&self, expected: &NodeId, what: &str) {
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        loop {
            let state = self
                .cluster_a
                .read_control_state(&self.instance)
                .await
                .unwrap()
                .unwrap();
            if state.committed().owner == *expected && state.is_running_normally() {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for {what}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn shutdown(self) {
        self.cluster_a.shutdown().await;
        self.cluster_b.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn health_driven_handoff_migrates_to_healthy_node() {
    let Some(pair) = TogglePair::start().await else {
        return;
    };
    let TogglePair {
        node_a,
        cluster_a,
        node_b,
        cluster_b,
        node_b_id,
        healthy_a,
        healthy_b,
        instance,
        seed,
        ..
    } = pair;
    // Degrade A: maintenance drains A and hands the instance to healthy B.
    healthy_a.store(false, std::sync::atomic::Ordering::SeqCst);
    node_a.maintain_cluster().await;
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let state = cluster_a
            .read_control_state(&instance)
            .await
            .unwrap()
            .unwrap();
        if state.committed().owner == node_b_id && state.is_running_normally() {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "health-driven handoff did not commit"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(node_a.run_oneshot(&instance, &seed).await.is_err());
    node_b.run_oneshot(&instance, &seed).await.unwrap();
    assert_eq!(
        node_b.kv_get(&instance, "seed_count").unwrap().as_deref(),
        Some(b"2".as_slice())
    );
    // With only the unhealthy A left as target, migration refuses and the
    // instance stops accepting triggers on B.
    healthy_b.store(false, std::sync::atomic::Ordering::SeqCst);
    node_b.maintain_cluster().await;
    assert!(
        cluster_b
            .read_control_state(&instance)
            .await
            .unwrap()
            .unwrap()
            .committed()
            .owner
            == node_b_id,
        "no healthy target: ownership must not move to unhealthy A"
    );
    assert!(node_b.run_oneshot(&instance, &seed).await.is_err());

    cluster_a.shutdown().await;
    cluster_b.shutdown().await;
}

/// An instance that arrived by handoff is not moved again by an automatic,
/// health-driven handoff inside its minimum residency window (systemw.md §7.5),
/// even when a healthy target is available; once the window passes, the
/// automatic migration resumes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn health_driven_handoff_respects_minimum_residency() {
    let Some(pair) = TogglePair::start().await else {
        return;
    };
    // Short enough to reach the other side of it, long enough that a slow
    // linearizable read on a loaded host cannot make the suppression loop
    // observe a legitimate post-window migration.
    let cooldown = Duration::from_secs(5);
    pair.node_a.set_health_handoff_cooldown(cooldown);
    pair.node_b.set_health_handoff_cooldown(cooldown);
    let (node_a_id, node_b_id) = (pair.node_a_id.clone(), pair.node_b_id.clone());

    // A never received the instance by handoff, so it has no residency window
    // and migrates on the first degraded tick.
    pair.healthy_a
        .store(false, std::sync::atomic::Ordering::SeqCst);
    pair.node_a.maintain_cluster().await;
    pair.wait_for_owner(&node_b_id, "health-driven handoff A -> B")
        .await;
    let arrived = std::time::Instant::now();

    // A is healthy again while B is degraded, so B has an eligible target: only
    // the minimum residency can keep the instance in place. Hold the loop inside
    // the first second of the 5 s window.
    pair.healthy_a
        .store(true, std::sync::atomic::Ordering::SeqCst);
    pair.healthy_b
        .store(false, std::sync::atomic::Ordering::SeqCst);
    while arrived.elapsed() < Duration::from_millis(1000) {
        pair.node_b.maintain_cluster().await;
        assert_eq!(
            pair.owner().await,
            node_b_id,
            "instance migrated back inside its minimum residency window"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // The instance is held in place, so it stays gated on the degraded node.
    assert!(
        pair.node_b
            .run_oneshot(&pair.instance, &pair.seed)
            .await
            .is_err()
    );

    // Once the window has passed the automatic migration resumes, and the
    // instance runs again on the recovered A.
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        pair.node_b.maintain_cluster().await;
        if pair.owner().await == node_a_id {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "automatic migration did not resume after the minimum residency window"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    pair.wait_for_owner(&node_a_id, "activation on the recovered A")
        .await;
    pair.node_a
        .run_oneshot(&pair.instance, &pair.seed)
        .await
        .unwrap();

    pair.shutdown().await;
}

const OPTIMISTIC_INSTANCE: &str = r#"
[instance]
id = "opt"
app = "acceptance"
consistency = "optimistic"

[config]
prompt_name = "optimistic-prompt"

[secrets]
OPENAI_API_KEY = "openai-personal"

[triggers.oneshot.seed]

[triggers.http]
ingress = "none"
"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn non_strict_replication_and_optimistic_isolated_start() {
    let Some(wasm) = fixture() else {
        eprintln!("skipping: acceptance fixture wasm not built");
        return;
    };
    let secret_a = generate_secret_key();
    let secret_b = generate_secret_key();
    let secret_c = generate_secret_key();
    let endpoint_a = endpoint_id_from_secret(&secret_a);
    let endpoint_b = endpoint_id_from_secret(&secret_b);
    let endpoint_c = endpoint_id_from_secret(&secret_c);
    let node_a = NodeId::new("node-a").unwrap();
    let node_b = NodeId::new("node-b").unwrap();
    let node_c = NodeId::new("node-c").unwrap();
    let (a, cluster_a) = start_node("node-a", secret_a, None).await;
    let (b, cluster_b) = start_node("node-b", secret_b, None).await;
    let (c, cluster_c) = start_node("node-c", secret_c, None).await;
    let spawn_maintenance = |node: Arc<Node>| {
        tokio::spawn(async move {
            loop {
                node.maintain_cluster().await;
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        })
    };
    let maint_a = spawn_maintenance(Arc::clone(&a));
    let maint_b = spawn_maintenance(Arc::clone(&b));
    let maint_c = spawn_maintenance(Arc::clone(&c));
    let a_addrs = cluster_a.direct_addrs();
    let b_addrs = cluster_b.direct_addrs();
    let c_addrs = cluster_c.direct_addrs();
    cluster_a
        .register_peer(&node_b, &endpoint_b, &b_addrs)
        .unwrap();
    cluster_a
        .register_peer(&node_c, &endpoint_c, &c_addrs)
        .unwrap();
    cluster_b
        .register_peer(&node_a, &endpoint_a, &a_addrs)
        .unwrap();
    cluster_b
        .register_peer(&node_c, &endpoint_c, &c_addrs)
        .unwrap();
    cluster_c
        .register_peer(&node_a, &endpoint_a, &a_addrs)
        .unwrap();
    cluster_c
        .register_peer(&node_b, &endpoint_b, &b_addrs)
        .unwrap();
    cluster_a.bootstrap().await.unwrap();
    cluster_a
        .wait_until_leader(Duration::from_secs(10))
        .await
        .unwrap();
    cluster_b.join(&node_a).await.unwrap();
    cluster_c.join(&node_a).await.unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    loop {
        if cluster_a.active_membership().map(|m| m.len()).unwrap_or(0) == 3
            && cluster_b.active_membership().map(|m| m.len()).unwrap_or(0) == 3
            && cluster_c.active_membership().map(|m| m.len()).unwrap_or(0) == 3
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "membership did not converge"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let digest = digest_hex(&wasm);
    a.put_blob(&digest, &wasm).unwrap();
    let wasm_ref = artifact(&digest, &wasm);
    let revision_id = compute_revision_id(APP, &digest, None);
    a.publish_app(APP, revision_id, wasm_ref, None).unwrap();
    let plan = a.plan_instance(OPTIMISTIC_INSTANCE).unwrap();
    let approval = CapabilityApproval {
        fingerprint: plan.capability_fingerprint.clone(),
        approved_by: "owner".to_owned(),
        approved_at_micros: 1,
    };
    a.apply_instance(OPTIMISTIC_INSTANCE, Some(approval))
        .await
        .unwrap();
    a.secret_set("openai-personal", b"secret-a").unwrap();
    b.secret_set("openai-personal", b"secret-b").unwrap();
    c.secret_set("openai-personal", b"secret-c").unwrap();
    let instance = InstanceId::parse("opt").unwrap();
    let seed = TriggerName::parse("seed").unwrap();
    a.run_oneshot(&instance, &seed).await.unwrap();
    // Wait for asynchronous package + state replication to reach B.
    let deadline = std::time::Instant::now() + convergence_deadline();
    loop {
        let replicated =
            b.kv_get(&instance, "seed_count").ok().flatten().as_deref() == Some(b"1".as_slice());
        let packaged = b.resolve_stored_instance(&instance).is_ok();
        if replicated && packaged {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "async replica did not receive package and state"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // Isolate B by stopping A and C, then it starts immediately from its
    // local replica under the optimistic policy.
    cluster_a.shutdown().await;
    cluster_c.shutdown().await;
    drop(a);
    drop(c);
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let mut started = false;
    while std::time::Instant::now() < deadline {
        if b.run_oneshot(&instance, &seed).await.is_ok() {
            started = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(started, "optimistic node did not start while isolated");
    assert_eq!(
        b.kv_get(&instance, "seed_count").unwrap().as_deref(),
        Some(b"2".as_slice())
    );
    // B committed locally while isolated, so its asynchronous replication must
    // have failed. That delta is lost until a full snapshot repairs it, so the
    // failure has to be visible in the instance log rather than discarded. The
    // replication runs in a spawned task, so wait for it rather than reading
    // immediately.
    let deadline = std::time::Instant::now() + convergence_deadline();
    loop {
        let logged = b
            .instance_logs(&instance, Some(200))
            .unwrap()
            .iter()
            .any(|entry| {
                entry
                    .message
                    .contains("asynchronous checkpoint replication failed")
            });
        if logged {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "a failed asynchronous replication must be recorded in the instance log; got: {:?}",
            b.instance_logs(&instance, Some(200))
                .unwrap()
                .iter()
                .map(|entry| entry.message.clone())
                .collect::<Vec<_>>()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    maint_a.abort();
    maint_b.abort();
    maint_c.abort();
    cluster_b.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn force_release_recovers_a_stuck_committed_handoff() {
    let Some(wasm) = fixture() else {
        eprintln!("skipping: acceptance fixture wasm not built");
        return;
    };
    let secret_a = generate_secret_key();
    let secret_b = generate_secret_key();
    let endpoint_a = endpoint_id_from_secret(&secret_a);
    let endpoint_b = endpoint_id_from_secret(&secret_b);
    let node_a_id = NodeId::new("node-a").unwrap();
    let node_b_id = NodeId::new("node-b").unwrap();

    let (node_a, cluster_a) = start_node("node-a", secret_a, None).await;
    let (node_b, cluster_b) = start_node("node-b", secret_b, None).await;
    let a_addrs = cluster_a.direct_addrs();
    let b_addrs = cluster_b.direct_addrs();
    cluster_a
        .register_peer(&node_b_id, &endpoint_b, &b_addrs)
        .unwrap();
    cluster_b
        .register_peer(&node_a_id, &endpoint_a, &a_addrs)
        .unwrap();
    cluster_a.bootstrap().await.unwrap();
    cluster_a
        .wait_until_leader(Duration::from_secs(10))
        .await
        .unwrap();
    cluster_b.join(&node_a_id).await.unwrap();
    wait_until("two-node membership", || {
        cluster_b
            .active_membership()
            .map(|members| members.len() == 2)
            .unwrap_or(false)
    })
    .await;

    let digest = digest_hex(&wasm);
    node_a.put_blob(&digest, &wasm).unwrap();
    let wasm_ref = artifact(&digest, &wasm);
    let revision_id = compute_revision_id(APP, &digest, None);
    node_a
        .publish_app(APP, revision_id, wasm_ref, None)
        .unwrap();
    let plan = node_a.plan_instance(INSTANCE).unwrap();
    let approval = CapabilityApproval {
        fingerprint: plan.capability_fingerprint.clone(),
        approved_by: "owner".to_owned(),
        approved_at_micros: 1,
    };
    node_a
        .apply_instance(INSTANCE, Some(approval))
        .await
        .unwrap();
    node_a.secret_set("openai-personal", b"secret-a").unwrap();
    node_b.secret_set("openai-personal", b"secret-b").unwrap();
    let instance = InstanceId::parse("demo").unwrap();
    let seed = TriggerName::parse("seed").unwrap();
    node_a.run_oneshot(&instance, &seed).await.unwrap();
    assert_eq!(
        node_a.kv_get(&instance, "seed_count").unwrap().as_deref(),
        Some(b"1".as_slice())
    );

    // Drive the handoff to `Committed` without activating B. This is exactly
    // the residue of a target that dies after the Commit: ownership is B's, the
    // handoff never clears, and A is fenced.
    let observed = cluster_a
        .read_control_state(&instance)
        .await
        .unwrap()
        .unwrap()
        .committed()
        .clone();
    cluster_a
        .begin_handoff(
            &instance,
            &node_a_id,
            &node_b_id,
            &observed,
            systemw_domain::UnixMicros::new(10),
        )
        .await
        .unwrap();
    cluster_a.finish_drain(&instance, &node_a_id).await.unwrap();
    cluster_a.stage_bundle(&instance, &node_b_id).await.unwrap();
    let committed = cluster_a
        .commit_handoff(&instance, &observed)
        .await
        .unwrap();
    assert_eq!(committed.owner, node_b_id);
    assert_eq!(committed.epoch.get(), 2);
    assert!(
        node_a.run_oneshot(&instance, &seed).await.is_err(),
        "the source is fenced after the Commit"
    );

    // The recovery returns ownership to A (the handoff source) and starts the
    // instance there again.
    let released = node_a
        .force_release_instance(&instance, None)
        .await
        .unwrap();
    assert_eq!(released.owner, node_a_id);
    assert_eq!(released.epoch.get(), 3);
    let state = cluster_a
        .read_control_state(&instance)
        .await
        .unwrap()
        .unwrap();
    assert!(state.is_running_normally());
    node_a.run_oneshot(&instance, &seed).await.unwrap();
    assert_eq!(
        node_a.kv_get(&instance, "seed_count").unwrap().as_deref(),
        Some(b"2".as_slice())
    );

    cluster_a.shutdown().await;
    cluster_b.shutdown().await;
}

#[tokio::test]
async fn force_release_requires_cluster_mode() {
    let dir = tempfile::tempdir().unwrap().keep();
    let node = Arc::new(Node::open(NodeConfig::new(NodeId::new("solo").unwrap(), &dir)).unwrap());
    let instance = InstanceId::parse("demo").unwrap();
    let error = node
        .force_release_instance(&instance, None)
        .await
        .expect_err("a stand-alone node must refuse a forced release");
    assert!(matches!(
        error,
        systemw_node::NodeError::ServiceUnavailable(_)
    ));
}

/// Staging a handoff bundle is not cancel-safe on its own: the leader wraps the
/// state transfer in a hold budget, and when that expires while the target is
/// still writing, the leader's `Discard` can arrive *before* the write finishes
/// — the discard is then a no-op and an orphan file stays behind. Maintenance
/// must reclaim it, because a staged bundle is only useful while a handoff
/// still points at this node.
///
/// The other half of the rule — keeping a bundle a pending handoff needs — is
/// covered by the handoff tests in this file: if reconciliation deleted a
/// bundle the committed handoff still needed, activation would fail.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn maintenance_reclaims_an_orphaned_staged_handoff_bundle() {
    let secret_a = generate_secret_key();
    let (a, cluster_a) = start_node("node-a", secret_a, None).await;
    cluster_a.bootstrap().await.unwrap();
    cluster_a
        .wait_until_leader(Duration::from_secs(10))
        .await
        .unwrap();

    let handoff_dir = a.data_dir().join("handoff");
    let orphan = handoff_dir.join("orphan-inst.bundle");
    std::fs::create_dir_all(&handoff_dir).unwrap();
    std::fs::write(&orphan, b"a bundle no handoff asked for").unwrap();
    // A file that is not a staged bundle must be left alone.
    let unrelated = handoff_dir.join("notes.txt");
    std::fs::write(&unrelated, b"keep me").unwrap();
    assert!(orphan.exists());

    a.maintain_cluster().await;

    assert!(
        !orphan.exists(),
        "a staged bundle with no pending handoff must be reclaimed"
    );
    assert!(unrelated.exists(), "unrelated files must not be touched");

    cluster_a.shutdown().await;
}

/// Like `start_node`, but with a replication ACK budget so short that a strict
/// checkpoint cannot collect a peer acknowledgement while the control plane
/// still has a quorum. That is what makes the strict failure reachable: killing
/// voters instead would take the control plane down first, and `run_oneshot`
/// would fail before it ever reached the checkpoint.
async fn start_node_with_ack_timeout(
    name: &str,
    secret: [u8; 32],
    ack: Duration,
) -> (Arc<Node>, Arc<ClusterNode>) {
    let dir = tempfile::tempdir().unwrap().keep();
    let node_id = NodeId::new(name).unwrap();
    let cluster_config = ClusterConfig::new(node_id.clone(), dir.join("cluster"))
        .with_listen_addr("127.0.0.1:0".parse().unwrap())
        .with_secret_key(secret)
        .with_lease_ttl_micros(30_000_000)
        .with_max_skew_micros(1_000)
        .with_replication_ack_timeout(ack);
    let cluster = ClusterNode::start(cluster_config).await.unwrap();
    let node = Arc::new(
        Node::open_with_control(
            NodeConfig::new(node_id, &dir).with_lease_ttl_micros(30_000_000),
            cluster.clone(),
        )
        .unwrap(),
    );
    node.bind_self();
    node.attach_cluster(cluster.clone());
    cluster.attach_host(Arc::new(NodeClusterHost::new(Arc::downgrade(&node))));
    (node, cluster)
}

/// The committed KV sequence on `node`, or 0 when the instance has no cut yet.
fn local_kv_seq(node: &Arc<Node>, instance: &InstanceId) -> u64 {
    node.with_store(|store| {
        store
            .load_kv_meta(instance)
            .ok()
            .flatten()
            .map(|meta| meta.kv_seq)
            .unwrap_or(0)
    })
}

/// A strict checkpoint replicates first and commits locally only after a
/// majority acknowledged it. When replication fails there is no such
/// acknowledgement, so the local cut must not move — advancing it would claim a
/// durability the cluster never agreed to, which is exactly the property the
/// strict path was reversed to obtain.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_strict_replication_does_not_advance_the_local_cut() {
    let Some(wasm) = fixture() else {
        eprintln!("skipping: acceptance fixture wasm not built");
        return;
    };
    let secret_a = generate_secret_key();
    let secret_b = generate_secret_key();
    let secret_c = generate_secret_key();
    let endpoint_a = endpoint_id_from_secret(&secret_a);
    let endpoint_b = endpoint_id_from_secret(&secret_b);
    let endpoint_c = endpoint_id_from_secret(&secret_c);
    let node_a = NodeId::new("node-a").unwrap();
    let node_b = NodeId::new("node-b").unwrap();
    let node_c = NodeId::new("node-c").unwrap();
    // A budget of zero makes the ACK timeout expire as soon as the replicate
    // RPCs are in flight, so the strict path fails while every voter is still
    // reachable and the control plane keeps its quorum.
    let no_ack_budget = Duration::from_millis(0);
    let (a, cluster_a) = start_node_with_ack_timeout("node-a", secret_a, no_ack_budget).await;
    let (b, cluster_b) = start_node_with_ack_timeout("node-b", secret_b, no_ack_budget).await;
    let (c, cluster_c) = start_node_with_ack_timeout("node-c", secret_c, no_ack_budget).await;
    let a_addrs = cluster_a.direct_addrs();
    let b_addrs = cluster_b.direct_addrs();
    let c_addrs = cluster_c.direct_addrs();
    for (cluster, peer, endpoint, addrs) in [
        (&cluster_a, &node_b, &endpoint_b, &b_addrs),
        (&cluster_a, &node_c, &endpoint_c, &c_addrs),
        (&cluster_b, &node_a, &endpoint_a, &a_addrs),
        (&cluster_b, &node_c, &endpoint_c, &c_addrs),
        (&cluster_c, &node_a, &endpoint_a, &a_addrs),
        (&cluster_c, &node_b, &endpoint_b, &b_addrs),
    ] {
        cluster.register_peer(peer, endpoint, addrs).unwrap();
    }
    cluster_a.bootstrap().await.unwrap();
    cluster_a
        .wait_until_leader(Duration::from_secs(10))
        .await
        .unwrap();
    cluster_b.join(&node_a).await.unwrap();
    cluster_c.join(&node_a).await.unwrap();
    let deadline = std::time::Instant::now() + convergence_deadline();
    loop {
        if [&cluster_a, &cluster_b, &cluster_c]
            .iter()
            .all(|cluster| cluster.active_membership().map(|m| m.len()).unwrap_or(0) == 3)
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "membership did not converge"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let digest = digest_hex(&wasm);
    a.put_blob(&digest, &wasm).unwrap();
    let wasm_ref = artifact(&digest, &wasm);
    let revision_id = compute_revision_id(APP, &digest, None);
    a.publish_app(APP, revision_id, wasm_ref, None).unwrap();
    let plan = a.plan_instance(INSTANCE).unwrap();
    a.apply_instance(
        INSTANCE,
        Some(CapabilityApproval {
            fingerprint: plan.capability_fingerprint.clone(),
            approved_by: "owner".to_owned(),
            approved_at_micros: 1,
        }),
    )
    .await
    .unwrap();
    a.secret_set("openai-personal", b"secret-a").unwrap();
    b.secret_set("openai-personal", b"secret-b").unwrap();
    c.secret_set("openai-personal", b"secret-c").unwrap();
    let instance = InstanceId::parse("demo").unwrap();
    let seed = TriggerName::parse("seed").unwrap();

    // No peer can acknowledge within the budget, so the strict checkpoint must
    // fail -- and the local cut must not move, because advancing it would claim
    // a durability the cluster never agreed to.
    let error = a
        .run_oneshot(&instance, &seed)
        .await
        .expect_err("strict replication must fail without a peer acknowledgement");
    assert_eq!(
        local_kv_seq(&a, &instance),
        0,
        "a failed strict replication must not advance the local cut; got: {error}"
    );

    // The control plane is still healthy, so the instance has not been fenced
    // into an unrecoverable state: it simply has no committed cut.
    assert!(
        a.with_store(|store| store.load_kv(&instance))
            .unwrap()
            .is_empty()
    );

    cluster_a.shutdown().await;
    cluster_b.shutdown().await;
    cluster_c.shutdown().await;
}
