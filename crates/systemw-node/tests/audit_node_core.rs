//! Regression tests for the node-core audit findings.

use std::sync::Arc;
use std::time::Duration;

use sha2::{Digest, Sha256};
use systemw_cluster::{
    ClusterConfig, ClusterNode, ControlPlane, NodeHost, endpoint_id_from_secret,
    generate_secret_key,
};
use systemw_domain::{CommittedControl, InstanceId, NodeId, UnixMicros};
use systemw_node::cluster_handler::NodeClusterHost;
use systemw_node::{Node, NodeConfig};
use systemw_protocol::admin::{ArtifactRef, CapabilityApproval};
use systemw_protocol::digest::{BlobId, ContentDigest, compute_revision_id};
use systemw_runtime::{HttpRequestData, RuntimeConfig};

const APP: &str = r#"
[app]
id = "audit-http-app"
wasm = "guest_acceptance.wasm"

[config]
required = ["prompt_name"]

[capabilities]
http_outgoing = ["https://api.example.test/*"]
"#;

const INSTANCE: &str = r#"
[instance]
id = "audit-http"
app = "audit-http-app"
consistency = "strict"

[config]
prompt_name = "audit-prompt"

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

fn artifact(digest: &ContentDigest, bytes: &[u8]) -> ArtifactRef {
    ArtifactRef {
        digest: digest.clone(),
        blob: BlobId::parse(digest.to_string()).unwrap(),
        size_bytes: bytes.len() as u64,
    }
}

async fn start_node(name: &str, secret: [u8; 32]) -> (Arc<Node>, Arc<ClusterNode>) {
    let dir = tempfile::tempdir().unwrap().keep();
    let node_id = NodeId::new(name).unwrap();
    let cluster_config = ClusterConfig::new(node_id.clone(), dir.join("cluster"))
        .with_listen_addr("127.0.0.1:0".parse().unwrap())
        .with_secret_key(secret)
        .with_lease_ttl_micros(30_000_000)
        .with_max_skew_micros(1_000);
    let cluster = ClusterNode::start(cluster_config).await.unwrap();
    let node = Arc::new(
        Node::open_with_control(
            NodeConfig::new(node_id, &dir)
                .with_runtime(RuntimeConfig::default())
                .with_lease_ttl_micros(30_000_000),
            cluster.clone(),
        )
        .unwrap(),
    );
    node.bind_self();
    node.attach_cluster(cluster.clone());
    cluster.attach_host(Arc::new(NodeClusterHost::new(Arc::downgrade(&node))));
    (node, cluster)
}

async fn wait_until<F: Fn() -> bool>(what: &str, condition: F) {
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cluster_http_proxy_accepts_its_own_chain() {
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
    let (a, cluster_a) = start_node("node-a", secret_a).await;
    let (b, cluster_b) = start_node("node-b", secret_b).await;
    cluster_a
        .register_peer(&node_b_id, &endpoint_b, &cluster_b.direct_addrs())
        .unwrap();
    cluster_b
        .register_peer(&node_a_id, &endpoint_a, &cluster_a.direct_addrs())
        .unwrap();
    cluster_a.bootstrap().await.unwrap();
    cluster_a
        .wait_until_leader(Duration::from_secs(10))
        .await
        .unwrap();
    cluster_b.join(&node_a_id).await.unwrap();
    wait_until("two-node membership", || {
        cluster_a.active_membership().map(|m| m.len()).unwrap_or(0) == 2
            && cluster_b.active_membership().map(|m| m.len()).unwrap_or(0) == 2
    })
    .await;

    let digest = digest_hex(&wasm);
    a.put_blob(&digest, &wasm).unwrap();
    let revision_id = compute_revision_id(APP, &digest, None);
    a.publish_app(APP, revision_id, artifact(&digest, &wasm), None)
        .unwrap();
    let plan = a.plan_instance(INSTANCE).unwrap();
    let approval = plan.requires_approval.then(|| CapabilityApproval {
        fingerprint: plan.capability_fingerprint.clone(),
        approved_by: "owner".to_owned(),
        approved_at_micros: 1,
    });
    a.apply_instance(INSTANCE, approval).await.unwrap();

    let instance = InstanceId::parse("audit-http").unwrap();
    // B is not the owner; handle_http proxies to A. The chain on the wire must
    // not already contain the target, or A's loop guard rejects its own owner.
    let summary = b
        .handle_http(
            &instance,
            HttpRequestData {
                method: "GET".to_owned(),
                scheme: "http".to_owned(),
                authority: "audit-http.localhost:8080".to_owned(),
                path_with_query: "/proxied".to_owned(),
                headers: Vec::new(),
                body: Vec::new(),
            },
        )
        .await
        .expect("the owner must accept the proxied request chain");
    let response = summary.http_response.expect("proxied HTTP response");
    assert_eq!(response.status, 200);
    assert_eq!(
        a.kv_get(&instance, "http_hits").unwrap().as_deref(),
        Some(b"1".as_slice())
    );

    cluster_a.shutdown().await;
    cluster_b.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn activate_rejects_forged_committed_control() {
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
    let host = NodeClusterHost::new(Arc::downgrade(&node));
    cluster.attach_host(Arc::new(NodeClusterHost::new(Arc::downgrade(&node))));
    cluster.bootstrap().await.unwrap();
    cluster
        .wait_until_leader(Duration::from_secs(10))
        .await
        .unwrap();
    wait_until("single-node membership", || {
        cluster
            .active_membership()
            .map(|m| m.len() == 1)
            .unwrap_or(false)
    })
    .await;

    let instance = InstanceId::parse("audit-inst").unwrap();
    let original = cluster
        .ensure_initial_owner(&instance, &node_id, UnixMicros::new(1))
        .await
        .unwrap();
    let stopped_key = format!("instance.stopped.{instance}");
    node.with_store(|store| store.set_setting(&stopped_key, "1"))
        .unwrap();
    let forged = CommittedControl {
        owner: node_id.clone(),
        epoch: original.epoch.next().unwrap(),
        lease_until: original.lease_until,
    };

    let result = host
        .activate_instance(&instance, forged.clone(), false)
        .await;
    assert!(
        result.is_err(),
        "activation must reject a committed record that disagrees with the control plane"
    );
    let local = node
        .with_store(|store| store.load_control(&instance))
        .unwrap();
    assert!(
        local.is_none(),
        "a forged activation must not commit local control; got {local:?}"
    );
    assert_eq!(
        node.with_store(|store| store.get_setting(&stopped_key))
            .unwrap()
            .as_deref(),
        Some("1"),
        "a forged activation must not clear the stopped flag"
    );

    host.activate_instance(&instance, original.clone(), false)
        .await
        .expect("the authoritative committed record must still be accepted");
    assert_eq!(
        node.with_store(|store| store.load_control(&instance))
            .unwrap(),
        Some(original)
    );
    cluster.shutdown().await;
}
