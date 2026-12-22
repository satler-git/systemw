use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use systemw_cluster::{
    Artifact, ClusterConfig, ClusterNode, ControlPlane, HandoffPackage, HostReadiness, NodeHost,
    PeerConfig, ProxyRequest, ProxyResponse, endpoint_id_from_secret, generate_secret_key,
};
use systemw_domain::{
    AlarmUpdate, CommittedControl, Epoch, InstanceId, KvDelta, NodeId, StateBundle, UnixMicros,
};

#[derive(Default)]
struct HostState {
    staged: BTreeMap<InstanceId, (Epoch, Vec<u8>)>,
    active: BTreeMap<InstanceId, Epoch>,
    replicated: Vec<(InstanceId, Epoch, u64)>,
    proxies: Vec<String>,
    /// Instances whose Prepare must fail, to simulate an unhealthy candidate.
    prepare_errors: BTreeMap<InstanceId, String>,
    /// Every successful activation, for asserting it happened exactly once.
    activations: Vec<(InstanceId, Epoch, bool)>,
}

struct TestHost {
    node: NodeId,
    state: Mutex<HostState>,
    cluster: std::sync::OnceLock<Arc<ClusterNode>>,
}

impl TestHost {
    fn new(node: &str) -> Arc<Self> {
        Arc::new(Self {
            node: NodeId::new(node).unwrap(),
            state: Mutex::new(HostState::default()),
            cluster: std::sync::OnceLock::new(),
        })
    }
}

#[async_trait]
impl NodeHost for TestHost {
    async fn export_package(&self, _instance: &InstanceId) -> Result<HandoffPackage, String> {
        Ok(HandoffPackage {
            metadata: b"test-metadata".to_vec(),
            artifacts: vec![Artifact {
                digest: "sha256:00".to_owned(),
                bytes: b"wasm-bytes".to_vec(),
            }],
        })
    }

    async fn prepare_package(
        &self,
        instance: &InstanceId,
        metadata: Vec<u8>,
        artifacts: Vec<Artifact>,
    ) -> Result<HostReadiness, String> {
        if let Some(error) = self
            .state
            .lock()
            .unwrap()
            .prepare_errors
            .get(instance)
            .cloned()
        {
            return Err(error);
        }
        if metadata != b"test-metadata"
            || artifacts.len() != 1
            || artifacts[0].bytes != b"wasm-bytes"
        {
            return Ok(HostReadiness::Unavailable("package mismatch".to_owned()));
        }
        Ok(HostReadiness::Ready)
    }

    async fn freeze_instance(
        &self,
        instance: &InstanceId,
        epoch: Epoch,
    ) -> Result<Vec<u8>, String> {
        let bundle = StateBundle {
            instance_id: instance.clone(),
            epoch,
            kv_seq: 7,
            kv_data: format!("cut-{epoch:?}").into_bytes(),
            alarm: None,
            ext_state: BTreeMap::new(),
        };
        Ok(bincode::serialize(&bundle).unwrap())
    }

    async fn resume_after_abort(&self, _instance: &InstanceId) -> Result<(), String> {
        Ok(())
    }

    async fn stage_bundle(
        &self,
        instance: &InstanceId,
        epoch: Epoch,
        bundle: Vec<u8>,
    ) -> Result<(), String> {
        let bundle: StateBundle = bincode::deserialize(&bundle).map_err(|e| e.to_string())?;
        if bundle.instance_id != *instance || bundle.epoch != epoch {
            return Err("bundle mismatch".to_owned());
        }
        self.state
            .lock()
            .unwrap()
            .staged
            .insert(instance.clone(), (epoch, bundle.kv_data));
        Ok(())
    }

    async fn activate_instance(
        &self,
        instance: &InstanceId,
        committed: CommittedControl,
        from_handoff: bool,
    ) -> Result<(), String> {
        if committed.owner != self.node {
            return Err("not owner".to_owned());
        }
        if from_handoff && let Some(cluster) = self.cluster.get() {
            let local_now = UnixMicros::new(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_micros() as u64,
            );
            cluster
                .activate(instance, &self.node, &committed, local_now)
                .await
                .map_err(|error| error.to_string())?;
        }
        let mut state = self.state.lock().unwrap();
        if from_handoff {
            let Some((epoch, _)) = state.staged.remove(instance) else {
                return Err("missing staged bundle".to_owned());
            };
            if epoch.next().map_err(|e| e.to_string())? != committed.epoch {
                return Err("staged epoch mismatch".to_owned());
            }
        }
        state.active.insert(instance.clone(), committed.epoch);
        state
            .activations
            .push((instance.clone(), committed.epoch, from_handoff));
        Ok(())
    }

    async fn release_instance(
        &self,
        instance: &InstanceId,
        _committed: CommittedControl,
    ) -> Result<(), String> {
        self.state.lock().unwrap().active.remove(instance);
        Ok(())
    }

    async fn discard_staged(&self, instance: &InstanceId) -> Result<(), String> {
        self.state.lock().unwrap().staged.remove(instance);
        Ok(())
    }

    async fn probe_readiness(&self, _instance: &InstanceId) -> Result<HostReadiness, String> {
        Ok(HostReadiness::Ready)
    }

    async fn handle_proxy(&self, request: ProxyRequest) -> Result<ProxyResponse, String> {
        self.state
            .lock()
            .unwrap()
            .proxies
            .push(request.path_with_query.clone());
        Ok(ProxyResponse {
            status: 200,
            headers: Vec::new(),
            body: format!("from-{}", self.node).into_bytes(),
        })
    }

    async fn replicate_snapshot(
        &self,
        instance: &InstanceId,
        epoch: Epoch,
        kv_seq: u64,
        _kv: std::collections::BTreeMap<String, Vec<u8>>,
        _alarm: Option<AlarmUpdate>,
    ) -> Result<(), String> {
        self.state
            .lock()
            .unwrap()
            .replicated
            .push((instance.clone(), epoch, kv_seq));
        Ok(())
    }

    async fn replicate_checkpoint(
        &self,
        instance: &InstanceId,
        epoch: Epoch,
        kv_seq: u64,
        _delta: KvDelta,
        _alarm: Option<AlarmUpdate>,
    ) -> Result<(), String> {
        self.state
            .lock()
            .unwrap()
            .replicated
            .push((instance.clone(), epoch, kv_seq));
        Ok(())
    }
}

async fn node(
    name: &str,
    secret: [u8; 32],
    peer: Option<(&str, String, Vec<String>)>,
) -> Arc<ClusterNode> {
    node_with_ttl(name, secret, peer, 30_000_000, 1_000_000).await
}

async fn node_with_ttl(
    name: &str,
    secret: [u8; 32],
    peer: Option<(&str, String, Vec<String>)>,
    lease_ttl_micros: u64,
    max_skew_micros: u64,
) -> Arc<ClusterNode> {
    node_with_options(name, secret, peer, lease_ttl_micros, max_skew_micros, None).await
}

async fn node_with_options(
    name: &str,
    secret: [u8; 32],
    peer: Option<(&str, String, Vec<String>)>,
    lease_ttl_micros: u64,
    max_skew_micros: u64,
    snapshot_logs: Option<u64>,
) -> Arc<ClusterNode> {
    node_and_host(
        name,
        secret,
        peer,
        lease_ttl_micros,
        max_skew_micros,
        snapshot_logs,
    )
    .await
    .0
}

/// Like [`node_with_options`], but also hands back the [`TestHost`] attached to
/// the node so a test can inspect what the host was actually asked to do (for
/// example whether an instance was really activated).
async fn node_and_host(
    name: &str,
    secret: [u8; 32],
    peer: Option<(&str, String, Vec<String>)>,
    lease_ttl_micros: u64,
    max_skew_micros: u64,
    snapshot_logs: Option<u64>,
) -> (Arc<ClusterNode>, Arc<TestHost>) {
    let dir = tempfile::tempdir().unwrap();
    // Keep the tempdir alive by leaking it for the duration of the test.
    let path = dir.keep();
    let mut config = ClusterConfig::new(NodeId::new(name).unwrap(), path)
        .with_listen_addr("127.0.0.1:0".parse().unwrap())
        .with_secret_key(secret)
        .with_lease_ttl_micros(lease_ttl_micros)
        .with_max_skew_micros(max_skew_micros);
    if let Some(logs) = snapshot_logs {
        config = config.with_snapshot_logs(logs);
    }
    if let Some((peer_name, peer_endpoint, addrs)) = peer {
        config = config.with_peer(PeerConfig {
            node_id: NodeId::new(peer_name).unwrap(),
            endpoint_id: peer_endpoint,
            direct_addrs: addrs,
        });
    }
    let cluster = ClusterNode::start(config).await.unwrap();
    let host = TestHost::new(name);
    host.cluster.set(Arc::clone(&cluster)).ok();
    cluster.attach_host(Arc::clone(&host) as Arc<dyn NodeHost>);
    (cluster, host)
}

/// Starts a node from an already-built config, so a test can restart it over
/// the same data directory (and without rebuilding the peer list).
async fn start_with_config(config: ClusterConfig, name: &str) -> Arc<ClusterNode> {
    let cluster = ClusterNode::start(config).await.unwrap();
    // Deliberately do *not* store the cluster back-reference in the host:
    // `TestHost` would then hold an `Arc<ClusterNode>` while the node holds the
    // host, so the node would never drop and its blob store lock would survive
    // `shutdown`, making the restart below fail with "Database already open".
    cluster.attach_host(TestHost::new(name) as Arc<dyn NodeHost>);
    cluster
}

/// Waits until every given node reports exactly `expected` Active members.
async fn wait_for_membership(nodes: &[&Arc<ClusterNode>], expected: usize) {
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        let converged = nodes.iter().all(|node| {
            node.active_membership()
                .map(|members| members.len() == expected)
                .unwrap_or(false)
        });
        if converged {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "membership did not converge to {expected}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_node_cluster_handoff_replication_and_proxy() {
    let secret_a = generate_secret_key();
    let secret_b = generate_secret_key();
    let endpoint_a = endpoint_id_from_secret(&secret_a);
    let endpoint_b = endpoint_id_from_secret(&secret_b);

    let a = node("node-a", secret_a, None).await;
    let b = node("node-b", secret_b, None).await;
    let node_a = NodeId::new("node-a").unwrap();
    let node_b = NodeId::new("node-b").unwrap();
    let a_addrs = a.direct_addrs();
    let b_addrs = b.direct_addrs();
    a.register_peer(&node_b, &endpoint_b, &b_addrs).unwrap();
    b.register_peer(&node_a, &endpoint_a, &a_addrs).unwrap();

    eprintln!("step: start a done");
    a.bootstrap().await.unwrap();
    eprintln!("step: bootstrap done");
    a.wait_until_leader(Duration::from_secs(10)).await.unwrap();
    eprintln!("step: leader done");
    a.add_member(node_b.clone(), &endpoint_b, &b_addrs)
        .await
        .unwrap();
    eprintln!("step: add member done");
    // Wait until B observes the two-member membership.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(active) = b.active_membership()
            && active.len() == 2
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "membership did not converge"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    eprintln!("step: membership done");
    let instance = InstanceId::parse("mote-summarizer").unwrap();
    let initial = a
        .ensure_initial_owner(&instance, &node_a, UnixMicros::new(1))
        .await
        .unwrap();
    assert_eq!(initial.owner, node_a);
    assert_eq!(initial.epoch, Epoch::INITIAL);

    // A follower forwards a linearizable read.
    let seen = b.read_control(&instance).await.unwrap().unwrap();
    assert_eq!(seen.owner, node_a);

    // Lease renewal comes from the owner itself (the follower's linearizable
    // read above was forwarded to the leader).
    let renewed = a
        .renew_lease(&instance, &node_a, Epoch::INITIAL, UnixMicros::new(2))
        .await
        .unwrap();
    assert!(renewed.lease_until >= initial.lease_until);
    // A follower may not propose a lease renewal on behalf of the owner.
    assert!(
        b.renew_lease(&instance, &node_a, Epoch::INITIAL, UnixMicros::new(2))
            .await
            .is_err()
    );
    // A non-owner may not inject replicated checkpoints.
    assert!(
        b.replicate_checkpoint(
            &instance,
            Epoch::INITIAL,
            1,
            &systemw_domain::KvDelta::new(Vec::new()),
            None,
        )
        .await
        .is_err()
    );

    // Handoff A -> B.
    eprintln!("step: pre-handoff");
    let committed = a.handoff(&instance, Some(node_b.clone())).await.unwrap();
    eprintln!("step: handoff done");
    assert_eq!(committed.owner, node_b);
    assert_eq!(committed.epoch, Epoch::new(2).unwrap());
    let state = b.read_control_state(&instance).await.unwrap().unwrap();
    assert!(state.is_running_normally());
    assert_eq!(state.committed().owner, node_b);
    assert!(
        b.host_handle()
            .unwrap()
            .probe_readiness(&instance)
            .await
            .is_ok()
    );
    assert!(
        a.host_handle()
            .unwrap()
            .probe_readiness(&instance)
            .await
            .is_ok()
    );

    // Strict replication from the new owner reaches a quorum including A.
    b.replicate_checkpoint(
        &instance,
        committed.epoch,
        8,
        &KvDelta::new(Vec::new()),
        None,
    )
    .await
    .unwrap();

    // Proxy from A routes to owner B over the HTTP ALPN.
    let response = a
        .proxy_http(
            &instance,
            ProxyRequest {
                instance_id: instance.clone(),
                chain: Vec::new(),
                method: "GET".to_owned(),
                path_with_query: "/hello".to_owned(),
                headers: Vec::new(),
                body: Vec::new(),
            },
        )
        .await
        .unwrap();
    assert_eq!(response.status, 200);
    assert_eq!(response.body, b"from-node-b");

    // Handoff B -> A over the same leader (B forwards its proposal).
    let committed_back = b.handoff(&instance, Some(node_a.clone())).await.unwrap();
    assert_eq!(committed_back.owner, node_a);
    assert_eq!(committed_back.epoch, Epoch::new(3).unwrap());

    // Remove B after handoff completes.
    a.remove_member(&node_b).await.unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let active = a.active_membership().unwrap();
        if active.len() == 1 && active.contains(&node_a) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "membership removal did not converge"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // A removed node cannot re-join through the Join RPC.
    assert!(b.join(&node_a).await.is_err());

    a.shutdown().await;
    b.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn control_state_survives_node_restart() {
    let secret = generate_secret_key();
    let dir = tempfile::tempdir().unwrap().keep();
    let node_id = NodeId::new("node-a").unwrap();
    let config = ClusterConfig::new(node_id.clone(), dir.clone())
        .with_listen_addr("127.0.0.1:0".parse().unwrap())
        .with_secret_key(secret)
        .with_lease_ttl_micros(30_000_000);
    let instance = InstanceId::parse("restart-demo").unwrap();

    {
        let cluster = ClusterNode::start(config.clone()).await.unwrap();
        cluster.attach_host(TestHost::new("node-a") as Arc<dyn NodeHost>);
        cluster.bootstrap().await.unwrap();
        cluster
            .wait_until_leader(Duration::from_secs(10))
            .await
            .unwrap();
        // `wait_until_leader` can return before the bootstrap membership entry
        // is committed locally, and `ensure_initial_owner` fails closed on an
        // empty Active set. Wait for the membership to be observable so this
        // test is not flaky under load.
        wait_for_membership(&[&cluster], 1).await;
        let committed = cluster
            .ensure_initial_owner(&instance, &node_id, UnixMicros::new(1))
            .await
            .unwrap();
        assert_eq!(committed.owner, node_id);
        // Persist a few Raft log entries beyond the initial state.
        for _ in 0..5 {
            cluster
                .renew_lease(&instance, &node_id, Epoch::INITIAL, UnixMicros::new(2))
                .await
                .unwrap();
        }
        cluster.shutdown().await;
    }

    // Reopen the same data directory: Raft state, log and state machine must
    // recover without re-initialisation.
    let cluster = ClusterNode::start(config).await.unwrap();
    cluster.attach_host(TestHost::new("node-a") as Arc<dyn NodeHost>);
    cluster
        .wait_for_leader(Duration::from_secs(10))
        .await
        .unwrap();
    cluster.bootstrap().await.unwrap();
    let state = cluster
        .read_control_state(&instance)
        .await
        .unwrap()
        .expect("control state recovered after restart");
    assert_eq!(state.committed().owner, node_id);
    assert_eq!(state.committed().epoch, Epoch::INITIAL);
    // The restarted node is still a functioning Raft member.
    let members = cluster.active_membership().unwrap();
    assert!(members.contains(&node_id));
    assert_eq!(members.len(), 1);
    cluster
        .renew_lease(&instance, &node_id, Epoch::INITIAL, UnixMicros::new(3))
        .await
        .unwrap();
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_node_failure_takeover_after_lease_and_skew() {
    let secret_a = generate_secret_key();
    let secret_b = generate_secret_key();
    let secret_c = generate_secret_key();
    let endpoint_a = endpoint_id_from_secret(&secret_a);
    let endpoint_b = endpoint_id_from_secret(&secret_b);
    let endpoint_c = endpoint_id_from_secret(&secret_c);
    let node_a = NodeId::new("node-a").unwrap();
    let node_b = NodeId::new("node-b").unwrap();
    let node_c = NodeId::new("node-c").unwrap();

    let a = node_with_ttl("node-a", secret_a, None, 400_000, 10_000).await;
    let b = node_with_ttl("node-b", secret_b, None, 400_000, 10_000).await;
    let c = node_with_ttl("node-c", secret_c, None, 400_000, 10_000).await;
    let a_addrs = a.direct_addrs();
    let b_addrs = b.direct_addrs();
    let c_addrs = c.direct_addrs();
    a.register_peer(&node_b, &endpoint_b, &b_addrs).unwrap();
    a.register_peer(&node_c, &endpoint_c, &c_addrs).unwrap();
    b.register_peer(&node_a, &endpoint_a, &a_addrs).unwrap();
    b.register_peer(&node_c, &endpoint_c, &c_addrs).unwrap();
    c.register_peer(&node_a, &endpoint_a, &a_addrs).unwrap();
    c.register_peer(&node_b, &endpoint_b, &b_addrs).unwrap();

    a.bootstrap().await.unwrap();
    a.wait_until_leader(Duration::from_secs(10)).await.unwrap();
    a.add_member(node_b.clone(), &endpoint_b, &b_addrs)
        .await
        .unwrap();
    a.add_member(node_c.clone(), &endpoint_c, &c_addrs)
        .await
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        if b.active_membership().map(|m| m.len()).unwrap_or(0) == 3
            && c.active_membership().map(|m| m.len()).unwrap_or(0) == 3
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "three-node membership did not converge"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let instance = InstanceId::parse("takeover-demo").unwrap();
    let initial = a
        .ensure_initial_owner(&instance, &node_a, UnixMicros::new(1))
        .await
        .unwrap();
    // Simulate sudden failure of the owner A.
    a.shutdown().await;
    drop(a);

    // The remaining two nodes still have a quorum and elect a leader among
    // themselves (A is gone).
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let leader_b = b.cluster_info().await.leader;
        let leader_c = c.cluster_info().await.leader;
        let leader = leader_b.or(leader_c);
        if leader.is_some() && leader != Some(node_a.clone()) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "quorum did not elect a new leader after owner failure"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // Wait past lease_until + 2 * max_skew (lease TTL is 400ms in this test).
    tokio::time::sleep(Duration::from_millis(900)).await;
    assert!(
        !initial.takeover_allowed_at(UnixMicros::new(1), 10_000),
        "takeover must not be allowed before the lease and skew window"
    );

    // B performs the failure takeover and activates from replicated state.
    let takeover = b.try_takeover(&instance).await.unwrap();
    let committed = takeover.expect("takeover should commit after lease expiry");
    assert_eq!(committed.owner, node_b);
    assert_eq!(committed.epoch.get(), 2);
    let observed = c.read_control_state(&instance).await.unwrap().unwrap();
    assert_eq!(observed.committed().owner, node_b);
    assert!(observed.handoff().is_none());

    b.shutdown().await;
    c.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_node_strict_replication_requires_majority() {
    let secret_a = generate_secret_key();
    let secret_b = generate_secret_key();
    let secret_c = generate_secret_key();
    let endpoint_a = endpoint_id_from_secret(&secret_a);
    let endpoint_b = endpoint_id_from_secret(&secret_b);
    let endpoint_c = endpoint_id_from_secret(&secret_c);
    let node_a = NodeId::new("node-a").unwrap();
    let node_b = NodeId::new("node-b").unwrap();
    let node_c = NodeId::new("node-c").unwrap();
    let a = node("node-a", secret_a, None).await;
    let b = node("node-b", secret_b, None).await;
    let c = node("node-c", secret_c, None).await;
    let a_addrs = a.direct_addrs();
    let b_addrs = b.direct_addrs();
    let c_addrs = c.direct_addrs();
    a.register_peer(&node_b, &endpoint_b, &b_addrs).unwrap();
    a.register_peer(&node_c, &endpoint_c, &c_addrs).unwrap();
    b.register_peer(&node_a, &endpoint_a, &a_addrs).unwrap();
    b.register_peer(&node_c, &endpoint_c, &c_addrs).unwrap();
    c.register_peer(&node_a, &endpoint_a, &a_addrs).unwrap();
    c.register_peer(&node_b, &endpoint_b, &b_addrs).unwrap();
    a.bootstrap().await.unwrap();
    a.wait_until_leader(Duration::from_secs(10)).await.unwrap();
    a.add_member(node_b.clone(), &endpoint_b, &b_addrs)
        .await
        .unwrap();
    a.add_member(node_c.clone(), &endpoint_c, &c_addrs)
        .await
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        if a.active_membership().map(|m| m.len()).unwrap_or(0) == 3
            && b.active_membership().map(|m| m.len()).unwrap_or(0) == 3
            && c.active_membership().map(|m| m.len()).unwrap_or(0) == 3
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "three-node membership did not converge"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let instance = InstanceId::parse("strict-quorum").unwrap();
    let committed = a
        .ensure_initial_owner(&instance, &node_a, UnixMicros::new(1))
        .await
        .unwrap();
    let delta = systemw_domain::KvDelta::new(vec![systemw_domain::KvMutation::Put {
        key: "k".to_owned(),
        value: b"v".to_vec(),
    }]);

    // One follower down: self + one peer still form a majority (2/3).
    c.shutdown().await;
    drop(c);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        if a.replicate_checkpoint(&instance, committed.epoch, 1, &delta, None)
            .await
            .is_ok()
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "strict replication should succeed with one follower down"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Two followers down: no peer ACK is possible, so strict replication fails.
    b.shutdown().await;
    drop(b);
    let failed = a
        .replicate_checkpoint(&instance, committed.epoch, 2, &delta, None)
        .await;
    assert!(
        failed.is_err(),
        "strict replication must fail without a quorum of peer ACKs"
    );

    a.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn new_follower_receives_full_snapshot_after_log_purge() {
    let secret_a = generate_secret_key();
    let secret_b = generate_secret_key();
    let secret_c = generate_secret_key();
    let endpoint_a = endpoint_id_from_secret(&secret_a);
    let endpoint_b = endpoint_id_from_secret(&secret_b);
    let endpoint_c = endpoint_id_from_secret(&secret_c);
    let node_a = NodeId::new("node-a").unwrap();
    let node_b = NodeId::new("node-b").unwrap();
    let node_c = NodeId::new("node-c").unwrap();
    let a = node_with_options("node-a", secret_a, None, 30_000_000, 1_000, Some(4)).await;
    let b = node("node-b", secret_b, None).await;
    let c = node("node-c", secret_c, None).await;
    let a_addrs = a.direct_addrs();
    let b_addrs = b.direct_addrs();
    let c_addrs = c.direct_addrs();
    a.register_peer(&node_b, &endpoint_b, &b_addrs).unwrap();
    b.register_peer(&node_a, &endpoint_a, &a_addrs).unwrap();
    a.bootstrap().await.unwrap();
    a.wait_until_leader(Duration::from_secs(10)).await.unwrap();
    a.add_member(node_b.clone(), &endpoint_b, &b_addrs)
        .await
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        if a.active_membership().map(|m| m.len()).unwrap_or(0) == 2
            && b.active_membership().map(|m| m.len()).unwrap_or(0) == 2
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "membership did not converge"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let instance = InstanceId::parse("snapshot-demo").unwrap();
    a.ensure_initial_owner(&instance, &node_a, UnixMicros::new(1))
        .await
        .unwrap();
    // Generate enough Raft log entries to trigger snapshots and log purge.
    for i in 0..20u64 {
        a.renew_lease(&instance, &node_a, Epoch::INITIAL, UnixMicros::new(10 + i))
            .await
            .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(300)).await;

    a.register_peer(&node_c, &endpoint_c, &c_addrs).unwrap();
    c.register_peer(&node_a, &endpoint_a, &a_addrs).unwrap();
    c.register_peer(&node_b, &endpoint_b, &b_addrs).unwrap();
    a.add_member(node_c.clone(), &endpoint_c, &c_addrs)
        .await
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    loop {
        if c.active_membership().map(|m| m.len()).unwrap_or(0) == 3 {
            let seen = c.read_control(&instance).await.unwrap();
            assert_eq!(seen.map(|control| control.owner), Some(node_a.clone()));
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "new follower did not catch up via full snapshot"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    a.shutdown().await;
    b.shutdown().await;
    c.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dynamically_joined_nodes_reconverge_after_both_restart() {
    let secret_a = generate_secret_key();
    let secret_b = generate_secret_key();
    let endpoint_a = endpoint_id_from_secret(&secret_a);
    let endpoint_b = endpoint_id_from_secret(&secret_b);
    // The domain node id is the Iroh endpoint id, as production uses, so the
    // `endpoint_addr_from_id` fallback can resolve a voter by node id once the
    // volatile peer directory is gone.
    let node_a = NodeId::new(endpoint_a.clone()).unwrap();
    let node_b = NodeId::new(endpoint_b.clone()).unwrap();
    let dir_a = tempfile::tempdir().unwrap().keep();
    let dir_b = tempfile::tempdir().unwrap().keep();
    // No `--cluster-peer` entries: the only way either node learns the other is
    // the dynamic join below. That is exactly what the restart has to survive.
    let config_a = ClusterConfig::new(node_a.clone(), dir_a)
        .with_listen_addr("127.0.0.1:0".parse().unwrap())
        .with_secret_key(secret_a);
    let config_b = ClusterConfig::new(node_b.clone(), dir_b)
        .with_listen_addr("127.0.0.1:0".parse().unwrap())
        .with_secret_key(secret_b);
    let instance = InstanceId::parse("dynamic-restart").unwrap();

    {
        let a = start_with_config(config_a.clone(), &endpoint_a).await;
        let b = start_with_config(config_b.clone(), &endpoint_b).await;
        let a_addrs = a.direct_addrs();
        let b_addrs = b.direct_addrs();
        a.register_peer(&node_b, &endpoint_b, &b_addrs).unwrap();
        b.register_peer(&node_a, &endpoint_a, &a_addrs).unwrap();
        a.bootstrap().await.unwrap();
        a.wait_until_leader(Duration::from_secs(10)).await.unwrap();
        a.add_member(node_b.clone(), &endpoint_b, &b_addrs)
            .await
            .unwrap();
        wait_for_membership(&[&a, &b], 2).await;
        a.ensure_initial_owner(&instance, &node_a, UnixMicros::new(1))
            .await
            .unwrap();
        a.shutdown().await;
        b.shutdown().await;
    }

    // Both nodes restart from the same data dirs, still with no static peers.
    // Raft remembers both as voters, so this checks that the durable membership
    // and the state machine survive a full restart of the cluster.
    let a = start_with_config(config_a, &endpoint_a).await;
    let b = start_with_config(config_b, &endpoint_b).await;
    // The restarted endpoints get fresh `127.0.0.1:0` ports, so the test
    // re-supplies the current addresses (an operator's out-of-band address
    // book). It cannot rely on `endpoint_addr_from_id` alone: the Raft
    // `BasicNode` address is only the endpoint id, and with discovery disabled
    // an id-only `EndpointAddr` carries no transport address, so Iroh refuses
    // to dial it. See the report for the one-line src change that would make
    // the pure fallback path work offline.
    let a_addrs = a.direct_addrs();
    let b_addrs = b.direct_addrs();
    a.register_peer(&node_b, &endpoint_b, &b_addrs).unwrap();
    b.register_peer(&node_a, &endpoint_a, &a_addrs).unwrap();
    let leader = a.wait_for_leader(Duration::from_secs(20)).await.unwrap();
    wait_for_membership(&[&a, &b], 2).await;

    // The follower can still reach the leader over the control ALPN and read
    // the committed control state that was written before the restart.
    let follower = if leader == node_a { &b } else { &a };
    let seen = follower.read_control(&instance).await.unwrap();
    assert_eq!(seen.map(|control| control.owner), Some(node_a.clone()));

    a.shutdown().await;
    b.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removed_node_stays_removed_after_the_leader_restarts() {
    let secret_a = generate_secret_key();
    let secret_b = generate_secret_key();
    let endpoint_a = endpoint_id_from_secret(&secret_a);
    let endpoint_b = endpoint_id_from_secret(&secret_b);
    let node_a = NodeId::new("node-a").unwrap();
    let node_b = NodeId::new("node-b").unwrap();
    let dir_a = tempfile::tempdir().unwrap().keep();
    let config_a = ClusterConfig::new(node_a.clone(), dir_a)
        .with_listen_addr("127.0.0.1:0".parse().unwrap())
        .with_secret_key(secret_a);

    let b = node("node-b", secret_b, None).await;
    let a = start_with_config(config_a.clone(), "node-a").await;
    let a_addrs = a.direct_addrs();
    let b_addrs = b.direct_addrs();
    a.register_peer(&node_b, &endpoint_b, &b_addrs).unwrap();
    b.register_peer(&node_a, &endpoint_a, &a_addrs).unwrap();
    a.bootstrap().await.unwrap();
    a.wait_until_leader(Duration::from_secs(10)).await.unwrap();
    a.add_member(node_b.clone(), &endpoint_b, &b_addrs)
        .await
        .unwrap();
    wait_for_membership(&[&a, &b], 2).await;

    a.remove_member(&node_b).await.unwrap();
    wait_for_membership(&[&a], 1).await;
    assert!(b.join(&node_a).await.is_err());

    // Restart the leader. Its in-memory removed set is gone; before the A5 fix
    // the set was empty here and B could re-join straight back into Active.
    a.shutdown().await;
    drop(a);
    let a = start_with_config(config_a, "node-a").await;
    let a_addrs = a.direct_addrs();
    a.register_peer(&node_b, &endpoint_b, &b_addrs).unwrap();
    b.register_peer(&node_a, &endpoint_a, &a_addrs).unwrap();
    a.wait_for_leader(Duration::from_secs(15)).await.unwrap();
    assert_eq!(a.active_membership().unwrap().len(), 1);

    let error = b
        .join(&node_a)
        .await
        .expect_err("a removed node must not re-join after the leader restarted");
    assert!(
        error.to_string().contains("removed"),
        "the denial must come from the committed removed set, got: {error}"
    );
    assert_eq!(a.active_membership().unwrap().len(), 1);

    a.shutdown().await;
    b.shutdown().await;
}

/// Covers the retry path in `ClusterNode::join`: the caller retries when its
/// reply is lost, so a second `join` from an already-Active node must succeed
/// and must not disturb the membership. This is what makes the retry loop safe;
/// it does not discriminate the leader-side short-circuit for an existing
/// member (the underlying learner add / configuration change are themselves
/// idempotent, and this test passes with that short-circuit removed).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn joining_an_existing_member_is_idempotent() {
    let secret_a = generate_secret_key();
    let secret_b = generate_secret_key();
    let endpoint_a = endpoint_id_from_secret(&secret_a);
    let endpoint_b = endpoint_id_from_secret(&secret_b);
    let node_a = NodeId::new("node-a").unwrap();
    let node_b = NodeId::new("node-b").unwrap();

    let a = node("node-a", secret_a, None).await;
    let b = node("node-b", secret_b, None).await;
    let a_addrs = a.direct_addrs();
    let b_addrs = b.direct_addrs();
    a.register_peer(&node_b, &endpoint_b, &b_addrs).unwrap();
    b.register_peer(&node_a, &endpoint_a, &a_addrs).unwrap();
    a.bootstrap().await.unwrap();
    a.wait_until_leader(Duration::from_secs(10)).await.unwrap();

    b.join(&node_a).await.unwrap();
    wait_for_membership(&[&a, &b], 2).await;

    b.join(&node_a)
        .await
        .expect("a repeated join from an Active member must succeed");
    wait_for_membership(&[&a, &b], 2).await;
    assert_eq!(a.active_membership().unwrap().len(), 2);
    assert_eq!(b.active_membership().unwrap().len(), 2);

    a.shutdown().await;
    b.shutdown().await;
}

/// A join that names a *follower* must follow the `NotLeader` hint the follower
/// replies with.
///
/// A restarted node joins through the `--cluster-join` target from its config,
/// which may not be the leader any more: leadership can move while the node is
/// down. Before this, `join` retried the same follower every second until
/// `join_timeout` (90 s), so the node's startup blocked for the whole budget
/// even though the reply already named the leader.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn join_through_a_follower_follows_the_leader_hint() {
    let secret_a = generate_secret_key();
    let secret_b = generate_secret_key();
    let secret_c = generate_secret_key();
    let endpoint_a = endpoint_id_from_secret(&secret_a);
    let endpoint_b = endpoint_id_from_secret(&secret_b);
    let endpoint_c = endpoint_id_from_secret(&secret_c);
    let node_a = NodeId::new("node-a").unwrap();
    let node_b = NodeId::new("node-b").unwrap();
    let node_c = NodeId::new("node-c").unwrap();

    let a = node("node-a", secret_a, None).await;
    let b = node("node-b", secret_b, None).await;
    let c = node("node-c", secret_c, None).await;
    let a_addrs = a.direct_addrs();
    let b_addrs = b.direct_addrs();
    let c_addrs = c.direct_addrs();
    // Every node knows every other, so the hint is resolvable without discovery.
    a.register_peer(&node_b, &endpoint_b, &b_addrs).unwrap();
    a.register_peer(&node_c, &endpoint_c, &c_addrs).unwrap();
    b.register_peer(&node_a, &endpoint_a, &a_addrs).unwrap();
    b.register_peer(&node_c, &endpoint_c, &c_addrs).unwrap();
    c.register_peer(&node_a, &endpoint_a, &a_addrs).unwrap();
    c.register_peer(&node_b, &endpoint_b, &b_addrs).unwrap();
    a.bootstrap().await.unwrap();
    a.wait_until_leader(Duration::from_secs(10)).await.unwrap();
    b.join(&node_a).await.unwrap();
    wait_for_membership(&[&a, &b], 2).await;

    // C joins through B, which is a follower: B answers `NotLeader(node-a)`.
    let started = std::time::Instant::now();
    c.join(&node_b).await.unwrap();
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(20),
        "join through a follower took {elapsed:?}; the leader hint was not followed"
    );
    wait_for_membership(&[&a, &b, &c], 3).await;

    a.shutdown().await;
    b.shutdown().await;
    c.shutdown().await;
}

/// Drives a handoff to the `Committed` stage without activating the target —
/// exactly the state left behind when the target dies after the Commit.
async fn commit_handoff_without_activation(
    leader: &Arc<ClusterNode>,
    instance: &InstanceId,
    from: &NodeId,
    to: &NodeId,
) -> CommittedControl {
    let observed = leader
        .read_control_state(instance)
        .await
        .unwrap()
        .unwrap()
        .committed()
        .clone();
    leader
        .begin_handoff(instance, from, to, &observed, UnixMicros::new(10))
        .await
        .unwrap();
    leader.finish_drain(instance, from).await.unwrap();
    leader.stage_bundle(instance, to).await.unwrap();
    leader.commit_handoff(instance, &observed).await.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn force_release_recovers_a_committed_handoff() {
    let secret_a = generate_secret_key();
    let secret_b = generate_secret_key();
    let endpoint_a = endpoint_id_from_secret(&secret_a);
    let endpoint_b = endpoint_id_from_secret(&secret_b);
    let node_a = NodeId::new("node-a").unwrap();
    let node_b = NodeId::new("node-b").unwrap();

    let a = node("node-a", secret_a, None).await;
    let b = node("node-b", secret_b, None).await;
    let a_addrs = a.direct_addrs();
    let b_addrs = b.direct_addrs();
    a.register_peer(&node_b, &endpoint_b, &b_addrs).unwrap();
    b.register_peer(&node_a, &endpoint_a, &a_addrs).unwrap();
    a.bootstrap().await.unwrap();
    a.wait_until_leader(Duration::from_secs(10)).await.unwrap();
    a.add_member(node_b.clone(), &endpoint_b, &b_addrs)
        .await
        .unwrap();
    wait_for_membership(&[&a, &b], 2).await;

    // No handoff in progress: the recovery must refuse rather than move a
    // healthy owner's instance.
    let idle = InstanceId::parse("idle-instance").unwrap();
    a.ensure_initial_owner(&idle, &node_a, UnixMicros::new(1))
        .await
        .unwrap();
    let error = a
        .force_release_handoff(&idle, None)
        .await
        .expect_err("a missing handoff must be rejected");
    assert!(error.to_string().contains("no handoff"), "got: {error}");

    // A pre-Commit handoff is not a forced release: abort or wait instead.
    let draining = InstanceId::parse("draining-instance").unwrap();
    a.ensure_initial_owner(&draining, &node_a, UnixMicros::new(1))
        .await
        .unwrap();
    let observed = a
        .read_control_state(&draining)
        .await
        .unwrap()
        .unwrap()
        .committed()
        .clone();
    a.begin_handoff(&draining, &node_a, &node_b, &observed, UnixMicros::new(10))
        .await
        .unwrap();
    let error = a
        .force_release_handoff(&draining, None)
        .await
        .expect_err("a pre-commit handoff must be rejected");
    assert!(error.to_string().contains("not committed"), "got: {error}");
    a.abort_handoff(&draining, &observed).await.unwrap();

    // Committed but never activated because the target is gone. The recovery
    // returns ownership to the source (the default choice) at a new epoch.
    let stuck = InstanceId::parse("stuck-instance").unwrap();
    a.ensure_initial_owner(&stuck, &node_a, UnixMicros::new(1))
        .await
        .unwrap();
    let committed = commit_handoff_without_activation(&a, &stuck, &node_a, &node_b).await;
    assert_eq!(committed.owner, node_b);
    assert_eq!(committed.epoch, Epoch::new(2).unwrap());

    // The stuck handoff blocks removing the node it belongs to (the owner B or
    // the source A); this is the deadlock the recovery path exists to break.
    assert!(
        a.remove_member(&node_b).await.is_err(),
        "a node in a committed handoff must not be removable yet"
    );

    let released = a.force_release_handoff(&stuck, None).await.unwrap();
    assert_eq!(
        released.owner, node_a,
        "the source is the default new owner"
    );
    assert_eq!(released.epoch, Epoch::new(3).unwrap());
    let state = a.read_control_state(&stuck).await.unwrap().unwrap();
    assert!(state.is_running_normally());
    assert_eq!(state.committed().owner, node_a);
    assert_eq!(state.committed().epoch, Epoch::new(3).unwrap());

    // An explicit new owner is honoured.
    let stuck_two = InstanceId::parse("stuck-two").unwrap();
    a.ensure_initial_owner(&stuck_two, &node_a, UnixMicros::new(1))
        .await
        .unwrap();
    commit_handoff_without_activation(&a, &stuck_two, &node_a, &node_b).await;
    let released = a
        .force_release_handoff(&stuck_two, Some(node_b.clone()))
        .await
        .unwrap();
    assert_eq!(released.owner, node_b);
    assert_eq!(released.epoch, Epoch::new(3).unwrap());

    // A target that is not an Active member is rejected.
    let outside = NodeId::new("node-c").unwrap();
    let stuck_three = InstanceId::parse("stuck-three").unwrap();
    a.ensure_initial_owner(&stuck_three, &node_a, UnixMicros::new(1))
        .await
        .unwrap();
    commit_handoff_without_activation(&a, &stuck_three, &node_a, &node_b).await;
    let error = a
        .force_release_handoff(&stuck_three, Some(outside))
        .await
        .expect_err("a non-member new owner must be rejected");
    assert!(error.to_string().contains("active member"), "got: {error}");

    a.shutdown().await;
    b.shutdown().await;
}

/// A forced release run from a node that is *not* the new owner must still
/// start the instance on the new owner.
///
/// `ForceTakeover` clears the handoff, so the new owner's own recovery path can
/// never recognise the instance as a stuck handoff: if the releasing node only
/// moved ownership and walked away, the committed state would claim the new
/// owner has the instance while its host was never told to start it. The
/// regression is that `activate_forced_owner` ignored an owner other than
/// itself, so `state.active` on the new owner stayed empty.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn force_release_from_a_non_owner_activates_the_new_owner() {
    let secret_a = generate_secret_key();
    let secret_b = generate_secret_key();
    let endpoint_a = endpoint_id_from_secret(&secret_a);
    let endpoint_b = endpoint_id_from_secret(&secret_b);
    let node_a = NodeId::new("node-a").unwrap();
    let node_b = NodeId::new("node-b").unwrap();

    // Keep B's host so the test can observe the actual activation, not just the
    // committed control state.
    let (a, _host_a) = node_and_host("node-a", secret_a, None, 30_000_000, 1_000_000, None).await;
    let (b, host_b) = node_and_host("node-b", secret_b, None, 30_000_000, 1_000_000, None).await;
    let a_addrs = a.direct_addrs();
    let b_addrs = b.direct_addrs();
    a.register_peer(&node_b, &endpoint_b, &b_addrs).unwrap();
    b.register_peer(&node_a, &endpoint_a, &a_addrs).unwrap();
    a.bootstrap().await.unwrap();
    a.wait_until_leader(Duration::from_secs(10)).await.unwrap();
    a.add_member(node_b.clone(), &endpoint_b, &b_addrs)
        .await
        .unwrap();
    wait_for_membership(&[&a, &b], 2).await;

    let instance = InstanceId::parse("forced-owner").unwrap();
    a.ensure_initial_owner(&instance, &node_a, UnixMicros::new(1))
        .await
        .unwrap();

    // A -> B handoff driven to `Committed` without activating: B owns the
    // instance in the control plane but has never run it.
    let committed = commit_handoff_without_activation(&a, &instance, &node_a, &node_b).await;
    assert_eq!(committed.owner, node_b);
    assert_eq!(committed.epoch, Epoch::new(2).unwrap());
    assert!(
        host_b.state.lock().unwrap().active.get(&instance).is_none(),
        "the handoff target must not be active before the forced release"
    );

    // Force the release from A. A is the leader (so it can propose
    // `ForceTakeover`) but is deliberately *not* the new owner: the default
    // would return the instance to the handoff source A, so B is named
    // explicitly. A must therefore tell B to activate.
    a.wait_until_leader(Duration::from_secs(10)).await.unwrap();
    let released = a
        .force_release_handoff(&instance, Some(node_b.clone()))
        .await
        .unwrap();
    assert_eq!(released.owner, node_b);
    assert_eq!(released.epoch, Epoch::new(3).unwrap());

    // The decisive assertion: B really ran `activate_instance` at the new
    // epoch. Before the fix A returned success without contacting B, so B's
    // `active` map stayed empty while the committed state named B as owner.
    let active = host_b.state.lock().unwrap().active.get(&instance).copied();
    assert_eq!(
        active,
        Some(Epoch::new(3).unwrap()),
        "the new owner B must have been told to activate the instance"
    );

    let state = a.read_control_state(&instance).await.unwrap().unwrap();
    assert!(state.is_running_normally());
    assert_eq!(state.committed().owner, node_b);
    assert_eq!(state.committed().epoch, Epoch::new(3).unwrap());

    a.shutdown().await;
    b.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remove_member_ignores_an_unrelated_handoff() {
    let secret_a = generate_secret_key();
    let secret_b = generate_secret_key();
    let secret_c = generate_secret_key();
    let endpoint_a = endpoint_id_from_secret(&secret_a);
    let endpoint_b = endpoint_id_from_secret(&secret_b);
    let endpoint_c = endpoint_id_from_secret(&secret_c);
    let node_a = NodeId::new("node-a").unwrap();
    let node_b = NodeId::new("node-b").unwrap();
    let node_c = NodeId::new("node-c").unwrap();

    let a = node("node-a", secret_a, None).await;
    let b = node("node-b", secret_b, None).await;
    let c = node("node-c", secret_c, None).await;
    let a_addrs = a.direct_addrs();
    let b_addrs = b.direct_addrs();
    let c_addrs = c.direct_addrs();
    a.register_peer(&node_b, &endpoint_b, &b_addrs).unwrap();
    a.register_peer(&node_c, &endpoint_c, &c_addrs).unwrap();
    b.register_peer(&node_a, &endpoint_a, &a_addrs).unwrap();
    c.register_peer(&node_a, &endpoint_a, &a_addrs).unwrap();
    a.bootstrap().await.unwrap();
    a.wait_until_leader(Duration::from_secs(10)).await.unwrap();
    a.add_member(node_b.clone(), &endpoint_b, &b_addrs)
        .await
        .unwrap();
    a.add_member(node_c.clone(), &endpoint_c, &c_addrs)
        .await
        .unwrap();
    wait_for_membership(&[&a, &b, &c], 3).await;

    // Put an instance into an in-progress A -> B handoff.
    let instance = InstanceId::parse("handoff-on-ab").unwrap();
    a.ensure_initial_owner(&instance, &node_a, UnixMicros::new(1))
        .await
        .unwrap();
    let observed = a
        .read_control_state(&instance)
        .await
        .unwrap()
        .unwrap()
        .committed()
        .clone();
    a.begin_handoff(&instance, &node_a, &node_b, &observed, UnixMicros::new(10))
        .await
        .unwrap();

    // C is not part of that handoff, so it must still be removable. Before the
    // guard relaxation, any in-progress handoff blocked every membership
    // change, which is what made a lost target unrecoverable.
    a.remove_member(&node_c).await.unwrap();
    wait_for_membership(&[&a, &b], 2).await;

    a.shutdown().await;
    b.shutdown().await;
    c.shutdown().await;
}

/// A dynamically joined node must be registered on existing followers, not
/// only on the leader that ran the join.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_learns_a_dynamically_joined_peer() {
    let secret_a = generate_secret_key();
    let secret_b = generate_secret_key();
    let secret_c = generate_secret_key();
    let endpoint_a = endpoint_id_from_secret(&secret_a);
    let endpoint_b = endpoint_id_from_secret(&secret_b);
    let endpoint_c = endpoint_id_from_secret(&secret_c);
    let node_a = NodeId::new("node-a").unwrap();
    let node_b = NodeId::new("node-b").unwrap();
    let node_c = NodeId::new("node-c").unwrap();

    let a = node("node-a", secret_a, None).await;
    let b = node("node-b", secret_b, None).await;
    let c = node("node-c", secret_c, None).await;
    let a_addrs = a.direct_addrs();
    let b_addrs = b.direct_addrs();
    let c_addrs = c.direct_addrs();
    a.register_peer(&node_b, &endpoint_b, &b_addrs).unwrap();
    a.register_peer(&node_c, &endpoint_c, &c_addrs).unwrap();
    b.register_peer(&node_a, &endpoint_a, &a_addrs).unwrap();
    c.register_peer(&node_a, &endpoint_a, &a_addrs).unwrap();

    a.bootstrap().await.unwrap();
    a.wait_until_leader(Duration::from_secs(10)).await.unwrap();
    b.join(&node_a).await.unwrap();
    wait_for_membership(&[&a, &b], 2).await;
    // Make sure B already knows A as the leader before C joins: a follower
    // accepts the registration from its current leader.
    b.wait_for_leader(Duration::from_secs(10)).await.unwrap();

    c.join(&node_a).await.unwrap();
    wait_for_membership(&[&a, &b, &c], 3).await;

    let info = b.cluster_info().await;
    let learned = info
        .peers
        .iter()
        .any(|peer| peer.node_id == node_c && peer.endpoint_id == endpoint_c);
    assert!(
        learned,
        "follower B must learn the dynamically joined peer C; peers={:?}",
        info.peers
    );

    a.shutdown().await;
    b.shutdown().await;
    c.shutdown().await;
}

/// A follower that forwards a forced release must not activate the new owner a
/// second time (and must not fail because the leader already did).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn force_release_from_a_follower_does_not_activate_twice() {
    let secret_a = generate_secret_key();
    let secret_b = generate_secret_key();
    let endpoint_a = endpoint_id_from_secret(&secret_a);
    let endpoint_b = endpoint_id_from_secret(&secret_b);
    let node_a = NodeId::new("node-a").unwrap();
    let node_b = NodeId::new("node-b").unwrap();

    let (a, host_a) = node_and_host("node-a", secret_a, None, 30_000_000, 1_000_000, None).await;
    let (b, _host_b) = node_and_host("node-b", secret_b, None, 30_000_000, 1_000_000, None).await;
    let a_addrs = a.direct_addrs();
    let b_addrs = b.direct_addrs();
    a.register_peer(&node_b, &endpoint_b, &b_addrs).unwrap();
    b.register_peer(&node_a, &endpoint_a, &a_addrs).unwrap();
    a.bootstrap().await.unwrap();
    a.wait_until_leader(Duration::from_secs(10)).await.unwrap();
    a.add_member(node_b.clone(), &endpoint_b, &b_addrs)
        .await
        .unwrap();
    wait_for_membership(&[&a, &b], 2).await;

    let instance = InstanceId::parse("follower-force-release").unwrap();
    a.ensure_initial_owner(&instance, &node_a, UnixMicros::new(1))
        .await
        .unwrap();
    commit_handoff_without_activation(&a, &instance, &node_a, &node_b).await;

    // B is the follower and the handoff target. It forwards the forced release
    // to leader A, which activates the chosen new owner A.
    b.wait_for_leader(Duration::from_secs(10)).await.unwrap();
    let released = b
        .force_release_handoff(&instance, Some(node_a.clone()))
        .await
        .expect("a follower must forward the forced release without a second activation");
    assert_eq!(released.owner, node_a);
    assert_eq!(released.epoch, Epoch::new(3).unwrap());

    let activations: Vec<_> = host_a
        .state
        .lock()
        .unwrap()
        .activations
        .iter()
        .filter(|(activated, _, _)| *activated == instance)
        .cloned()
        .collect();
    assert_eq!(
        activations,
        vec![(instance.clone(), Epoch::new(3).unwrap(), false)],
        "the new owner must be activated exactly once"
    );

    a.shutdown().await;
    b.shutdown().await;
}

/// An unreachable/unhealthy first handoff candidate must not abort the search
/// for a healthy later candidate.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn handoff_tries_later_candidates_after_a_prepare_error() {
    let secret_a = generate_secret_key();
    let secret_b = generate_secret_key();
    let secret_c = generate_secret_key();
    let endpoint_a = endpoint_id_from_secret(&secret_a);
    let endpoint_b = endpoint_id_from_secret(&secret_b);
    let endpoint_c = endpoint_id_from_secret(&secret_c);
    let node_a = NodeId::new("node-a").unwrap();
    let node_b = NodeId::new("node-b").unwrap();
    let node_c = NodeId::new("node-c").unwrap();

    let (a, _host_a) = node_and_host("node-a", secret_a, None, 30_000_000, 1_000_000, None).await;
    let (b, host_b) = node_and_host("node-b", secret_b, None, 30_000_000, 1_000_000, None).await;
    let (c, _host_c) = node_and_host("node-c", secret_c, None, 30_000_000, 1_000_000, None).await;
    let a_addrs = a.direct_addrs();
    let b_addrs = b.direct_addrs();
    let c_addrs = c.direct_addrs();
    a.register_peer(&node_b, &endpoint_b, &b_addrs).unwrap();
    a.register_peer(&node_c, &endpoint_c, &c_addrs).unwrap();
    b.register_peer(&node_a, &endpoint_a, &a_addrs).unwrap();
    c.register_peer(&node_a, &endpoint_a, &a_addrs).unwrap();
    a.bootstrap().await.unwrap();
    a.wait_until_leader(Duration::from_secs(10)).await.unwrap();
    a.add_member(node_b.clone(), &endpoint_b, &b_addrs)
        .await
        .unwrap();
    a.add_member(node_c.clone(), &endpoint_c, &c_addrs)
        .await
        .unwrap();
    wait_for_membership(&[&a, &b, &c], 3).await;

    let instance = InstanceId::parse("candidate-fallback").unwrap();
    a.ensure_initial_owner(&instance, &node_a, UnixMicros::new(1))
        .await
        .unwrap();
    // The first candidate (B, sorted before C) fails Prepare over the
    // transport. Handoff must still reach C.
    host_b.state.lock().unwrap().prepare_errors.insert(
        instance.clone(),
        "simulated prepare transport failure".to_owned(),
    );

    let committed = a
        .handoff(&instance, None)
        .await
        .expect("handoff must try the healthy later candidate");
    assert_eq!(committed.owner, node_c);
    assert_eq!(committed.epoch, Epoch::new(2).unwrap());

    a.shutdown().await;
    b.shutdown().await;
    c.shutdown().await;
}

/// The same Iroh endpoint id must not be rebound to a different node id.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn register_peer_rejects_an_endpoint_id_bound_to_another_node() {
    let secret_a = generate_secret_key();
    let secret_b = generate_secret_key();
    let endpoint_a = endpoint_id_from_secret(&secret_a);
    let endpoint_b = endpoint_id_from_secret(&secret_b);
    let node_b = NodeId::new("node-b").unwrap();
    let node_c = NodeId::new("node-c").unwrap();

    let a = node("node-a", secret_a, None).await;
    let b = node("node-b", secret_b, None).await;
    let a_addrs = a.direct_addrs();
    let b_addrs = b.direct_addrs();
    a.register_peer(&node_b, &endpoint_b, &b_addrs).unwrap();
    b.register_peer(&NodeId::new("node-a").unwrap(), &endpoint_a, &a_addrs)
        .unwrap();
    a.bootstrap().await.unwrap();
    a.wait_until_leader(Duration::from_secs(10)).await.unwrap();
    a.add_member(node_b.clone(), &endpoint_b, &b_addrs)
        .await
        .unwrap();
    wait_for_membership(&[&a, &b], 2).await;

    let error = a
        .add_member(node_c, &endpoint_b, &b_addrs)
        .await
        .expect_err("an endpoint id already bound to node-b must not bind to node-c");
    assert!(
        error.to_string().contains("already bound to node"),
        "got: {error}"
    );

    a.shutdown().await;
    b.shutdown().await;
}

/// A peer that opens a stream and never sends a request must not hold the
/// stream permit forever: the server bounds the read and resets the stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn server_stream_read_timeout_releases_the_permit() {
    use systemw_cluster::transport::{ALPN_CONTROL, read_frame, write_frame};
    use tokio::io::AsyncWriteExt;

    let secret = generate_secret_key();
    let dir = tempfile::tempdir().unwrap().keep();
    let config = ClusterConfig::new(NodeId::new("node-a").unwrap(), dir)
        .with_listen_addr("127.0.0.1:0".parse().unwrap())
        .with_secret_key(secret)
        .with_rpc_timeout(Duration::from_millis(250))
        .with_max_streams(1);
    let a = start_with_config(config, "node-a").await;
    let a_addr = a.endpoint_addr();

    let client_secret = generate_secret_key();
    let client = iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
        .secret_key(iroh::SecretKey::from_bytes(&client_secret))
        .relay_mode(iroh::RelayMode::Disabled)
        .clear_address_lookup()
        .bind()
        .await
        .unwrap();
    let client_id = client.id().to_string();
    a.register_peer(&NodeId::new(client_id.clone()).unwrap(), &client_id, &[])
        .unwrap();
    let connection = client.connect(a_addr, ALPN_CONTROL).await.unwrap();

    // Hold the only stream permit with an incomplete frame: the server reads
    // the length header and then waits for a payload that never arrives.
    let (mut first_send, _first_recv) = connection.open_bi().await.unwrap();
    first_send.write_all(&(64u32).to_be_bytes()).await.unwrap();
    first_send.flush().await.unwrap();
    tokio::time::sleep(Duration::from_millis(800)).await;

    // With the permit still held, this stream would be reset for overload.
    let (mut send, mut recv) = connection.open_bi().await.unwrap();
    write_frame(&mut send, &[0u8]).await.unwrap();
    let reply = tokio::time::timeout(Duration::from_secs(3), read_frame(&mut recv))
        .await
        .expect("the server must accept a new stream after the timed-out one")
        .expect("the new stream must not be rejected as stream overload");
    assert!(!reply.is_empty());

    drop(first_send);
    connection.close(0u32.into(), b"done");
    client.close().await;
    a.shutdown().await;
}
