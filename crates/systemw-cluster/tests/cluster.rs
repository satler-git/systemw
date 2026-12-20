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
        _instance: &InstanceId,
        metadata: Vec<u8>,
        artifacts: Vec<Artifact>,
    ) -> Result<HostReadiness, String> {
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
    cluster.attach_host(host as Arc<dyn NodeHost>);
    cluster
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
