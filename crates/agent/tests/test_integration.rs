use agent::defines::OFFLINE_TIMEOUT_MS;
use agent::orchestrator::Orchestrator;
use agent::system::{CpuInfo, DiskInfo, MemoryInfo, SystemSnapshot};
use mesh::undergrid::{Batch, TaskSpec, task_spec};
use raft::Peer;
use scheduler::NodeResources;
use scheduler::drf::DrfScheduler;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::RwLock;
use tokio::time::sleep;

use agent::client::client_pool::ClientPool;
use agent::node::state::{NodeState, save};
use agent::server::node_agent::NodeAgentService;
use mesh::undergrid::node_agent_server::NodeAgentServer;

// ── Port Allocator ───────────────────────────────────────

static PORT_COUNTER: AtomicU16 = AtomicU16::new(19000);

fn test_token() -> mesh::auth::Token {
    mesh::auth::Token::new(&"t".repeat(32)).unwrap()
}

fn allocate_ports(count: u16) -> Vec<u16> {
    let start = PORT_COUNTER.fetch_add(count, Ordering::SeqCst);
    if start.checked_add(count).is_none() || start + count > 65000 {
        panic!("Port allocator overflow: exhausted available test ports");
    }
    (start..start + count).collect()
}

fn allocate_port() -> u16 {
    allocate_ports(1)[0]
}

// ── Offline Timeout Helpers ──────────────────────────────

async fn backdate_peer_last_seen(
    state: &Arc<RwLock<NodeState>>,
    peer_node_id: &str,
    age: Duration,
) {
    let mut s = state.write().await;
    if let Some(peer) = s.raft.peers.iter_mut().find(|p| p.node_id == peer_node_id) {
        peer.last_seen = Instant::now() - age;
    }
}

fn make_proto_task(id: &str, deps: Vec<&str>) -> TaskSpec {
    TaskSpec {
        id: id.to_string(),
        image: "alpine:latest".to_string(),
        command: vec!["echo".to_string(), "hello".to_string()],
        env: HashMap::new(),
        cpu_cores: 1.0,
        memory_bytes: 512,
        disk_bytes: 1000,
        gpu: false,
        depends_on: deps.into_iter().map(String::from).collect(),
        kind: Some(task_spec::Kind::Batch(Batch { timeout_s: 60 })),
    }
}

// Job tests
fn make_proto_service_task(id: &str, deps: Vec<&str>) -> TaskSpec {
    use mesh::undergrid::{PortMapping as ProtoPortMapping, RestartConfig, Service};

    TaskSpec {
        id: id.to_string(),
        image: "nginx:latest".to_string(),
        command: vec![],
        env: HashMap::new(),
        cpu_cores: 1.0,
        memory_bytes: 512,
        disk_bytes: 1000,
        gpu: false,
        depends_on: deps.into_iter().map(String::from).collect(),
        kind: Some(task_spec::Kind::Service(Service {
            restart_config: Some(RestartConfig {
                policy: 0, // ALWAYS
                max_retries: 0,
            }),
            ports: vec![ProtoPortMapping {
                container_port: 80,
                protocol: "tcp".to_string(),
            }],
        })),
    }
}

fn submit_tasks_to_orchestrator(state: &mut NodeState, job_id: &str, proto_tasks: Vec<TaskSpec>) {
    let task_specs: Vec<runtime::task::TaskSpec> = proto_tasks
        .into_iter()
        .map(|t| runtime::task::TaskSpec::try_from(t).unwrap())
        .collect();
    let task_map: HashMap<String, runtime::task::Task> = task_specs
        .into_iter()
        .map(|spec| {
            let task = runtime::task::Task::new(spec);
            (task.spec.id.clone(), task)
        })
        .collect();
    state
        .orchestrator
        .submit_job(runtime::job::JobSpec {
            id: job_id.to_string(),
            tasks: task_map,
        })
        .unwrap();
}

async fn find_leader_state(n1: &TestNode, n2: &TestNode, n3: &TestNode) -> Arc<RwLock<NodeState>> {
    if matches!(get_role(&n1.state).await, raft::Role::Leader) {
        n1.state.clone()
    } else if matches!(get_role(&n2.state).await, raft::Role::Leader) {
        n2.state.clone()
    } else {
        n3.state.clone()
    }
}

fn gather_test_resources(s: &NodeState) -> Vec<NodeResources> {
    let mut resources = Vec::new();
    if let Some(ref snapshot) = s.last_snapshot {
        resources.push(NodeResources {
            node_id: s.raft.node_id.clone(),
            available_cpu: snapshot.cpu.cpu_cores as f64,
            available_memory_bytes: snapshot.memory.memory_available_bytes,
            available_disk_bytes: snapshot.disk.disk_available_bytes,
            available_gpu: 0,
        });
    }
    for (node_id, snapshot) in &s.peer_resources {
        resources.push(NodeResources {
            node_id: node_id.clone(),
            available_cpu: snapshot.cpu.cpu_cores as f64,
            available_memory_bytes: snapshot.memory.memory_available_bytes,
            available_disk_bytes: snapshot.disk.disk_available_bytes,
            available_gpu: 0,
        });
    }
    resources
}

async fn set_fake_resources(state: &Arc<RwLock<NodeState>>) {
    let mut s = state.write().await;
    let snapshot = SystemSnapshot {
        cpu: CpuInfo {
            cpu_cores: 4,
            cpu_usage_pct: 10.0,
        },
        memory: MemoryInfo {
            memory_total_bytes: 8_000_000,
            memory_available_bytes: 6_000_000,
        },
        disk: DiskInfo {
            disk_total_bytes: 100_000_000,
            disk_available_bytes: 80_000_000,
        },
        gpu: false,
        hostname: "0.0.0.0".to_string(),
    };
    s.last_snapshot = Some(snapshot.clone());

    let peer_ids: Vec<String> = s.raft.peers.iter().map(|p| p.node_id.clone()).collect();
    for peer_id in peer_ids {
        s.peer_resources.insert(peer_id, snapshot.clone());
    }
}

// ── Test Node ────────────────────────────────────────────

struct TestNode {
    state: Arc<RwLock<NodeState>>,
    shutdown_tx: Option<tokio::sync::oneshot::Sender<()>>,
    port: u16,
    node_id: String,
}

async fn start_node(id: &str, port: u16) -> TestNode {
    let state = Arc::new(RwLock::new(NodeState::new(
        id.to_string(),
        "test-host".to_string(),
        "127.0.0.1".to_string(),
        port,
        Orchestrator::new(DrfScheduler),
    )));

    let service = NodeAgentService::new(state.clone(), ClientPool::new(test_token()));
    let addr = format!("127.0.0.1:{}", port).parse().unwrap();

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();

    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(NodeAgentServer::new(service))
            .serve_with_shutdown(addr, async {
                let _ = shutdown_rx.await;
            }),
    );

    sleep(Duration::from_millis(200)).await;

    TestNode {
        state,
        shutdown_tx: Some(shutdown_tx),
        port,
        node_id: id.to_string(),
    }
}

fn shutdown_node(mut node: TestNode) {
    if let Some(tx) = node.shutdown_tx.take() {
        let _ = tx.send(());
    }
}

// ── Peer Wiring ──────────────────────────────────────────

fn make_peer(id: &str, port: u16) -> raft::Peer {
    raft::Peer {
        node_id: id.to_string(),
        hostname: "test".to_string(),
        ip_address: "127.0.0.1".to_string(),
        port: port as u32,
        last_seen: Instant::now(),
        status: raft::Status::Operational,
    }
}

async fn wire_peers(nodes: &[&TestNode]) {
    for node in nodes {
        let mut s = node.state.write().await;
        for other in nodes {
            if other.node_id != node.node_id {
                s.raft.add_peer(make_peer(&other.node_id, other.port));
            }
        }
    }
}

// ── Raft Tick Runner ─────────────────────────────────────

async fn run_raft_ticks(nodes: &[&Arc<RwLock<NodeState>>], pool: &ClientPool, duration: Duration) {
    let start = Instant::now();
    let mut interval = tokio::time::interval(Duration::from_millis(10));
    while start.elapsed() < duration {
        interval.tick().await;
        for state in nodes {
            agent::node::runner::handle_raft_tick(state, pool).await;
        }
    }
}

// ── Assertion Helpers ────────────────────────────────────

async fn count_leaders(states: &[&Arc<RwLock<NodeState>>]) -> usize {
    let mut count = 0;
    for s in states {
        let state = s.read().await;
        if matches!(state.raft.role, raft::Role::Leader) {
            count += 1;
        }
    }
    count
}

async fn get_leader_id(states: &[&Arc<RwLock<NodeState>>]) -> Option<String> {
    for s in states {
        let state = s.read().await;
        if state.raft.leader_id.is_some() {
            return state.raft.leader_id.clone();
        }
    }
    None
}

async fn all_agree_on_leader(states: &[&Arc<RwLock<NodeState>>]) -> bool {
    let mut leader_ids: Vec<Option<String>> = vec![];
    for s in states {
        let state = s.read().await;
        leader_ids.push(state.raft.leader_id.clone());
    }
    let first = &leader_ids[0];
    first.is_some() && leader_ids.iter().all(|id| id == first)
}

async fn all_same_term(states: &[&Arc<RwLock<NodeState>>]) -> bool {
    let mut terms: Vec<u64> = vec![];
    for s in states {
        let state = s.read().await;
        terms.push(state.raft.term);
    }
    terms.windows(2).all(|w| w[0] == w[1])
}

async fn get_role(state: &Arc<RwLock<NodeState>>) -> raft::Role {
    state.read().await.raft.role.clone()
}

async fn get_term(state: &Arc<RwLock<NodeState>>) -> u64 {
    state.read().await.raft.term
}

async fn get_node_id(state: &Arc<RwLock<NodeState>>) -> String {
    state.read().await.raft.node_id.clone()
}

async fn get_peers(state: &Arc<RwLock<NodeState>>) -> Vec<Peer> {
    state.read().await.raft.peers.clone()
}

// ═══════════════════════════════════════════════════════════
// SINGLE NODE
// ═══════════════════════════════════════════════════════════

#[tokio::test]
async fn single_node_elects_itself() {
    let port = allocate_port();
    let n = start_node("solo", port).await;
    let pool = ClientPool::new(test_token());

    run_raft_ticks(&[&n.state], &pool, Duration::from_millis(1500)).await;

    assert!(matches!(get_role(&n.state).await, raft::Role::Leader));
    assert_eq!(get_leader_id(&[&n.state]).await, Some("solo".to_string()));

    shutdown_node(n);
}

#[tokio::test]
async fn single_node_stays_leader_over_time() {
    let port = allocate_port();
    let n = start_node("solo", port).await;
    let pool = ClientPool::new(test_token());

    run_raft_ticks(&[&n.state], &pool, Duration::from_secs(3)).await;

    assert!(matches!(get_role(&n.state).await, raft::Role::Leader));
    // Term should be 1 - elected once, no re-elections
    assert_eq!(get_term(&n.state).await, 1);

    shutdown_node(n);
}

// ═══════════════════════════════════════════════════════════
// TWO NODE CLUSTER
// ═══════════════════════════════════════════════════════════

#[tokio::test]
async fn two_nodes_elect_one_leader() {
    let ports = allocate_ports(2);
    let n1 = start_node("A", ports[0]).await;
    let n2 = start_node("B", ports[1]).await;
    let pool = ClientPool::new(test_token());

    wire_peers(&[&n1, &n2]).await;

    run_raft_ticks(&[&n1.state, &n2.state], &pool, Duration::from_secs(2)).await;

    let states = [&n1.state, &n2.state];
    assert_eq!(
        count_leaders(&states).await,
        1,
        "Exactly one leader expected"
    );
    assert!(
        all_agree_on_leader(&states).await,
        "Both nodes should agree on leader"
    );

    shutdown_node(n1);
    shutdown_node(n2);
}

#[tokio::test]
async fn two_node_leader_dies_survivor_cannot_elect() {
    let ports = allocate_ports(2);
    let n1 = start_node("A", ports[0]).await;
    let n2 = start_node("B", ports[1]).await;
    let pool = ClientPool::new(test_token());

    wire_peers(&[&n1, &n2]).await;
    run_raft_ticks(&[&n1.state, &n2.state], &pool, Duration::from_secs(2)).await;

    // Find and kill the leader
    let (leader, survivor_state) = if matches!(get_role(&n1.state).await, raft::Role::Leader) {
        (n1, n2.state.clone())
    } else {
        (n2, n1.state.clone())
    };

    let term_before = get_term(&survivor_state).await;
    shutdown_node(leader);
    sleep(Duration::from_millis(100)).await;

    // Survivor can't elect - quorum is 2, only 1 alive
    run_raft_ticks(&[&survivor_state], &pool, Duration::from_secs(2)).await;

    assert!(!matches!(
        get_role(&survivor_state).await,
        raft::Role::Leader
    ));
    assert!(
        get_term(&survivor_state).await > term_before,
        "Term should increase from failed elections"
    );

    // Cleanup remaining node
    if Arc::try_unwrap(survivor_state).is_ok() {
        // state dropped
    }
}

// ═══════════════════════════════════════════════════════════
// THREE NODE CLUSTER
// ═══════════════════════════════════════════════════════════

async fn start_3_node_cluster() -> (TestNode, TestNode, TestNode, ClientPool) {
    let ports = allocate_ports(3);
    let n1 = start_node("A", ports[0]).await;
    let n2 = start_node("B", ports[1]).await;
    let n3 = start_node("C", ports[2]).await;

    wire_peers(&[&n1, &n2, &n3]).await;

    (n1, n2, n3, ClientPool::new(test_token()))
}

#[tokio::test]
async fn three_nodes_elect_one_leader() {
    let (n1, n2, n3, pool) = start_3_node_cluster().await;

    run_raft_ticks(
        &[&n1.state, &n2.state, &n3.state],
        &pool,
        Duration::from_secs(2),
    )
    .await;

    let states = [&n1.state, &n2.state, &n3.state];
    assert_eq!(count_leaders(&states).await, 1, "Exactly one leader");
    assert!(
        all_agree_on_leader(&states).await,
        "All nodes agree on leader"
    );
    assert!(all_same_term(&states).await, "All nodes at same term");

    shutdown_node(n1);
    shutdown_node(n2);
    shutdown_node(n3);
}

#[tokio::test]
async fn three_nodes_stable_over_time() {
    let (n1, n2, n3, pool) = start_3_node_cluster().await;

    run_raft_ticks(
        &[&n1.state, &n2.state, &n3.state],
        &pool,
        Duration::from_secs(5),
    )
    .await;

    let states = [&n1.state, &n2.state, &n3.state];
    assert_eq!(count_leaders(&states).await, 1);
    assert!(all_agree_on_leader(&states).await);
    // Should have elected once and stayed stable - low term
    let term = get_term(&n1.state).await;
    assert!(
        term <= 3,
        "Term should be low if cluster is stable, got {}",
        term
    );

    shutdown_node(n1);
    shutdown_node(n2);
    shutdown_node(n3);
}

#[tokio::test]
async fn leader_shutdown_triggers_new_election() {
    let (n1, n2, n3, pool) = start_3_node_cluster().await;

    run_raft_ticks(
        &[&n1.state, &n2.state, &n3.state],
        &pool,
        Duration::from_secs(2),
    )
    .await;

    // Find the leader
    let s1_role = get_role(&n1.state).await;
    let s2_role = get_role(&n2.state).await;

    let (leader_node, f1_state, f2_state) = if matches!(s1_role, raft::Role::Leader) {
        (n1, n2.state.clone(), n3.state.clone())
    } else if matches!(s2_role, raft::Role::Leader) {
        (n2, n1.state.clone(), n3.state.clone())
    } else {
        (n3, n1.state.clone(), n2.state.clone())
    };

    let old_leader_id = get_node_id(&leader_node.state).await;
    let old_term = get_term(&leader_node.state).await;

    // Kill the leader
    shutdown_node(leader_node);
    sleep(Duration::from_millis(100)).await;

    // Remove dead leader from followers
    {
        let mut s = f1_state.write().await;
        s.raft.remove_peer(&old_leader_id);
    }
    {
        let mut s = f2_state.write().await;
        s.raft.remove_peer(&old_leader_id);
    }

    // Run ticks on survivors
    run_raft_ticks(&[&f1_state, &f2_state], &pool, Duration::from_secs(2)).await;

    let states = [&f1_state, &f2_state];
    assert_eq!(
        count_leaders(&states).await,
        1,
        "Surviving nodes should elect a new leader"
    );
    assert!(
        all_agree_on_leader(&states).await,
        "Survivors should agree on leader"
    );

    let new_leader_id = get_leader_id(&states).await.unwrap();
    assert_ne!(
        new_leader_id, old_leader_id,
        "New leader should not be the dead node"
    );

    let new_term = get_term(&f1_state).await;
    assert!(
        new_term > old_term,
        "Term should increase after re-election"
    );
}

#[tokio::test]
async fn follower_shutdown_leader_survives() {
    let (n1, n2, n3, pool) = start_3_node_cluster().await;

    run_raft_ticks(
        &[&n1.state, &n2.state, &n3.state],
        &pool,
        Duration::from_secs(2),
    )
    .await;

    // Find the leader and a follower
    let s1_role = get_role(&n1.state).await;
    let s2_role = get_role(&n2.state).await;

    let (leader_state, follower_node, remaining_state) = if matches!(s1_role, raft::Role::Leader) {
        (n1.state.clone(), n2, n3.state.clone())
    } else if matches!(s2_role, raft::Role::Leader) {
        (n2.state.clone(), n1, n3.state.clone())
    } else {
        (n3.state.clone(), n1, n2.state.clone())
    };

    let leader_id = get_node_id(&leader_state).await;
    let leader_term = get_term(&leader_state).await;

    // Kill a follower
    let dead_id = follower_node.node_id.clone();
    shutdown_node(follower_node);
    sleep(Duration::from_millis(100)).await;

    // Remove dead follower from remaining nodes
    {
        let mut s = leader_state.write().await;
        s.raft.remove_peer(&dead_id);
    }
    {
        let mut s = remaining_state.write().await;
        s.raft.remove_peer(&dead_id);
    }

    // Run ticks - leader should remain leader
    run_raft_ticks(
        &[&leader_state, &remaining_state],
        &pool,
        Duration::from_secs(2),
    )
    .await;

    assert!(
        matches!(get_role(&leader_state).await, raft::Role::Leader),
        "Leader should still be leader"
    );
    assert_eq!(
        get_node_id(&leader_state).await,
        leader_id,
        "Same node should still be leader"
    );
    assert_eq!(
        get_term(&leader_state).await,
        leader_term,
        "Term should not change"
    );
}

#[tokio::test]
async fn dead_node_rejoins_as_follower() {
    let ports = allocate_ports(3);
    let n1 = start_node("A", ports[0]).await;
    let n2 = start_node("B", ports[1]).await;
    let pool = ClientPool::new(test_token());

    wire_peers(&[&n1, &n2]).await;
    run_raft_ticks(&[&n1.state, &n2.state], &pool, Duration::from_secs(2)).await;

    // Kill follower B
    shutdown_node(n2);
    sleep(Duration::from_millis(200)).await;

    // Remove dead peer from leader
    {
        let mut s = n1.state.write().await;
        s.raft.remove_peer("B");
    }

    // Start fresh node on same port
    let n2_new = start_node("B-new", ports[1]).await;
    {
        let mut s = n2_new.state.write().await;
        s.raft.add_peer(make_peer("A", ports[0]));
    }
    {
        let mut s = n1.state.write().await;
        s.raft.add_peer(make_peer("B-new", ports[1]));
    }

    run_raft_ticks(&[&n1.state, &n2_new.state], &pool, Duration::from_secs(2)).await;

    let states = [&n1.state, &n2_new.state];
    assert_eq!(count_leaders(&states).await, 1, "One leader expected");
    assert!(
        all_agree_on_leader(&states).await,
        "Both should agree on leader"
    );

    shutdown_node(n1);
    shutdown_node(n2_new);
}

#[tokio::test]
async fn all_nodes_shutdown_and_restart() {
    let ports_1 = allocate_ports(3);

    // Start initial cluster
    let n1 = start_node("A", ports_1[0]).await;
    let n2 = start_node("B", ports_1[1]).await;
    let n3 = start_node("C", ports_1[2]).await;
    let pool = ClientPool::new(test_token());

    wire_peers(&[&n1, &n2, &n3]).await;
    run_raft_ticks(
        &[&n1.state, &n2.state, &n3.state],
        &pool,
        Duration::from_secs(2),
    )
    .await;

    assert!(
        get_leader_id(&[&n1.state, &n2.state, &n3.state])
            .await
            .is_some()
    );

    // Kill everyone
    shutdown_node(n1);
    shutdown_node(n2);
    shutdown_node(n3);
    sleep(Duration::from_millis(300)).await;

    // Restart on new ports
    let ports_2 = allocate_ports(3);
    let r1 = start_node("A2", ports_2[0]).await;
    let r2 = start_node("B2", ports_2[1]).await;
    let r3 = start_node("C2", ports_2[2]).await;

    wire_peers(&[&r1, &r2, &r3]).await;
    run_raft_ticks(
        &[&r1.state, &r2.state, &r3.state],
        &pool,
        Duration::from_secs(2),
    )
    .await;

    let states = [&r1.state, &r2.state, &r3.state];
    assert_eq!(
        count_leaders(&states).await,
        1,
        "New cluster should have one leader"
    );
    assert!(
        all_agree_on_leader(&states).await,
        "All should agree on leader"
    );
    assert!(all_same_term(&states).await, "All at same term");

    shutdown_node(r1);
    shutdown_node(r2);
    shutdown_node(r3);
}

#[tokio::test]
async fn two_of_three_nodes_die_survivor_cannot_elect() {
    let (n1, n2, n3, pool) = start_3_node_cluster().await;

    run_raft_ticks(
        &[&n1.state, &n2.state, &n3.state],
        &pool,
        Duration::from_secs(2),
    )
    .await;

    let term_before = get_term(&n1.state).await;

    let s1_role = get_role(&n1.state).await;
    let s2_role = get_role(&n2.state).await;

    let (survivor, dead1, dead2) = if !matches!(s1_role, raft::Role::Leader) {
        (n1, n2, n3)
    } else if !matches!(s2_role, raft::Role::Leader) {
        (n2, n1, n3)
    } else {
        (n3, n1, n2)
    };

    // Kill two nodes - don't remove from peer list
    shutdown_node(dead1);
    shutdown_node(dead2);
    sleep(Duration::from_millis(300)).await;

    // Survivor can't elect - needs 2 of 3 votes
    run_raft_ticks(&[&survivor.state], &pool, Duration::from_secs(2)).await;

    let role = get_role(&survivor.state).await;
    assert!(get_peers(&survivor.state).await.len() == 2);
    assert!(
        !matches!(role, raft::Role::Leader),
        "Survivor should not be leader without quorum"
    );
    assert!(
        get_term(&survivor.state).await > term_before,
        "Term should increase from failed election attempts"
    );

    shutdown_node(survivor);
}

// ═══════════════════════════════════════════════════════════
// FIVE NODE CLUSTER
// ═══════════════════════════════════════════════════════════

#[tokio::test]
async fn five_nodes_elect_one_leader() {
    let ports = allocate_ports(5);
    let nodes: Vec<TestNode> = futures::future::join_all(
        ["A", "B", "C", "D", "E"]
            .iter()
            .enumerate()
            .map(|(i, id)| start_node(id, ports[i])),
    )
    .await;

    let refs: Vec<&TestNode> = nodes.iter().collect();
    wire_peers(&refs).await;

    let state_refs: Vec<&Arc<RwLock<NodeState>>> = nodes.iter().map(|n| &n.state).collect();
    let pool = ClientPool::new(test_token());

    run_raft_ticks(&state_refs, &pool, Duration::from_secs(3)).await;

    assert_eq!(
        count_leaders(&state_refs).await,
        1,
        "Exactly one leader in 5-node cluster"
    );
    assert!(
        all_agree_on_leader(&state_refs).await,
        "All 5 nodes agree on leader"
    );
    assert!(all_same_term(&state_refs).await, "All 5 nodes at same term");

    for n in nodes {
        shutdown_node(n);
    }
}

#[tokio::test]
async fn five_nodes_tolerate_two_failures() {
    let ports = allocate_ports(5);
    let n1 = start_node("A", ports[0]).await;
    let n2 = start_node("B", ports[1]).await;
    let n3 = start_node("C", ports[2]).await;
    let n4 = start_node("D", ports[3]).await;
    let n5 = start_node("E", ports[4]).await;
    let pool = ClientPool::new(test_token());

    wire_peers(&[&n1, &n2, &n3, &n4, &n5]).await;

    run_raft_ticks(
        &[&n1.state, &n2.state, &n3.state, &n4.state, &n5.state],
        &pool,
        Duration::from_secs(2),
    )
    .await;

    let states_all = [&n1.state, &n2.state, &n3.state, &n4.state, &n5.state];
    assert_eq!(count_leaders(&states_all).await, 1);

    // Kill two nodes
    let dead1_id = n4.node_id.clone();
    let dead2_id = n5.node_id.clone();
    shutdown_node(n4);
    shutdown_node(n5);
    sleep(Duration::from_millis(200)).await;

    // Remove dead peers
    for state in [&n1.state, &n2.state, &n3.state] {
        let mut s = state.write().await;
        s.raft.remove_peer(&dead1_id);
        s.raft.remove_peer(&dead2_id);
    }

    // Surviving 3 should still have a leader
    run_raft_ticks(
        &[&n1.state, &n2.state, &n3.state],
        &pool,
        Duration::from_secs(2),
    )
    .await;

    let states_surviving = [&n1.state, &n2.state, &n3.state];
    assert_eq!(
        count_leaders(&states_surviving).await,
        1,
        "3 surviving nodes should have a leader"
    );
    assert!(all_agree_on_leader(&states_surviving).await);

    shutdown_node(n1);
    shutdown_node(n2);
    shutdown_node(n3);
}

// ═══════════════════════════════════════════════════════════
// LEADER RE-ELECTION AFTER RECOVERY
// ═══════════════════════════════════════════════════════════

#[tokio::test]
async fn killed_leader_rejoins_as_follower() {
    let ports = allocate_ports(3);
    let n1 = start_node("A", ports[0]).await;
    let n2 = start_node("B", ports[1]).await;
    let n3 = start_node("C", ports[2]).await;
    let pool = ClientPool::new(test_token());

    wire_peers(&[&n1, &n2, &n3]).await;
    run_raft_ticks(
        &[&n1.state, &n2.state, &n3.state],
        &pool,
        Duration::from_secs(2),
    )
    .await;

    // Find leader
    let s1_role = get_role(&n1.state).await;
    let s2_role = get_role(&n2.state).await;

    let (leader_node, survivor1, survivor2) = if matches!(s1_role, raft::Role::Leader) {
        (n1, n2, n3)
    } else if matches!(s2_role, raft::Role::Leader) {
        (n2, n1, n3)
    } else {
        (n3, n1, n2)
    };

    let old_leader_id = leader_node.node_id.clone();
    let old_leader_port = leader_node.port;

    // Kill leader
    shutdown_node(leader_node);
    sleep(Duration::from_millis(200)).await;

    // Remove from survivors
    {
        let mut s = survivor1.state.write().await;
        s.raft.remove_peer(&old_leader_id);
    }
    {
        let mut s = survivor2.state.write().await;
        s.raft.remove_peer(&old_leader_id);
    }

    // Elect new leader among survivors
    run_raft_ticks(
        &[&survivor1.state, &survivor2.state],
        &pool,
        Duration::from_secs(2),
    )
    .await;

    let new_leader_id = get_leader_id(&[&survivor1.state, &survivor2.state])
        .await
        .unwrap();
    assert_ne!(new_leader_id, old_leader_id);

    // Restart old leader with new identity
    let revived = start_node("A-revived", old_leader_port).await;
    {
        let mut s = revived.state.write().await;
        s.raft
            .add_peer(make_peer(&survivor1.node_id, survivor1.port));
        s.raft
            .add_peer(make_peer(&survivor2.node_id, survivor2.port));
    }
    {
        let mut s = survivor1.state.write().await;
        s.raft.add_peer(make_peer("A-revived", old_leader_port));
    }
    {
        let mut s = survivor2.state.write().await;
        s.raft.add_peer(make_peer("A-revived", old_leader_port));
    }

    run_raft_ticks(
        &[&survivor1.state, &survivor2.state, &revived.state],
        &pool,
        Duration::from_secs(2),
    )
    .await;

    let all_states = [&survivor1.state, &survivor2.state, &revived.state];
    assert_eq!(
        count_leaders(&all_states).await,
        1,
        "One leader after rejoin"
    );
    assert!(
        all_agree_on_leader(&all_states).await,
        "All agree after rejoin"
    );

    // Revived node should be follower
    assert!(
        matches!(get_role(&revived.state).await, raft::Role::Follower),
        "Revived old leader should be follower"
    );

    shutdown_node(survivor1);
    shutdown_node(survivor2);
    shutdown_node(revived);
}

// ═══════════════════════════════════════════════════════════
// RAPID MEMBERSHIP CHANGES
// ═══════════════════════════════════════════════════════════

#[tokio::test]
async fn nodes_join_one_at_a_time() {
    let ports = allocate_ports(4);
    let pool = ClientPool::new(test_token());

    // Start with one node
    let n1 = start_node("A", ports[0]).await;
    run_raft_ticks(&[&n1.state], &pool, Duration::from_millis(1500)).await;
    assert!(matches!(get_role(&n1.state).await, raft::Role::Leader));

    // Add second node
    let n2 = start_node("B", ports[1]).await;
    {
        let mut s = n1.state.write().await;
        s.raft.add_peer(make_peer("B", ports[1]));
    }
    {
        let mut s = n2.state.write().await;
        s.raft.add_peer(make_peer("A", ports[0]));
    }

    run_raft_ticks(&[&n1.state, &n2.state], &pool, Duration::from_secs(2)).await;
    let states_2 = [&n1.state, &n2.state];
    assert_eq!(count_leaders(&states_2).await, 1);

    // Add third node
    let n3 = start_node("C", ports[2]).await;
    for (state, _) in [(&n1.state, "A"), (&n2.state, "B")] {
        let mut s = state.write().await;
        s.raft.add_peer(make_peer("C", ports[2]));
    }
    {
        let mut s = n3.state.write().await;
        s.raft.add_peer(make_peer("A", ports[0]));
        s.raft.add_peer(make_peer("B", ports[1]));
    }

    run_raft_ticks(
        &[&n1.state, &n2.state, &n3.state],
        &pool,
        Duration::from_secs(2),
    )
    .await;

    let states_3 = [&n1.state, &n2.state, &n3.state];
    assert_eq!(
        count_leaders(&states_3).await,
        1,
        "One leader after 3rd node joins"
    );
    assert!(all_agree_on_leader(&states_3).await);

    // Add fourth node
    let n4 = start_node("D", ports[3]).await;
    for state in [&n1.state, &n2.state, &n3.state] {
        let mut s = state.write().await;
        s.raft.add_peer(make_peer("D", ports[3]));
    }
    {
        let mut s = n4.state.write().await;
        s.raft.add_peer(make_peer("A", ports[0]));
        s.raft.add_peer(make_peer("B", ports[1]));
        s.raft.add_peer(make_peer("C", ports[2]));
    }

    run_raft_ticks(
        &[&n1.state, &n2.state, &n3.state, &n4.state],
        &pool,
        Duration::from_secs(2),
    )
    .await;

    let states_4 = [&n1.state, &n2.state, &n3.state, &n4.state];
    assert_eq!(
        count_leaders(&states_4).await,
        1,
        "One leader after 4th node joins"
    );
    assert!(all_agree_on_leader(&states_4).await);

    shutdown_node(n1);
    shutdown_node(n2);
    shutdown_node(n3);
    shutdown_node(n4);
}

// ═══════════════════════════════════════════════════════════
// OFFLINE DETECTION & AUTO-REMOVAL
// ═══════════════════════════════════════════════════════════

#[tokio::test]
async fn leader_auto_removes_offline_peer() {
    let (n1, n2, n3, pool) = start_3_node_cluster().await;

    run_raft_ticks(
        &[&n1.state, &n2.state, &n3.state],
        &pool,
        Duration::from_secs(2),
    )
    .await;

    // Find the leader
    let s1_role = get_role(&n1.state).await;
    let s2_role = get_role(&n2.state).await;

    let (leader_state, follower_node, remaining) = if matches!(s1_role, raft::Role::Leader) {
        (n1.state.clone(), n2, n3)
    } else if matches!(s2_role, raft::Role::Leader) {
        (n2.state.clone(), n1, n3)
    } else {
        (n3.state.clone(), n1, n2)
    };

    let dead_id = follower_node.node_id.clone();

    // Kill a follower
    shutdown_node(follower_node);
    sleep(Duration::from_millis(100)).await;

    // Backdate the dead peer so offline timeout fires on next tick
    backdate_peer_last_seen(
        &leader_state,
        &dead_id,
        Duration::from_millis(OFFLINE_TIMEOUT_MS + 1000),
    )
    .await;

    // One tick is enough to trigger removal
    run_raft_ticks(
        &[&leader_state, &remaining.state],
        &pool,
        Duration::from_millis(500),
    )
    .await;

    // Leader should have removed the dead peer
    let leader_peers = get_peers(&leader_state).await;
    assert!(
        !leader_peers.iter().any(|p| p.node_id == dead_id),
        "Dead peer should be auto-removed from leader"
    );
    assert_eq!(leader_peers.len(), 1, "Leader should have 1 remaining peer");

    // Leader should still be leader
    assert!(matches!(get_role(&leader_state).await, raft::Role::Leader));

    shutdown_node(remaining);
}

#[tokio::test]
async fn leader_broadcasts_removal_to_remaining_peers() {
    let (n1, n2, n3, pool) = start_3_node_cluster().await;

    run_raft_ticks(
        &[&n1.state, &n2.state, &n3.state],
        &pool,
        Duration::from_secs(2),
    )
    .await;

    let s1_role = get_role(&n1.state).await;
    let s2_role = get_role(&n2.state).await;

    let (leader_state, follower_node, remaining_state) = if matches!(s1_role, raft::Role::Leader) {
        (n1.state.clone(), n2, n3.state.clone())
    } else if matches!(s2_role, raft::Role::Leader) {
        (n2.state.clone(), n1, n3.state.clone())
    } else {
        (n3.state.clone(), n1, n2.state.clone())
    };

    let dead_id = follower_node.node_id.clone();
    shutdown_node(follower_node);
    sleep(Duration::from_millis(100)).await;

    // Backdate on leader so offline detection fires
    backdate_peer_last_seen(
        &leader_state,
        &dead_id,
        Duration::from_millis(OFFLINE_TIMEOUT_MS + 1000),
    )
    .await;

    // Run ticks — leader detects offline, sends RemovePeer to remaining node
    run_raft_ticks(
        &[&leader_state, &remaining_state],
        &pool,
        Duration::from_secs(1),
    )
    .await;

    // Remaining node should also have the dead peer removed (via RemovePeer RPC)
    let remaining_peers = get_peers(&remaining_state).await;
    assert!(
        !remaining_peers.iter().any(|p| p.node_id == dead_id),
        "Remaining node should have dead peer removed via broadcast"
    );
}

#[tokio::test]
async fn offline_peer_rejoins_after_auto_removal() {
    let ports = allocate_ports(3);
    let n1 = start_node("A", ports[0]).await;
    let n2 = start_node("B", ports[1]).await;
    let n3 = start_node("C", ports[2]).await;
    let pool = ClientPool::new(test_token());

    wire_peers(&[&n1, &n2, &n3]).await;
    run_raft_ticks(
        &[&n1.state, &n2.state, &n3.state],
        &pool,
        Duration::from_secs(2),
    )
    .await;

    // Find leader
    let s1_role = get_role(&n1.state).await;
    let s2_role = get_role(&n2.state).await;

    let (leader, survivor, victim) = if matches!(s1_role, raft::Role::Leader) {
        (n1, n2, n3)
    } else if matches!(s2_role, raft::Role::Leader) {
        (n2, n1, n3)
    } else {
        (n3, n1, n2)
    };

    let victim_id = victim.node_id.clone();
    let victim_port = victim.port;
    shutdown_node(victim);
    sleep(Duration::from_millis(100)).await;

    // Backdate and let leader auto-remove
    backdate_peer_last_seen(
        &leader.state,
        &victim_id,
        Duration::from_millis(OFFLINE_TIMEOUT_MS + 1000),
    )
    .await;
    run_raft_ticks(
        &[&leader.state, &survivor.state],
        &pool,
        Duration::from_secs(1),
    )
    .await;

    // Verify removal happened
    assert!(
        !get_peers(&leader.state)
            .await
            .iter()
            .any(|p| p.node_id == victim_id)
    );

    // Restart the dead node with a new identity
    let revived = start_node("C-revived", victim_port).await;
    {
        let mut s = revived.state.write().await;
        s.raft.add_peer(make_peer(&leader.node_id, leader.port));
        s.raft.add_peer(make_peer(&survivor.node_id, survivor.port));
    }
    {
        let mut s = leader.state.write().await;
        s.raft.add_peer(make_peer("C-revived", victim_port));
    }
    {
        let mut s = survivor.state.write().await;
        s.raft.add_peer(make_peer("C-revived", victim_port));
    }

    run_raft_ticks(
        &[&leader.state, &survivor.state, &revived.state],
        &pool,
        Duration::from_secs(2),
    )
    .await;

    let all = [&leader.state, &survivor.state, &revived.state];
    assert_eq!(count_leaders(&all).await, 1, "One leader after rejoin");
    assert!(all_agree_on_leader(&all).await);
    assert!(
        matches!(get_role(&revived.state).await, raft::Role::Follower),
        "Revived node should be follower"
    );

    shutdown_node(leader);
    shutdown_node(survivor);
    shutdown_node(revived);
}

#[tokio::test]
async fn leader_handles_multiple_peers_going_offline() {
    let ports = allocate_ports(5);
    let n1 = start_node("A", ports[0]).await;
    let n2 = start_node("B", ports[1]).await;
    let n3 = start_node("C", ports[2]).await;
    let n4 = start_node("D", ports[3]).await;
    let n5 = start_node("E", ports[4]).await;
    let pool = ClientPool::new(test_token());

    wire_peers(&[&n1, &n2, &n3, &n4, &n5]).await;
    run_raft_ticks(
        &[&n1.state, &n2.state, &n3.state, &n4.state, &n5.state],
        &pool,
        Duration::from_secs(2),
    )
    .await;

    // Force n1 to be leader for determinism — find actual leader
    let states_all = [&n1.state, &n2.state, &n3.state, &n4.state, &n5.state];
    assert_eq!(count_leaders(&states_all).await, 1);

    // Kill D and E
    let dead1_id = n4.node_id.clone();
    let dead2_id = n5.node_id.clone();
    shutdown_node(n4);
    shutdown_node(n5);
    sleep(Duration::from_millis(100)).await;

    // Find the leader among survivors and backdate dead peers
    let s1_role = get_role(&n1.state).await;
    let s2_role = get_role(&n2.state).await;

    let leader_state = if matches!(s1_role, raft::Role::Leader) {
        &n1.state
    } else if matches!(s2_role, raft::Role::Leader) {
        &n2.state
    } else {
        &n3.state
    };

    backdate_peer_last_seen(
        leader_state,
        &dead1_id,
        Duration::from_millis(OFFLINE_TIMEOUT_MS + 1000),
    )
    .await;
    backdate_peer_last_seen(
        leader_state,
        &dead2_id,
        Duration::from_millis(OFFLINE_TIMEOUT_MS + 1000),
    )
    .await;

    run_raft_ticks(
        &[&n1.state, &n2.state, &n3.state],
        &pool,
        Duration::from_secs(2),
    )
    .await;

    // Leader should have removed both dead peers
    let leader_peers = get_peers(leader_state).await;
    assert!(
        !leader_peers
            .iter()
            .any(|p| p.node_id == dead1_id || p.node_id == dead2_id),
        "Both dead peers should be auto-removed"
    );

    // Cluster of 3 should still function
    let states_surviving = [&n1.state, &n2.state, &n3.state];
    assert_eq!(count_leaders(&states_surviving).await, 1);
    assert!(all_agree_on_leader(&states_surviving).await);

    shutdown_node(n1);
    shutdown_node(n2);
    shutdown_node(n3);
}

#[tokio::test]
async fn only_leader_triggers_offline_removal() {
    let (n1, n2, n3, pool) = start_3_node_cluster().await;

    run_raft_ticks(
        &[&n1.state, &n2.state, &n3.state],
        &pool,
        Duration::from_secs(2),
    )
    .await;

    // Find a follower
    let s1_role = get_role(&n1.state).await;
    let s2_role = get_role(&n2.state).await;

    let (follower_state, other1, other2) = if !matches!(s1_role, raft::Role::Leader) {
        (&n1.state, n2, n3)
    } else if !matches!(s2_role, raft::Role::Leader) {
        (&n2.state, n1, n3)
    } else {
        (&n3.state, n1, n2)
    };

    // Backdate a peer on the follower — should have no effect
    let peer_id = {
        let s = follower_state.read().await;
        s.raft.peers[0].node_id.clone()
    };
    backdate_peer_last_seen(
        follower_state,
        &peer_id,
        Duration::from_millis(OFFLINE_TIMEOUT_MS + 1000),
    )
    .await;

    let peers_before = get_peers(follower_state).await.len();
    run_raft_ticks(&[follower_state], &pool, Duration::from_millis(500)).await;
    let peers_after = get_peers(follower_state).await.len();

    assert_eq!(
        peers_before, peers_after,
        "Follower should NOT auto-remove peers — only leader does that"
    );

    shutdown_node(other1);
    shutdown_node(other2);
}

// ═══════════════════════════════════════════════════════════
// ORCHESTRATOR TICK
// ═══════════════════════════════════════════════════════════

#[tokio::test]
async fn orchestrator_tick_dispatches_ready_tasks() {
    let (n1, n2, n3, pool) = start_3_node_cluster().await;

    // Set fake resources on all nodes
    set_fake_resources(&n1.state).await;
    set_fake_resources(&n2.state).await;
    set_fake_resources(&n3.state).await;

    // Elect a leader
    run_raft_ticks(
        &[&n1.state, &n2.state, &n3.state],
        &pool,
        Duration::from_secs(2),
    )
    .await;

    // Find leader
    let leader_state = if matches!(get_role(&n1.state).await, raft::Role::Leader) {
        n1.state.clone()
    } else if matches!(get_role(&n2.state).await, raft::Role::Leader) {
        n2.state.clone()
    } else {
        n3.state.clone()
    };

    // Submit a job directly to orchestrator
    {
        let mut s = leader_state.write().await;
        let tasks = vec![
            make_proto_task("a", vec![]),
            make_proto_task("b", vec!["a"]),
        ];
        let task_specs: Vec<runtime::task::TaskSpec> = tasks
            .into_iter()
            .map(|t| runtime::task::TaskSpec::try_from(t).unwrap())
            .collect();
        let task_map: HashMap<String, runtime::task::Task> = task_specs
            .into_iter()
            .map(|spec| {
                let task = runtime::task::Task::new(spec);
                (task.spec.id.clone(), task)
            })
            .collect();
        s.orchestrator
            .submit_job(runtime::job::JobSpec {
                id: "job-1".to_string(),
                tasks: task_map,
            })
            .unwrap();
    }

    // Run orchestrator tick — should schedule task a
    agent::node::runner::handle_orchestrator_tick(&leader_state, &pool).await;

    // Task a should now be Running
    let s = leader_state.read().await;
    let job = &s.orchestrator.jobs["job-1"];
    assert!(
        matches!(
            job.spec.tasks["a"].state,
            runtime::task::TaskState::Running { .. }
        ),
        "Task a should be Running after orchestrator tick"
    );
    assert!(
        matches!(job.spec.tasks["b"].state, runtime::task::TaskState::Pending),
        "Task b should still be Pending"
    );

    shutdown_node(n1);
    shutdown_node(n2);
    shutdown_node(n3);
}

#[tokio::test]
async fn orchestrator_tick_skipped_on_follower() {
    let (n1, n2, n3, pool) = start_3_node_cluster().await;

    set_fake_resources(&n1.state).await;
    set_fake_resources(&n2.state).await;
    set_fake_resources(&n3.state).await;

    run_raft_ticks(
        &[&n1.state, &n2.state, &n3.state],
        &pool,
        Duration::from_secs(2),
    )
    .await;

    // Find a follower
    let follower_state = if !matches!(get_role(&n1.state).await, raft::Role::Leader) {
        &n1.state.clone()
    } else if !matches!(get_role(&n2.state).await, raft::Role::Leader) {
        &n2.state.clone()
    } else {
        &n3.state.clone()
    };

    // Submit job directly to follower's orchestrator
    {
        let mut s = follower_state.write().await;
        let task_map: HashMap<String, runtime::task::Task> = vec![(
            "a".to_string(),
            runtime::task::Task::new(
                runtime::task::TaskSpec::try_from(make_proto_task("a", vec![])).unwrap(),
            ),
        )]
        .into_iter()
        .collect();
        s.orchestrator
            .submit_job(runtime::job::JobSpec {
                id: "job-1".to_string(),
                tasks: task_map,
            })
            .unwrap();
    }

    // Orchestrator tick on follower should be a no-op
    agent::node::runner::handle_orchestrator_tick(follower_state, &pool).await;

    let s = follower_state.read().await;
    let job = &s.orchestrator.jobs["job-1"];
    assert!(
        matches!(job.spec.tasks["a"].state, runtime::task::TaskState::Pending),
        "Follower should not schedule tasks"
    );

    shutdown_node(n1);
    shutdown_node(n2);
    shutdown_node(n3);
}

// ═══════════════════════════════════════════════════════════
// BATCH JOB TESTS
// ═══════════════════════════════════════════════════════════

#[tokio::test]
async fn batch_job_schedules_independent_tasks_in_parallel() {
    let (n1, n2, n3, pool) = start_3_node_cluster().await;
    set_fake_resources(&n1.state).await;
    set_fake_resources(&n2.state).await;
    set_fake_resources(&n3.state).await;

    run_raft_ticks(
        &[&n1.state, &n2.state, &n3.state],
        &pool,
        Duration::from_secs(2),
    )
    .await;

    let leader_state = find_leader_state(&n1, &n2, &n3).await;

    let nodes = {
        let s = leader_state.read().await;
        gather_test_resources(&s)
    };

    {
        let mut s = leader_state.write().await;
        submit_tasks_to_orchestrator(
            &mut s,
            "batch-parallel",
            vec![
                make_proto_task("t1", vec![]),
                make_proto_task("t2", vec![]),
                make_proto_task("t3", vec![]),
            ],
        );

        let dispatches = s
            .orchestrator
            .schedule_ready_tasks("batch-parallel", &nodes);
        assert_eq!(
            dispatches.len(),
            3,
            "All 3 independent tasks should be scheduled"
        );

        let job = &s.orchestrator.jobs["batch-parallel"];
        for id in ["t1", "t2", "t3"] {
            assert!(
                matches!(
                    job.spec.tasks[id].state,
                    runtime::task::TaskState::Running { .. }
                ),
                "Task {} should be Running",
                id
            );
        }
        assert!(matches!(job.state, runtime::job::JobState::Running { .. }));
    }

    shutdown_node(n1);
    shutdown_node(n2);
    shutdown_node(n3);
}

#[tokio::test]
async fn batch_job_respects_dag_ordering() {
    let (n1, n2, n3, pool) = start_3_node_cluster().await;
    set_fake_resources(&n1.state).await;
    set_fake_resources(&n2.state).await;
    set_fake_resources(&n3.state).await;

    run_raft_ticks(
        &[&n1.state, &n2.state, &n3.state],
        &pool,
        Duration::from_secs(2),
    )
    .await;

    let leader_state = if matches!(get_role(&n1.state).await, raft::Role::Leader) {
        n1.state.clone()
    } else if matches!(get_role(&n2.state).await, raft::Role::Leader) {
        n2.state.clone()
    } else {
        n3.state.clone()
    };

    // a -> b -> c (linear chain)
    {
        let mut s = leader_state.write().await;
        submit_tasks_to_orchestrator(
            &mut s,
            "batch-chain",
            vec![
                make_proto_task("a", vec![]),
                make_proto_task("b", vec!["a"]),
                make_proto_task("c", vec!["b"]),
            ],
        );
    }

    agent::node::runner::handle_orchestrator_tick(&leader_state, &pool).await;

    {
        let s = leader_state.read().await;
        let job = &s.orchestrator.jobs["batch-chain"];
        assert!(matches!(
            job.spec.tasks["a"].state,
            runtime::task::TaskState::Running { .. }
        ));
        assert!(matches!(
            job.spec.tasks["b"].state,
            runtime::task::TaskState::Pending
        ));
        assert!(matches!(
            job.spec.tasks["c"].state,
            runtime::task::TaskState::Pending
        ));
    }

    // Simulate task a completing
    {
        let mut s = leader_state.write().await;
        s.orchestrator
            .handle_task_result(
                &"batch-chain".to_string(),
                &"a".to_string(),
                true,
                runtime::task::TaskOutput {
                    stdout: vec![],
                    stderr: vec![],
                    exit_code: 0,
                },
            )
            .unwrap();
    }

    agent::node::runner::handle_orchestrator_tick(&leader_state, &pool).await;

    {
        let s = leader_state.read().await;
        let job = &s.orchestrator.jobs["batch-chain"];
        assert!(matches!(
            job.spec.tasks["a"].state,
            runtime::task::TaskState::Completed { .. }
        ));
        assert!(matches!(
            job.spec.tasks["b"].state,
            runtime::task::TaskState::Running { .. }
        ));
        assert!(matches!(
            job.spec.tasks["c"].state,
            runtime::task::TaskState::Pending
        ));
    }

    shutdown_node(n1);
    shutdown_node(n2);
    shutdown_node(n3);
}

#[tokio::test]
async fn batch_job_diamond_dag() {
    let (n1, n2, n3, pool) = start_3_node_cluster().await;
    set_fake_resources(&n1.state).await;
    set_fake_resources(&n2.state).await;
    set_fake_resources(&n3.state).await;

    run_raft_ticks(
        &[&n1.state, &n2.state, &n3.state],
        &pool,
        Duration::from_secs(2),
    )
    .await;

    let leader_state = find_leader_state(&n1, &n2, &n3).await;

    let nodes = {
        let s = leader_state.read().await;
        gather_test_resources(&s)
    };

    //   a
    //  / \
    // b   c
    //  \ /
    //   d
    {
        let mut s = leader_state.write().await;
        submit_tasks_to_orchestrator(
            &mut s,
            "diamond",
            vec![
                make_proto_task("a", vec![]),
                make_proto_task("b", vec!["a"]),
                make_proto_task("c", vec!["a"]),
                make_proto_task("d", vec!["b", "c"]),
            ],
        );
    }

    // Wave 1: only a
    {
        let mut s = leader_state.write().await;
        let dispatches = s.orchestrator.schedule_ready_tasks("diamond", &nodes);
        assert_eq!(dispatches.len(), 1);
        assert_eq!(dispatches[0].0.id, "a");

        let job = &s.orchestrator.jobs["diamond"];
        assert!(matches!(
            job.spec.tasks["a"].state,
            runtime::task::TaskState::Running { .. }
        ));
        assert!(matches!(
            job.spec.tasks["b"].state,
            runtime::task::TaskState::Pending
        ));
        assert!(matches!(
            job.spec.tasks["c"].state,
            runtime::task::TaskState::Pending
        ));
        assert!(matches!(
            job.spec.tasks["d"].state,
            runtime::task::TaskState::Pending
        ));
    }

    // Complete a -> wave 2: b and c
    {
        let mut s = leader_state.write().await;
        s.orchestrator
            .handle_task_result(
                &"diamond".to_string(),
                &"a".to_string(),
                true,
                runtime::task::TaskOutput {
                    stdout: vec![],
                    stderr: vec![],
                    exit_code: 0,
                },
            )
            .unwrap();

        let dispatches = s.orchestrator.schedule_ready_tasks("diamond", &nodes);
        assert_eq!(dispatches.len(), 2, "b and c should both be dispatched");

        let job = &s.orchestrator.jobs["diamond"];
        assert!(matches!(
            job.spec.tasks["b"].state,
            runtime::task::TaskState::Running { .. }
        ));
        assert!(matches!(
            job.spec.tasks["c"].state,
            runtime::task::TaskState::Running { .. }
        ));
        assert!(matches!(
            job.spec.tasks["d"].state,
            runtime::task::TaskState::Pending
        ));
    }

    // Complete b only -> d still blocked on c
    {
        let mut s = leader_state.write().await;
        s.orchestrator
            .handle_task_result(
                &"diamond".to_string(),
                &"b".to_string(),
                true,
                runtime::task::TaskOutput {
                    stdout: vec![],
                    stderr: vec![],
                    exit_code: 0,
                },
            )
            .unwrap();

        let dispatches = s.orchestrator.schedule_ready_tasks("diamond", &nodes);
        assert_eq!(dispatches.len(), 0, "d should not be ready yet");

        let job = &s.orchestrator.jobs["diamond"];
        assert!(
            matches!(job.spec.tasks["d"].state, runtime::task::TaskState::Pending),
            "d should still be Pending — c hasn't completed"
        );
    }

    // Complete c -> d becomes ready
    {
        let mut s = leader_state.write().await;
        s.orchestrator
            .handle_task_result(
                &"diamond".to_string(),
                &"c".to_string(),
                true,
                runtime::task::TaskOutput {
                    stdout: vec![],
                    stderr: vec![],
                    exit_code: 0,
                },
            )
            .unwrap();

        let dispatches = s.orchestrator.schedule_ready_tasks("diamond", &nodes);
        assert_eq!(dispatches.len(), 1);
        assert_eq!(dispatches[0].0.id, "d");

        let job = &s.orchestrator.jobs["diamond"];
        assert!(matches!(
            job.spec.tasks["d"].state,
            runtime::task::TaskState::Running { .. }
        ));
    }

    shutdown_node(n1);
    shutdown_node(n2);
    shutdown_node(n3);
}

#[tokio::test]
async fn batch_task_failure_does_not_block_independent_tasks() {
    let (n1, n2, n3, pool) = start_3_node_cluster().await;
    set_fake_resources(&n1.state).await;
    set_fake_resources(&n2.state).await;
    set_fake_resources(&n3.state).await;

    run_raft_ticks(
        &[&n1.state, &n2.state, &n3.state],
        &pool,
        Duration::from_secs(2),
    )
    .await;

    let leader_state = find_leader_state(&n1, &n2, &n3).await;

    let nodes = {
        let s = leader_state.read().await;
        gather_test_resources(&s)
    };

    // a and b are independent roots, c depends on a, d depends on b
    {
        let mut s = leader_state.write().await;
        submit_tasks_to_orchestrator(
            &mut s,
            "partial-fail",
            vec![
                make_proto_task("a", vec![]),
                make_proto_task("b", vec![]),
                make_proto_task("c", vec!["a"]),
                make_proto_task("d", vec!["b"]),
            ],
        );

        let dispatches = s.orchestrator.schedule_ready_tasks("partial-fail", &nodes);
        assert_eq!(dispatches.len(), 2, "a and b should both be scheduled");
    }

    // Fail task a, complete task b
    {
        let mut s = leader_state.write().await;
        s.orchestrator
            .handle_task_result(
                &"partial-fail".to_string(),
                &"a".to_string(),
                false,
                runtime::task::TaskOutput {
                    stdout: vec![],
                    stderr: b"crash".to_vec(),
                    exit_code: 1,
                },
            )
            .unwrap();
        s.orchestrator
            .handle_task_result(
                &"partial-fail".to_string(),
                &"b".to_string(),
                true,
                runtime::task::TaskOutput {
                    stdout: vec![],
                    stderr: vec![],
                    exit_code: 0,
                },
            )
            .unwrap();

        let dispatches = s.orchestrator.schedule_ready_tasks("partial-fail", &nodes);
        assert_eq!(dispatches.len(), 1, "Only d should be dispatched");
        assert_eq!(dispatches[0].0.id, "d");

        let job = &s.orchestrator.jobs["partial-fail"];
        assert!(matches!(
            job.spec.tasks["a"].state,
            runtime::task::TaskState::Failed { .. }
        ));
        assert!(
            matches!(job.spec.tasks["c"].state, runtime::task::TaskState::Pending),
            "c should stay Pending — its dependency a failed"
        );
        assert!(
            matches!(
                job.spec.tasks["d"].state,
                runtime::task::TaskState::Running { .. }
            ),
            "d should be Running — its dependency b succeeded"
        );
    }

    shutdown_node(n1);
    shutdown_node(n2);
    shutdown_node(n3);
}

// ═══════════════════════════════════════════════════════════
// SERVICE JOB TESTS
// ═══════════════════════════════════════════════════════════

#[tokio::test]
async fn service_task_parses_and_schedules() {
    let (n1, n2, n3, pool) = start_3_node_cluster().await;
    set_fake_resources(&n1.state).await;
    set_fake_resources(&n2.state).await;
    set_fake_resources(&n3.state).await;

    run_raft_ticks(
        &[&n1.state, &n2.state, &n3.state],
        &pool,
        Duration::from_secs(2),
    )
    .await;

    let leader_state = if matches!(get_role(&n1.state).await, raft::Role::Leader) {
        n1.state.clone()
    } else if matches!(get_role(&n2.state).await, raft::Role::Leader) {
        n2.state.clone()
    } else {
        n3.state.clone()
    };

    {
        let mut s = leader_state.write().await;
        submit_tasks_to_orchestrator(
            &mut s,
            "svc-job",
            vec![make_proto_service_task("web", vec![])],
        );
    }

    agent::node::runner::handle_orchestrator_tick(&leader_state, &pool).await;

    {
        let s = leader_state.read().await;
        let job = &s.orchestrator.jobs["svc-job"];
        assert!(
            matches!(
                job.spec.tasks["web"].state,
                runtime::task::TaskState::Running { .. }
            ),
            "Service task should be scheduled"
        );
        assert!(
            matches!(
                job.spec.tasks["web"].spec.kind,
                runtime::task::TaskKind::Service { .. }
            ),
            "Task kind should be Service"
        );
    }

    shutdown_node(n1);
    shutdown_node(n2);
    shutdown_node(n3);
}

#[tokio::test]
async fn service_task_with_restart_policy_retries() {
    use mesh::undergrid::{RestartConfig, Service};

    let proto_task = TaskSpec {
        id: "worker".to_string(),
        image: "worker:latest".to_string(),
        command: vec![],
        env: HashMap::new(),
        cpu_cores: 2.0,
        memory_bytes: 1024,
        disk_bytes: 0,
        gpu: false,
        depends_on: vec![],
        kind: Some(task_spec::Kind::Service(Service {
            restart_config: Some(RestartConfig {
                policy: 1, // RETRIES
                max_retries: 3,
            }),
            ports: vec![],
        })),
    };

    let spec = runtime::task::TaskSpec::try_from(proto_task).unwrap();
    match &spec.kind {
        runtime::task::TaskKind::Service { restart_policy, .. } => match restart_policy {
            runtime::task::RestartPolicy::Retries { max_retries } => {
                assert_eq!(*max_retries, 3);
            }
            other => panic!("Expected Retries, got {:?}", other),
        },
        other => panic!("Expected Service, got {:?}", other),
    }
}

#[tokio::test]
async fn mixed_batch_and_service_job() {
    let (n1, n2, n3, pool) = start_3_node_cluster().await;
    set_fake_resources(&n1.state).await;
    set_fake_resources(&n2.state).await;
    set_fake_resources(&n3.state).await;

    run_raft_ticks(
        &[&n1.state, &n2.state, &n3.state],
        &pool,
        Duration::from_secs(2),
    )
    .await;

    let leader_state = if matches!(get_role(&n1.state).await, raft::Role::Leader) {
        n1.state.clone()
    } else if matches!(get_role(&n2.state).await, raft::Role::Leader) {
        n2.state.clone()
    } else {
        n3.state.clone()
    };

    // Batch task "migrate" runs first, then service "api" depends on it
    {
        let mut s = leader_state.write().await;
        submit_tasks_to_orchestrator(
            &mut s,
            "mixed-job",
            vec![
                make_proto_task("migrate", vec![]),
                make_proto_service_task("api", vec!["migrate"]),
            ],
        );
    }

    // Wave 1: only migrate
    agent::node::runner::handle_orchestrator_tick(&leader_state, &pool).await;
    {
        let s = leader_state.read().await;
        let job = &s.orchestrator.jobs["mixed-job"];
        assert!(matches!(
            job.spec.tasks["migrate"].state,
            runtime::task::TaskState::Running { .. }
        ));
        assert!(matches!(
            job.spec.tasks["api"].state,
            runtime::task::TaskState::Pending
        ));
    }

    // Complete migrate -> api becomes ready
    {
        let mut s = leader_state.write().await;
        s.orchestrator
            .handle_task_result(
                &"mixed-job".to_string(),
                &"migrate".to_string(),
                true,
                runtime::task::TaskOutput {
                    stdout: vec![],
                    stderr: vec![],
                    exit_code: 0,
                },
            )
            .unwrap();
    }
    agent::node::runner::handle_orchestrator_tick(&leader_state, &pool).await;
    {
        let s = leader_state.read().await;
        let job = &s.orchestrator.jobs["mixed-job"];
        assert!(
            matches!(
                job.spec.tasks["api"].state,
                runtime::task::TaskState::Running { .. }
            ),
            "Service task should run after batch dependency completes"
        );
    }

    shutdown_node(n1);
    shutdown_node(n2);
    shutdown_node(n3);
}

#[tokio::test]
async fn multiple_jobs_scheduled_independently() {
    let (n1, n2, n3, pool) = start_3_node_cluster().await;
    set_fake_resources(&n1.state).await;
    set_fake_resources(&n2.state).await;
    set_fake_resources(&n3.state).await;

    run_raft_ticks(
        &[&n1.state, &n2.state, &n3.state],
        &pool,
        Duration::from_secs(2),
    )
    .await;

    let leader_state = if matches!(get_role(&n1.state).await, raft::Role::Leader) {
        n1.state.clone()
    } else if matches!(get_role(&n2.state).await, raft::Role::Leader) {
        n2.state.clone()
    } else {
        n3.state.clone()
    };

    {
        let mut s = leader_state.write().await;
        submit_tasks_to_orchestrator(&mut s, "job-a", vec![make_proto_task("t1", vec![])]);
        submit_tasks_to_orchestrator(
            &mut s,
            "job-b",
            vec![make_proto_service_task("svc1", vec![])],
        );
    }

    agent::node::runner::handle_orchestrator_tick(&leader_state, &pool).await;

    {
        let s = leader_state.read().await;
        assert!(matches!(
            s.orchestrator.jobs["job-a"].spec.tasks["t1"].state,
            runtime::task::TaskState::Running { .. }
        ));
        assert!(matches!(
            s.orchestrator.jobs["job-b"].spec.tasks["svc1"].state,
            runtime::task::TaskState::Running { .. }
        ));
    }

    shutdown_node(n1);
    shutdown_node(n2);
    shutdown_node(n3);
}

#[tokio::test]
async fn failed_dispatch_puts_task_back_to_pending() {
    // The node leads but nothing listens on its port, so the dispatch must fail
    let state = Arc::new(RwLock::new(NodeState::new(
        "A".to_string(),
        "test-host".to_string(),
        "127.0.0.1".to_string(),
        allocate_port(),
        Orchestrator::new(DrfScheduler),
    )));
    set_fake_resources(&state).await;
    {
        let mut s = state.write().await;
        s.raft.role = raft::Role::Leader;
        submit_tasks_to_orchestrator(&mut s, "job-1", vec![make_proto_task("a", vec![])]);
    }

    agent::node::runner::handle_orchestrator_tick(&state, &ClientPool::new(test_token())).await;

    let s = state.read().await;
    assert!(matches!(
        s.orchestrator.jobs["job-1"].spec.tasks["a"].state,
        runtime::task::TaskState::Pending
    ));
}

#[tokio::test]
async fn silent_peer_does_not_stall_the_raft_tick() {
    // Accepts connections but never answers, like a sleeping machine
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = silent.local_addr().unwrap().port();
    let n = start_node("A", allocate_port()).await;
    {
        let mut s = n.state.write().await;
        s.raft.add_peer(make_peer("silent", port));
        s.raft.role = raft::Role::Leader;
    }

    let start = Instant::now();
    agent::node::runner::handle_raft_tick(&n.state, &ClientPool::new(test_token())).await;
    assert!(start.elapsed() < Duration::from_millis(400));

    shutdown_node(n);
}

#[tokio::test]
async fn leader_that_steps_down_mid_tick_sends_no_heartbeats() {
    // The silent peer holds the tick open while it waits for RemovePeer
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let silent_port = silent.local_addr().unwrap().port();
    let a = start_node("A", allocate_port()).await;
    let b = start_node("B", allocate_port()).await;
    {
        let mut s = a.state.write().await;
        s.raft.add_peer(make_peer("silent", silent_port));
        s.raft.add_peer(make_peer("B", b.port));
        s.raft.add_peer(make_peer("offline", allocate_port()));
        s.raft.role = raft::Role::Leader;
    }
    backdate_peer_last_seen(
        &a.state,
        "offline",
        Duration::from_millis(OFFLINE_TIMEOUT_MS + 1),
    )
    .await;

    let state = a.state.clone();
    let tick = tokio::spawn(async move {
        agent::node::runner::handle_raft_tick(&state, &ClientPool::new(test_token())).await;
    });
    sleep(Duration::from_millis(30)).await;
    a.state.write().await.raft.handle_vote_request(
        "C".to_string(),
        5,
        raft::DataVersion::default(),
    );
    tick.await.unwrap();

    assert_eq!(b.state.read().await.raft.leader_id, None);

    shutdown_node(a);
    shutdown_node(b);
}

#[tokio::test]
async fn sleeping_minority_does_not_prevent_a_stable_leader() {
    let silent = [
        std::net::TcpListener::bind("127.0.0.1:0").unwrap(),
        std::net::TcpListener::bind("127.0.0.1:0").unwrap(),
    ];
    let mut nodes = vec![];
    for id in ["A", "B", "C"] {
        nodes.push(start_node(id, allocate_port()).await);
    }
    for node in &nodes {
        let mut s = node.state.write().await;
        for (i, listener) in silent.iter().enumerate() {
            let port = listener.local_addr().unwrap().port();
            s.raft.add_peer(make_peer(&format!("silent-{i}"), port));
        }
    }
    wire_peers(&nodes.iter().collect::<Vec<_>>()).await;

    let mut ticks = tokio::task::JoinSet::new();
    for node in &nodes {
        let state = node.state.clone();
        ticks.spawn(async move {
            let pool = ClientPool::new(test_token());
            run_raft_ticks(&[&state], &pool, Duration::from_secs(60)).await;
        });
    }

    let states: Vec<_> = nodes.iter().map(|n| &n.state).collect();
    let mut agreed = 0;
    for _ in 0..100 {
        sleep(Duration::from_millis(30)).await;
        if count_leaders(&states).await == 1 && all_agree_on_leader(&states).await {
            agreed += 1;
        }
    }
    assert!(agreed > 50, "agreed on a leader {agreed} of 100 times");

    for node in nodes {
        shutdown_node(node);
    }
}

#[tokio::test]
async fn submit_is_rejected_when_leadership_is_lost_midway() {
    let n = start_node("A", allocate_port()).await;
    n.state.write().await.raft.role = raft::Role::Leader;

    // The lock is fair, so the role changes between the two checks
    let guard = n.state.write().await;
    let addr = format!("http://127.0.0.1:{}", n.port);
    let submit = tokio::spawn(async move {
        let task = runtime::task::TaskSpec::try_from(make_proto_task("a", vec![])).unwrap();
        agent::client::submit_job(
            &ClientPool::new(test_token()),
            &addr,
            "job-1".to_string(),
            vec![task],
        )
        .await
    });
    sleep(Duration::from_millis(200)).await;
    let state = n.state.clone();
    let demote = tokio::spawn(async move {
        state.write().await.raft.role = raft::Role::Follower;
    });
    sleep(Duration::from_millis(50)).await;
    drop(guard);
    demote.await.unwrap();

    let resp = submit.await.unwrap().unwrap();
    assert!(!resp.accepted);
    assert_eq!(resp.error, "Leader changed, submit again.");
    assert!(n.state.read().await.orchestrator.jobs.is_empty());

    shutdown_node(n);
}

#[tokio::test]
async fn jobs_survive_the_loss_of_the_leader() {
    use mesh::undergrid::{
        GetJobStatusRequest, SubmitJobRequest, node_agent_client::NodeAgentClient,
    };

    let (n1, n2, n3, pool) = start_3_node_cluster().await;
    let mut nodes = vec![n1, n2, n3];
    let states: Vec<_> = nodes.iter().map(|n| n.state.clone()).collect();
    run_raft_ticks(
        &states.iter().collect::<Vec<_>>(),
        &pool,
        Duration::from_secs(2),
    )
    .await;

    let mut leader = usize::MAX;
    for (i, state) in states.iter().enumerate() {
        if matches!(get_role(state).await, raft::Role::Leader) {
            leader = i;
        }
    }
    let leader = nodes.remove(leader);

    // Submitting only succeeds once a majority has the job, so ticks must run meanwhile
    let mut client = NodeAgentClient::connect(format!("http://127.0.0.1:{}", nodes[0].port))
        .await
        .unwrap();
    let state_refs: Vec<_> = states.iter().collect();
    let (submitted, ()) = tokio::join!(
        client.submit_job(SubmitJobRequest {
            job_id: "job-1".to_string(),
            tasks: vec![make_proto_task("a", vec![])],
        }),
        run_raft_ticks(&state_refs, &pool, Duration::from_secs(1))
    );
    let submitted = submitted.unwrap().into_inner();
    assert!(submitted.accepted, "{}", submitted.error);

    shutdown_node(leader);
    let survivors: Vec<_> = nodes.iter().map(|n| &n.state).collect();
    run_raft_ticks(&survivors, &pool, Duration::from_secs(3)).await;
    assert_eq!(count_leaders(&survivors).await, 1);

    let status = client
        .get_job_status(GetJobStatusRequest {
            job_id: "job-1".to_string(),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(status.found, "the new leader must know the job");
}

#[tokio::test]
async fn running_tasks_of_all_jobs_count_against_a_node() {
    let n = start_node("A", allocate_port()).await;
    set_fake_resources(&n.state).await; // 4 cores
    {
        let mut s = n.state.write().await;
        s.raft.role = raft::Role::Leader;
        for job in ["job-1", "job-2"] {
            let mut task = make_proto_task("a", vec![]);
            task.cpu_cores = 3.0;
            submit_tasks_to_orchestrator(&mut s, job, vec![task]);
        }
    }
    agent::node::runner::handle_orchestrator_tick(&n.state, &ClientPool::new(test_token())).await;

    let s = n.state.read().await;
    let running = s
        .orchestrator
        .jobs
        .values()
        .filter(|j| matches!(j.state, runtime::job::JobState::Running { .. }))
        .count();
    assert_eq!(running, 1, "two 3-core tasks do not fit on 4 cores");
    assert_eq!(s.free_resources()[0].available_cpu, 1.0);
}

#[tokio::test]
async fn failed_dispatch_after_stepping_down_keeps_the_job_version() {
    // Accepts the dispatch but never answers
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let state = Arc::new(RwLock::new(NodeState::new(
        "A".to_string(),
        "test-host".to_string(),
        "127.0.0.1".to_string(),
        silent.local_addr().unwrap().port(),
        Orchestrator::new(DrfScheduler),
    )));
    set_fake_resources(&state).await;
    {
        let mut s = state.write().await;
        s.raft.role = raft::Role::Leader;
        submit_tasks_to_orchestrator(&mut s, "job-1", vec![make_proto_task("a", vec![])]);
    }

    let tick_state = state.clone();
    let tick = tokio::spawn(async move {
        agent::node::runner::handle_orchestrator_tick(&tick_state, &ClientPool::new(test_token()))
            .await;
    });
    sleep(Duration::from_millis(100)).await;
    let version = {
        let mut s = state.write().await;
        s.raft.handle_append_entries_request("B".to_string(), 5);
        s.raft.data_version
    };
    drop(silent);
    tick.await.unwrap();

    assert_eq!(state.read().await.raft.data_version, version);
}

#[tokio::test]
async fn requests_without_the_token_are_rejected() {
    use mesh::auth::{CheckToken, Token};
    use tonic::service::interceptor::InterceptedService;

    let port = allocate_port();
    let state = Arc::new(RwLock::new(NodeState::new(
        "A".to_string(),
        "test-host".to_string(),
        "127.0.0.1".to_string(),
        port,
        Orchestrator::new(DrfScheduler),
    )));
    let pool = ClientPool::new(test_token());
    let service = NodeAgentServer::new(NodeAgentService::new(state, pool.clone()));
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(InterceptedService::new(service, CheckToken(test_token())))
            .serve(format!("127.0.0.1:{}", port).parse().unwrap()),
    );
    sleep(Duration::from_millis(200)).await;

    let addr = format!("http://127.0.0.1:{}", port);
    let other = ClientPool::new(Token::new(&"x".repeat(32)).unwrap());
    let job = "job-1".to_string();
    assert!(
        agent::client::get_job_status(&other, &addr, job.clone())
            .await
            .is_err()
    );

    // Reaches the service, which has no leader yet
    let error = agent::client::get_job_status(&pool, &addr, job)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("No leader available"));
}

fn temp_dir() -> std::path::PathBuf {
    std::env::temp_dir().join(format!("undergrid-test-{}", uuid::Uuid::new_v4()))
}

#[tokio::test]
async fn jobs_survive_a_restart_of_all_nodes() {
    let ports = allocate_ports(2);
    let dirs = [temp_dir(), temp_dir()];
    let pool = ClientPool::new(test_token());

    let a = start_node("A", ports[0]).await;
    let b = start_node("B", ports[1]).await;
    a.state.write().await.load(&dirs[0]).unwrap();
    b.state.write().await.load(&dirs[1]).unwrap();
    wire_peers(&[&a, &b]).await;
    let states = [&a.state, &b.state];
    run_raft_ticks(&states, &pool, Duration::from_secs(3)).await;
    assert_eq!(count_leaders(&states).await, 1);

    let addr = format!("http://127.0.0.1:{}", ports[0]);
    let (submitted, _) = tokio::join!(
        agent::client::submit_job(
            &pool,
            &addr,
            "job-1".to_string(),
            vec![make_proto_task("a", vec![]).try_into().unwrap()],
        ),
        run_raft_ticks(&states, &pool, Duration::from_secs(2)),
    );
    let submitted = submitted.unwrap();
    assert!(submitted.accepted, "{}", submitted.error);
    let term = get_term(&a.state).await;
    shutdown_node(a);
    shutdown_node(b);
    sleep(Duration::from_millis(300)).await;

    // A alone must not lead, its jobs could be older than those of B
    let a = start_node("A", ports[0]).await;
    a.state.write().await.load(&dirs[0]).unwrap();
    assert!(get_term(&a.state).await >= term);
    run_raft_ticks(&[&a.state], &pool, Duration::from_secs(3)).await;
    assert_eq!(count_leaders(&[&a.state]).await, 0);

    let b = start_node("B", ports[1]).await;
    b.state.write().await.load(&dirs[1]).unwrap();
    let states = [&a.state, &b.state];
    run_raft_ticks(&states, &pool, Duration::from_secs(4)).await;
    assert_eq!(count_leaders(&states).await, 1);
    for state in states {
        assert!(
            state
                .read()
                .await
                .orchestrator
                .get_job_status("job-1")
                .is_some()
        );
    }

    shutdown_node(a);
    shutdown_node(b);
    for dir in dirs {
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[tokio::test]
async fn a_slow_disk_does_not_cost_the_leader() {
    let ports = allocate_ports(2);
    let dirs = [temp_dir(), temp_dir()];
    let pool = ClientPool::new(test_token());
    let a = start_node("A", ports[0]).await;
    let b = start_node("B", ports[1]).await;
    a.state.write().await.load(&dirs[0]).unwrap();
    b.state.write().await.load(&dirs[1]).unwrap();
    wire_peers(&[&a, &b]).await;
    let states = [&a.state, &b.state];
    run_raft_ticks(&states, &pool, Duration::from_secs(3)).await;
    assert_eq!(count_leaders(&states).await, 1);
    let term = get_term(&a.state).await;
    let leader = match get_role(&a.state).await {
        raft::Role::Leader => 0,
        _ => 1,
    };

    for (job, slow) in [("follower", 1 - leader), ("leader", leader)] {
        // Writing to a pipe that nobody reads hangs
        let pipe = dirs[slow].join(format!("jobs-{}.partial", ports[slow]));
        let made = std::process::Command::new("mkfifo").arg(&pipe).status();
        assert!(made.unwrap().success());
        let (submit_pool, addr) = (pool.clone(), format!("http://127.0.0.1:{}", ports[leader]));
        let submitted = tokio::spawn(async move {
            let tasks = vec![make_proto_task("a", vec![]).try_into().unwrap()];
            agent::client::submit_job(&submit_pool, &addr, job.to_string(), tasks).await
        });
        // Longer than the leader goes on without a majority
        let ticks = run_raft_ticks(&states, &pool, Duration::from_secs(4));
        let ticked = tokio::time::timeout(Duration::from_secs(8), ticks).await;
        let is_finished = submitted.is_finished();
        let is_saved = {
            let s = states[slow].read().await;
            s.saved_version() >= s.raft.data_version
        };

        // Lets the write fail, the next one works again
        let reader = std::fs::File::options().read(true).write(true).open(&pipe);
        std::fs::remove_file(&pipe).unwrap();
        run_raft_ticks(&states, &pool, Duration::from_secs(2)).await;
        drop(reader.unwrap());

        assert!(ticked.is_ok(), "A new election started");
        assert!(!is_finished, "Confirmed before it was saved");
        assert!(!is_saved);
        let result = submitted.await.unwrap();
        if slow == leader {
            assert!(result.is_err(), "Confirmed without being saved");
        }
        save(states[slow]).await.unwrap();
        for state in states {
            assert_eq!(get_term(state).await, term);
            assert!(state.read().await.orchestrator.jobs.contains_key(job));
        }
        assert!(matches!(get_role(states[leader]).await, raft::Role::Leader));
    }

    shutdown_node(a);
    shutdown_node(b);
    for dir in dirs {
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[tokio::test]
async fn a_leader_with_a_broken_disk_is_replaced() {
    let (a, b, c, pool) = start_3_node_cluster().await;
    let nodes = [&a, &b, &c];
    let states = nodes.map(|n| &n.state);
    run_raft_ticks(&states, &pool, Duration::from_secs(3)).await;
    let old = get_leader_id(&states).await.unwrap();
    let broken = nodes.into_iter().find(|n| n.node_id == old).unwrap();
    let dir = temp_dir();
    // Nothing can be written there
    std::fs::create_dir_all(dir.join(format!("raft-{}.partial", broken.port))).unwrap();
    {
        let mut s = broken.state.write().await;
        let (term, jobs) = (s.raft.term, s.raft.data_version);
        let peers = s.raft.peers.clone();
        s.load(&dir).unwrap();
        (s.raft.term, s.raft.data_version, s.raft.peers) = (term, jobs, peers);
        s.unsaved_since = Some(tokio::time::Instant::now() - Duration::from_secs(31));
    }

    // A higher term would push out the next leader
    let term = get_term(&broken.state).await;
    run_raft_ticks(&[&broken.state], &pool, Duration::from_secs(2)).await;
    assert_eq!(count_leaders(&states).await, 0);
    assert_eq!(get_term(&broken.state).await, term);

    run_raft_ticks(&states, &pool, Duration::from_secs(4)).await;
    assert_eq!(count_leaders(&states).await, 1);
    assert_ne!(get_leader_id(&states).await, Some(old));

    std::fs::remove_dir_all(dir).unwrap();
    for node in [a, b, c] {
        shutdown_node(node);
    }
}

#[tokio::test]
async fn cancelled_and_waiting_saves_are_tracked() {
    let dir = temp_dir();
    let state = RwLock::new(NodeState::new(
        "A".to_string(),
        "test-host".to_string(),
        "127.0.0.1".to_string(),
        7070,
        Orchestrator::new(DrfScheduler),
    ));
    state.write().await.load(&dir).unwrap();
    {
        let mut s = state.write().await;
        s.orchestrator
            .apps
            .insert("a".to_string(), Default::default());
        s.jobs_changed();
    }
    // Goes on writing after it is cancelled
    assert!(futures::poll!(Box::pin(save(&state))).is_pending());
    save(&state).await.unwrap();
    assert_eq!(state.read().await.saved_apps.len(), 1);

    // The second save starts while the first one ends, and hangs
    state.write().await.jobs_changed();
    let mut first = Box::pin(save(&state));
    assert!(futures::poll!(&mut first).is_pending());
    state.write().await.raft.term += 1;
    let pipe = dir.join("raft-7070.partial");
    let made = std::process::Command::new("mkfifo").arg(&pipe).status();
    assert!(made.unwrap().success());
    let both = futures::future::join(save(&state), first);
    let ended = tokio::time::timeout(Duration::from_millis(500), both).await;
    let is_noticed = state.read().await.unsaved_since.is_some();
    drop(std::fs::File::options().read(true).write(true).open(&pipe));
    assert!(ended.is_err());
    assert!(is_noticed);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn votes_are_remembered_after_a_restart() {
    let dir = temp_dir();
    let new_state = || {
        NodeState::new(
            "A".to_string(),
            "test-host".to_string(),
            "127.0.0.1".to_string(),
            7070,
            Orchestrator::new(DrfScheduler),
        )
    };
    let vote = |s: &mut NodeState, candidate: &str| {
        matches!(
            s.raft
                .handle_vote_request(candidate.to_string(), 7, Default::default()),
            raft::RaftMessage::VoteResponse { granted: true, .. }
        )
    };

    let before = RwLock::new(new_state());
    before.write().await.load(&dir).unwrap();
    assert!(vote(&mut *before.write().await, "B"));
    save(&before).await.unwrap();

    let mut after = new_state();
    after.load(&dir).unwrap();
    assert_eq!(after.raft.term, 7);
    assert!(!vote(&mut after, "C"));
    assert!(vote(&mut after, "B"));

    // Apps that are not saved must not be mistaken for saved ones
    let app = |id: &str| mesh::undergrid::App {
        id: id.to_string(),
        ..Default::default()
    };
    let add = |s: &mut NodeState, id: &str| {
        s.orchestrator.apps.insert(id.to_string(), app(id));
        s.jobs_changed();
    };
    add(&mut *before.write().await, "saved");
    save(&before).await.unwrap();
    let restarted = RwLock::new(new_state());
    restarted.write().await.load(&dir).unwrap();
    std::fs::create_dir(dir.join("jobs-7070.partial")).unwrap();
    for state in [&before, &restarted] {
        add(&mut *state.write().await, "new");
        assert!(save(state).await.is_err());
        assert_eq!(state.read().await.saved_apps, [app("saved")]);
    }

    // Starting without the saved state could lose jobs
    std::fs::write(dir.join("raft-7070.json"), "{\"term\":").unwrap();
    assert!(new_state().load(&dir).is_err());
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn a_dead_node_can_be_removed_by_the_user() {
    use mesh::undergrid::ForgetNodeRequest;

    let a = start_node("A", allocate_port()).await;
    let b = start_node("B", allocate_port()).await;
    let pool = ClientPool::new(test_token());
    wire_peers(&[&a, &b]).await;

    let mut client = pool
        .get(&format!("http://127.0.0.1:{}", a.port))
        .await
        .unwrap();
    let mut forget = async |node: &str| {
        client
            .forget_node(ForgetNodeRequest {
                node: node.to_string(),
            })
            .await
            .unwrap()
            .into_inner()
    };

    assert!(forget("nope").await.error.contains("Unknown node"));
    assert!(forget("B").await.error.contains("still running"));
    assert_eq!(get_peers(&a.state).await.len(), 1);

    shutdown_node(b);
    sleep(Duration::from_millis(300)).await;
    assert!(forget("B").await.success);
    run_raft_ticks(&[&a.state], &pool, Duration::from_secs(2)).await;
    assert!(matches!(get_role(&a.state).await, raft::Role::Leader));

    shutdown_node(a);
}

fn make_bundle(app_id: &str, compose: &str) -> Vec<u8> {
    let dir = temp_dir();
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("compose.yaml"), compose).unwrap();
    std::fs::write(dir.join(".env"), "GREETING=hello").unwrap();
    let tar = std::process::Command::new("tar")
        .args(["-czf", "-", "compose.yaml", ".env"])
        .current_dir(&dir)
        .output()
        .unwrap();
    std::fs::remove_dir_all(dir).unwrap();
    mesh::secrets::seal(&test_token(), app_id, &tar.stdout).unwrap()
}

/// Polls the status of the only app
async fn wait_for_app(
    client: &mut agent::client::client_pool::Client,
    done: impl Fn(&mesh::undergrid::AppStatus) -> bool,
) -> bool {
    for _ in 0..60 {
        let apps = client.get_apps(mesh::undergrid::GetAppsRequest {}).await;
        if let Ok(apps) = apps
            && apps.into_inner().apps.first().is_some_and(&done)
        {
            return true;
        }
        sleep(Duration::from_millis(500)).await;
    }
    false
}

// Needs Docker, which would block the heartbeats on a single thread
#[tokio::test(flavor = "multi_thread")]
async fn app_is_deployed_restarted_and_removed() {
    use mesh::undergrid::{
        App, AppAction, ChangeAppRequest, DeployAppRequest, GetAppLogsRequest, GetAppsRequest,
    };

    let node = start_node("A", allocate_port()).await;
    let dir = temp_dir();
    node.state.write().await.load(&dir).unwrap();
    set_fake_resources(&node.state).await;
    let pool = ClientPool::new(test_token());
    let (state, tick_pool) = (node.state.clone(), pool.clone());
    let ticks = tokio::spawn(async move {
        loop {
            agent::node::runner::handle_raft_tick(&state, &tick_pool).await;
            agent::node::runner::handle_orchestrator_tick(&state, &tick_pool).await;
            sleep(Duration::from_millis(50)).await;
        }
    });
    let apps = tokio::spawn(agent::apps::run_apps(node.state.clone(), test_token()));
    let fence = tokio::spawn(agent::apps::stop_cut_off_apps(node.state.clone()));
    sleep(Duration::from_millis(1500)).await;

    let mut client = pool
        .get(&format!("http://127.0.0.1:{}", node.port))
        .await
        .unwrap();
    let app = |compose: &str| DeployAppRequest {
        app: Some(App {
            id: "test".to_string(),
            cpu_cores: 0.1,
            memory_bytes: 1000,
            disk_bytes: 1000,
            bundle: make_bundle("test", compose),
            auto_recover_minutes: Some(3),
            ..Default::default()
        }),
        ..Default::default()
    };

    let outside = "services: {a: {image: 'alpine:latest', volumes: ['/etc:/x']}}";
    let rejected = client.deploy_app(app(outside)).await.unwrap().into_inner();
    assert!(rejected.error.contains("mounts /etc"), "{}", rejected.error);

    let compose = "
services:
  once:
    image: alpine:latest
    command: [echo, '${GREETING}']
  web:
    image: alpine:latest
    init: true
    command: [sleep, '1000']
    restart: always
    depends_on: {once: {condition: service_completed_successfully}}
  sick:
    image: alpine:latest
    init: true
    command: [sleep, '1000']
    restart: always
    healthcheck: {test: 'false', interval: 1s, retries: 1}
";
    let deployed = client.deploy_app(app(compose)).await.unwrap().into_inner();
    assert!(deployed.accepted, "{}", deployed.error);
    let web_runs = |s: &mesh::undergrid::AppStatus| {
        s.report.as_ref().is_some_and(|r| {
            r.services
                .iter()
                .any(|s| s.name == "web" && s.state == "running")
        })
    };
    assert!(wait_for_app(&mut client, web_runs).await);

    let logs = client
        .get_app_logs(GetAppLogsRequest {
            app_id: "test".to_string(),
            service: "once".to_string(),
        })
        .await
        .unwrap()
        .into_inner()
        .logs;
    assert!(logs.contains("hello"), "{}", logs);

    let sick_restarted = |s: &mesh::undergrid::AppStatus| {
        s.report.as_ref().is_some_and(|r| {
            let restarts = |name| r.services.iter().any(|s| s.name == name && s.restarts > 0);
            restarts("sick") && !restarts("web")
        })
    };
    assert!(wait_for_app(&mut client, sick_restarted).await);

    let project = format!("undergrid-{}-test", node.port);
    let web_container = || {
        let output = std::process::Command::new("docker")
            .args(["ps", "-q", "--filter"])
            .arg(format!("name={}-web", project))
            .output()
            .unwrap();
        String::from_utf8(output.stdout).unwrap()
    };
    let web_start = || {
        let output = std::process::Command::new("docker")
            .args(["inspect", "-f", "{{.State.Running}} {{.State.StartedAt}}"])
            .arg(format!("{}-web-1", project))
            .output()
            .unwrap();
        String::from_utf8(output.stdout).unwrap()
    };
    let first_start = web_start();
    let restarted = || {
        let start = web_start();
        start.starts_with("true") && start != first_start
    };
    // Also while the disk is full
    let blocked = dir.join(format!("jobs-{}.partial", node.port));
    std::fs::create_dir(&blocked).unwrap();
    node.state.write().await.jobs_changed();
    std::process::Command::new("docker")
        .args(["kill", web_container().trim()])
        .output()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(25);
    while !restarted() && Instant::now() < deadline {
        sleep(Duration::from_millis(500)).await;
    }
    assert!(restarted(), "Killed service was not restarted");
    {
        let s = node.state.read().await;
        assert!(s.saved_version() < s.raft.data_version);
    }
    std::fs::remove_dir(&blocked).unwrap();

    // Without the majority it could soon run elsewhere
    for id in ["B", "C"] {
        node.state.write().await.raft.add_peer(make_peer(id, 1));
    }
    sleep(Duration::from_secs(4)).await;
    let secs = Duration::from_secs(121);
    let long_ago = (
        std::time::SystemTime::now() - secs,
        tokio::time::Instant::now() - secs,
    );
    node.state.write().await.last_synced = Some(long_ago);
    // Also while its data is copied
    let lock = node.state.write().await.app_lock("test");
    let lock = lock.lock_owned().await;
    let deadline = Instant::now() + Duration::from_secs(40);
    while !web_container().is_empty() && Instant::now() < deadline {
        sleep(Duration::from_millis(500)).await;
    }
    assert!(web_container().is_empty(), "Runs although it is cut off");
    drop(lock);
    for id in ["B", "C"] {
        node.state.write().await.raft.remove_peer(id);
    }
    let deadline = Instant::now() + Duration::from_secs(40);
    while web_container().is_empty() && Instant::now() < deadline {
        sleep(Duration::from_millis(500)).await;
    }
    assert!(!web_container().is_empty(), "Does not start again");

    let change = ChangeAppRequest {
        app_id: "test".to_string(),
        action: AppAction::Remove as i32,
    };
    assert!(
        client
            .change_app(change)
            .await
            .unwrap()
            .into_inner()
            .accepted
    );
    let deadline = Instant::now() + Duration::from_secs(30);
    // Deleted after the containers
    let marker = dir.join(format!("apps-{}/test.deployed", node.port));
    while marker.exists() && Instant::now() < deadline {
        sleep(Duration::from_millis(500)).await;
    }
    assert!(!marker.exists());
    assert!(web_container().is_empty());
    let apps_left = client.get_apps(GetAppsRequest {}).await.unwrap();
    assert!(apps_left.into_inner().apps.is_empty());

    apps.abort();
    fence.abort();
    ticks.abort();
    shutdown_node(node);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Runs a script in a volume and returns what it printed
fn in_volume(volume: &str, script: &str) -> String {
    let mount = format!("{}:/v", volume);
    let output = std::process::Command::new("docker")
        .args([
            "run", "--rm", "-w", "/v", "-v", &mount, "alpine:3", "sh", "-c",
        ])
        .arg(script)
        .output()
        .unwrap();
    String::from_utf8(output.stdout).unwrap()
}

fn has_volume(volume: &str) -> bool {
    std::process::Command::new("docker")
        .args(["volume", "inspect", volume])
        .output()
        .unwrap()
        .status
        .success()
}

fn push_request(
    file: &str,
    replace: bool,
    is_valid: bool,
) -> impl futures::Stream<Item = mesh::undergrid::VolumeData> + use<> {
    use mesh::undergrid::{VolumeData, VolumeTarget, volume_data::Part};
    let dir = temp_dir();
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join(file), file).unwrap();
    let tar = std::process::Command::new("tar")
        .args(["-cf", "-", "."])
        .current_dir(&dir)
        .output()
        .unwrap()
        .stdout;
    std::fs::remove_dir_all(dir).unwrap();
    let hash = if is_valid {
        mesh::transfer::sha256(&tar)
    } else {
        vec![0; 32]
    };
    let target = VolumeTarget {
        app_id: "test".to_string(),
        volume: "data".to_string(),
        keep_owners: false,
        replace,
    };
    futures::stream::iter(
        [Part::Target(target), Part::Data(tar), Part::Sha256(hash)]
            .map(|part| VolumeData { part: Some(part) }),
    )
}

#[tokio::test]
async fn apps_move_if_new_limits_do_not_fit() {
    use mesh::undergrid::App;

    let node = start_node("A", allocate_port()).await;
    let other = start_node("B", allocate_port()).await;
    wire_peers(&[&node, &other]).await;
    // 4 cores, 8 MB of memory with 6 MB free
    set_fake_resources(&node.state).await;
    let app = |id: &str, node_id: &str, cpu_cores, memory_bytes| App {
        id: id.to_string(),
        node_id: node_id.to_string(),
        cpu_cores,
        memory_bytes,
        disk_bytes: 1,
        running: true,
        ..Default::default()
    };
    let mut s = node.state.write().await;
    for a in [
        app("x", "A", 1.0, 1_000_000),
        app("neighbour", "A", 2.0, 1_000_000),
        app("away", "gone", 1.0, 1),
        app("waiting", "", 1.0, 1),
    ] {
        s.orchestrator.apps.insert(a.id.clone(), a);
    }
    assert_eq!(s.needs_move(&app("new", "", 9.0, 1)), Ok(false));
    assert_eq!(s.needs_move(&app("waiting", "", 9.0, 1)), Ok(false));
    assert_eq!(s.needs_move(&app("away", "", 1.0, 1)), Ok(false));
    assert!(s.needs_move(&app("away", "", 1.1, 1)).is_err());

    assert_eq!(s.needs_move(&app("x", "", 2.0, 1_000_000)), Ok(false));
    assert_eq!(s.needs_move(&app("x", "", 2.1, 1_000_000)), Ok(true));
    assert!(s.needs_move(&app("x", "", 4.1, 1_000_000)).is_err());
    // Its own memory is free as well
    assert_eq!(s.needs_move(&app("x", "", 1.0, 7_000_000)), Ok(false));
    assert!(s.needs_move(&app("x", "", 1.0, 7_000_001)).is_err());
    let with_gpu = App {
        gpu: true,
        ..app("x", "", 1.0, 1_000_000)
    };
    assert!(s.needs_move(&with_gpu).is_err());
    s.peer_resources.get_mut("B").unwrap().gpu = true;
    assert_eq!(s.needs_move(&with_gpu), Ok(true));

    // A stopped app does not use its memory
    s.orchestrator.apps.get_mut("x").unwrap().running = false;
    assert!(s.needs_move(&app("x", "", 1.0, 6_500_000)).is_err());

    // It still has to move after another deploy, unless that lowers the limits
    let waiting = App {
        needs_move: true,
        ..app("x", "A", 3.0, 1_000_000)
    };
    s.orchestrator.apps.insert("x".to_string(), waiting);
    assert_eq!(s.needs_move(&app("x", "", 3.0, 1_000_000)), Ok(true));
    assert_eq!(s.needs_move(&app("x", "", 2.5, 1_000_000)), Ok(true));
    assert_eq!(s.needs_move(&app("x", "", 1.0, 1_000_000)), Ok(false));

    // B only has room for one of them, and it does not know the newest settings of its own
    s.peer_resources.get_mut("B").unwrap().cpu.cpu_cores = 3;
    s.orchestrator.apps.remove("waiting");
    for (id, node_id, cpu_cores) in [("x", "A", 2.0), ("y", "A", 1.5), ("behind", "B", 0.2)] {
        let waiting = App {
            needs_move: true,
            ..app(id, node_id, cpu_cores, 1)
        };
        s.orchestrator.apps.insert(id.to_string(), waiting);
    }
    s.orchestrator.apps.get_mut("neighbour").unwrap().cpu_cores = 0.1;
    // An app that is on its way only needs room once
    s.moving_apps.insert("x".to_string(), "B".to_string());
    let x = s.orchestrator.apps["x"].clone();
    assert!(s.has_room("B", &x));
    assert_eq!(s.other_node(&x).as_deref(), Some("B"));
    assert!(!s.has_room("B", &s.orchestrator.apps["y"]));
    s.moving_apps.clear();
    s.raft.role = raft::Role::Leader;
    drop(s);
    let pool = ClientPool::new(test_token());
    agent::node::runner::handle_orchestrator_tick(&node.state, &pool).await;
    assert_eq!(node.state.read().await.moving_apps.len(), 1);
    // There is no compose file
    for _ in 0..100 {
        if node.state.read().await.moving_apps.is_empty() {
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    let s = node.state.read().await;
    let x = s.orchestrator.apps["x"].clone();
    let text = s.describe_move(&x);
    assert!(text.contains("moving failed"), "{}", text);
    assert_eq!(s.other_node(&x), None);
    // A new version can try it again
    let new = App {
        bundle: vec![1; 24],
        ..x
    };
    assert_eq!(s.other_node(&new).as_deref(), Some("B"));
}

// Needs Docker, which would block the heartbeats on a single thread
#[tokio::test(flavor = "multi_thread")]
async fn app_moves_with_its_data() {
    use mesh::undergrid::{
        App, AppAction, ChangeAppRequest, DeployAppRequest, MoveAppRequest, PullVolumeRequest,
    };

    let nodes = [
        start_node("A", allocate_port()).await,
        start_node("B", allocate_port()).await,
    ];
    wire_peers(&[&nodes[0], &nodes[1]]).await;
    let pool = ClientPool::new(test_token());
    let mut tasks = vec![];
    let mut dirs = vec![];
    for node in &nodes {
        let dir = temp_dir();
        node.state.write().await.load(&dir).unwrap();
        dirs.push(dir);
        set_fake_resources(&node.state).await;
        let (state, tick_pool) = (node.state.clone(), pool.clone());
        tasks.push(tokio::spawn(async move {
            loop {
                agent::node::runner::handle_raft_tick(&state, &tick_pool).await;
                agent::node::runner::handle_orchestrator_tick(&state, &tick_pool).await;
                sleep(Duration::from_millis(50)).await;
            }
        }));
        let apps = agent::apps::run_apps(node.state.clone(), test_token());
        tasks.push(tokio::spawn(apps));
    }
    sleep(Duration::from_millis(3000)).await;

    let addr = |node: &TestNode| format!("http://127.0.0.1:{}", node.port);
    let compose = "
services:
  web:
    image: alpine:3
    init: true
    command: [sleep, '1000']
    restart: always
    volumes: ['data:/data']
volumes: {data: {}}
";
    let app = App {
        id: "test".to_string(),
        cpu_cores: 0.1,
        memory_bytes: 1000,
        disk_bytes: 1000,
        bundle: make_bundle("test", compose),
        ..Default::default()
    };
    let mut client = pool.get(&addr(&nodes[0])).await.unwrap();
    let mut error = String::new();
    for _ in 0..10 {
        // A slow disk delays the heartbeats, so the leader can change
        let request = DeployAppRequest {
            app: Some(app.clone()),
            ..Default::default()
        };
        error = match client.deploy_app(request).await {
            Ok(response) => response.into_inner().error,
            Err(e) => e.to_string(),
        };
        if error.is_empty() {
            break;
        }
        sleep(Duration::from_secs(1)).await;
    }
    assert_eq!(error, "");

    let place = || async {
        for _ in 0..200 {
            if let Some(app) = nodes[0].state.read().await.orchestrator.apps.get("test")
                && !app.node_id.is_empty()
            {
                return app.clone();
            }
            sleep(Duration::from_millis(100)).await;
        }
        panic!("App was not placed");
    };
    let placed = place().await;
    let (old, new) = if placed.node_id == "A" {
        (0, 1)
    } else {
        (1, 0)
    };
    let marker = |i: usize, kind: &str| {
        let apps = format!("apps-{}/test.{}", nodes[i].port, kind);
        dirs[i].join(apps)
    };
    let volume = |i: usize| format!("undergrid-{}-test_data", nodes[i].port);
    let wait_until = async |done: &dyn Fn() -> bool| {
        for _ in 0..300 {
            if done() {
                return;
            }
            sleep(Duration::from_millis(100)).await;
        }
        panic!("Timed out");
    };
    let is_deployed =
        |i| std::fs::read_to_string(marker(i, "deployed")).is_ok_and(|m| !m.is_empty());
    wait_until(&|| is_deployed(old)).await;

    // Existing files are only replaced by a complete copy
    let mut node = pool.open(&addr(&nodes[old])).unwrap();
    in_volume(&volume(old), "chown 70:80 . && echo old > '.a b'");
    assert!(
        node.push_volume(push_request("new", false, true))
            .await
            .is_err()
    );
    assert!(
        node.push_volume(push_request("new", true, false))
            .await
            .is_err()
    );
    assert_eq!(in_volume(&volume(old), "ls -A"), ".a b\n");
    node.push_volume(push_request("new", true, true))
        .await
        .unwrap();
    let files = "ls -A && stat -c '%u:%g' . new && cat new";
    let expected = "new\n70:80\n70:80\nnew";
    assert_eq!(in_volume(&volume(old), files), expected);

    // Older data on the other node is not overwritten
    let project = format!(
        "com.docker.compose.project=undergrid-{}-test",
        nodes[new].port
    );
    std::process::Command::new("docker")
        .args(["volume", "create", "--label", &project, "--label"])
        .args(["com.docker.compose.volume=data", &volume(new)])
        .output()
        .unwrap();
    let request = MoveAppRequest {
        app_id: "test".to_string(),
        hostname: nodes[new].node_id.clone(),
    };
    let refused = node.move_app(request).await.unwrap_err();
    assert!(refused.message().contains("older data"), "{}", refused);
    assert_eq!(place().await.node_id, nodes[old].node_id);
    std::process::Command::new("docker")
        .args(["volume", "rm", &volume(new)])
        .output()
        .unwrap();

    // It moves by itself if it does not recover
    let deadline = Instant::now() + Duration::from_secs(40);
    while place().await.node_id == nodes[old].node_id && Instant::now() < deadline {
        let deployment = agent::apps::deployment(&place().await);
        // The real check of the app replaces the report
        for node in &nodes {
            let report = mesh::undergrid::AppReport {
                app_id: "test".to_string(),
                node_id: nodes[old].node_id.clone(),
                failing: true,
                deployment: deployment.clone(),
                ..Default::default()
            };
            let mut s = node.state.write().await;
            s.app_reports.insert("test".to_string(), report);
        }
        sleep(Duration::from_millis(100)).await;
    }
    let moved = place().await;
    assert_eq!(moved.node_id, nodes[new].node_id);
    assert!(moved.failed_nodes.contains_key(&nodes[old].node_id));
    assert_eq!(in_volume(&volume(new), files), expected);
    wait_until(&|| is_deployed(new) && !marker(old, "deployed").exists()).await;
    assert!(!marker(new, "spare").exists());

    // A broken move back starts the app again and keeps the older copy
    let is_running = |i: usize| {
        let output = std::process::Command::new("docker")
            .args(["ps", "-q", "--filter"])
            .arg(format!("name=undergrid-{}-test-web", nodes[i].port))
            .output()
            .unwrap();
        !output.stdout.is_empty()
    };
    let mut node = pool.open(&addr(&nodes[new])).unwrap();
    let back = MoveAppRequest {
        app_id: "test".to_string(),
        hostname: nodes[old].node_id.clone(),
    };
    in_volume(&volume(new), "mkdir .undergrid-old");
    let broken = node.move_app(back.clone()).await.unwrap_err();
    assert!(broken.message().contains("interrupted"), "{}", broken);
    in_volume(&volume(new), "rmdir .undergrid-old");
    assert!(is_running(new));
    assert_eq!(in_volume(&volume(old), files), expected);

    // The old volume is kept until the app is healthy
    let service = NodeAgentService::new(nodes[old].state.clone(), pool.clone());
    service.remove_spares(Duration::from_secs(600)).await;
    assert!(has_volume(&volume(old)));
    for _ in 0..60 {
        for i in [0, 1] {
            // Heartbeats are not running in this test
            let report = nodes[new]
                .state
                .read()
                .await
                .app_reports
                .get("test")
                .cloned();
            if let Some(report) = report {
                let mut s = nodes[i].state.write().await;
                s.app_reports.insert("test".to_string(), report);
            }
        }
        service.remove_spares(Duration::ZERO).await;
        if !has_volume(&volume(old)) {
            break;
        }
        sleep(Duration::from_millis(500)).await;
    }
    assert!(!has_volume(&volume(old)));
    assert_eq!(in_volume(&volume(new), files), expected);

    // The data of a stopped app can be copied on a node where it never ran
    let stop = ChangeAppRequest {
        app_id: "test".to_string(),
        action: AppAction::Stop as i32,
    };
    client.change_app(stop).await.unwrap();
    wait_until(&|| !is_running(new)).await;
    node.move_app(back).await.unwrap();
    let mut node = pool.open(&addr(&nodes[old])).unwrap();
    let pull = PullVolumeRequest {
        app_id: "test".to_string(),
        volume: "data".to_string(),
    };
    let mut stream = node.pull_volume(pull).await.unwrap().into_inner();
    let mut tar = Vec::new();
    mesh::transfer::receive(&mut stream, &mut tar)
        .await
        .unwrap();
    assert!(tar.starts_with(b"./"));
    assert!(!is_running(old));

    // New limits that its node cannot fulfill move it with its data
    for node in &nodes {
        let mut guard = node.state.write().await;
        let s = &mut *guard;
        let snapshot = match s.raft.node_id == nodes[old].node_id {
            true => s.last_snapshot.as_mut(),
            false => s.peer_resources.get_mut(&nodes[old].node_id),
        };
        snapshot.unwrap().cpu.cpu_cores = 1;
    }
    let mut error = String::new();
    for cpu_cores in [5.0, 3.0] {
        for _ in 0..10 {
            let request = DeployAppRequest {
                app: Some(App {
                    cpu_cores,
                    bundle: make_bundle("test", compose),
                    ..app.clone()
                }),
                ..Default::default()
            };
            error = match client.deploy_app(request).await {
                Ok(response) => response.into_inner().error,
                Err(e) => e.to_string(),
            };
            if error.is_empty() || error.contains("no other node") {
                break;
            }
            sleep(Duration::from_secs(1)).await;
        }
        if cpu_cores == 5.0 {
            assert!(error.contains("no other node"), "{}", error);
            assert_eq!(place().await.cpu_cores, 0.1);
        }
    }
    assert_eq!(error, "");
    wait_until(&|| is_deployed(new) && is_running(new) && !is_running(old)).await;
    let moved = place().await;
    assert_eq!(moved.node_id, nodes[new].node_id);
    assert!(!moved.needs_move && moved.failed_nodes.is_empty());
    assert_eq!(in_volume(&volume(new), files), expected);

    // Docker could still be starting containers
    let mut locks = vec![];
    for node in &nodes {
        let lock = node.state.write().await.app_lock("test");
        locks.push(lock.lock_owned().await);
    }
    for task in tasks {
        task.abort();
    }
    for i in [0, 1] {
        let project = format!("undergrid-{}-test", nodes[i].port);
        std::process::Command::new("docker")
            .args(["compose", "-p", &project, "down", "-t", "0"])
            .current_dir("/")
            .output()
            .unwrap();
    }
    std::process::Command::new("docker")
        .args(["volume", "rm", &volume(new), &volume(old)])
        .output()
        .unwrap();
    for (node, dir) in nodes.into_iter().zip(dirs) {
        shutdown_node(node);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

fn create_volume(port: u16, app: &str) -> String {
    let volume = format!("undergrid-{}-{}_data", port, app);
    let project = format!("com.docker.compose.project=undergrid-{}-{}", port, app);
    std::process::Command::new("docker")
        .args(["volume", "create", "--label", &project, "--label"])
        .args(["com.docker.compose.volume=data", &volume])
        .output()
        .unwrap();
    volume
}

// Needs Docker, which would block the heartbeats on a single thread
#[tokio::test(flavor = "multi_thread")]
async fn volumes_of_an_older_app_are_not_reused() {
    let dir = temp_dir();
    let port = allocate_port();
    let volume = create_volume(port, "test");
    let app = |created_ms| mesh::undergrid::App {
        id: "test".to_string(),
        created_ms,
        ..Default::default()
    };
    let data = agent::apps::data::AppData::new(&dir, port, "test");

    data.claim_spare(&app(2)).await.unwrap();
    assert!(has_volume(&volume));
    data.mark_spare(&app(1), None).unwrap();
    data.claim_spare(&app(1)).await.unwrap();
    assert!(has_volume(&volume));
    assert_eq!(data.spare(), None);

    data.mark_spare(&app(1), None).unwrap();
    data.claim_spare(&app(2)).await.unwrap();
    assert!(!has_volume(&volume));
    assert_eq!(data.spare(), None);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn app_is_not_assigned_to_a_node_that_left() {
    let node = start_node("A", allocate_port()).await;
    let pool = ClientPool::new(test_token());
    run_raft_ticks(&[&node.state], &pool, Duration::from_millis(1500)).await;
    let app = mesh::undergrid::App {
        id: "test".to_string(),
        node_id: "A".to_string(),
        created_ms: 1,
        ..Default::default()
    };
    let request = mesh::undergrid::AssignAppRequest {
        app_id: "test".to_string(),
        from_node_id: "A".to_string(),
        to_node_id: "gone".to_string(),
        created_ms: 1,
        deployment: agent::apps::deployment(&app),
        restore: None,
    };
    let mut client = pool
        .get(&format!("http://127.0.0.1:{}", node.port))
        .await
        .unwrap();
    // The second one is left from an attempt without a majority
    for node_id in ["A", "gone"] {
        let current = mesh::undergrid::App {
            node_id: node_id.to_string(),
            ..app.clone()
        };
        let mut s = node.state.write().await;
        s.orchestrator.apps.insert("test".to_string(), current);
        drop(s);
        let error = client.assign_app(request.clone()).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        let s = node.state.read().await;
        assert_eq!(s.orchestrator.apps["test"].node_id, "A");
        assert!(s.orchestrator.apps["test"].failed_nodes.is_empty());
    }
    shutdown_node(node);
}

#[tokio::test]
async fn follower_is_synced_once_it_has_the_leaders_version() {
    let leader = start_node("A", allocate_port()).await;
    let follower = start_node("B", allocate_port()).await;
    let pool = ClientPool::new(test_token());
    wire_peers(&[&leader, &follower]).await;
    let addr = format!("http://127.0.0.1:{}", follower.port);
    let newer = raft::DataVersion { term: 1, index: 5 };

    let request = mesh::undergrid::AppendEntriesRequest {
        term: 1,
        leader_id: "A".to_string(),
        data_version: Some(newer.into()),
        members: vec![],
    };
    agent::client::send_append_entries(&pool, &addr, request)
        .await
        .unwrap();
    // Its apps may have moved to another node
    assert!(!follower.state.read().await.last_synced.is_some());

    let mut request = leader.state.read().await.jobs_request();
    request.term = 1;
    request.data_version = Some(newer.into());
    request.apps = vec![mesh::undergrid::App {
        id: "web".to_string(),
        ..Default::default()
    }];
    agent::client::replicate_jobs(&pool, &addr, request)
        .await
        .unwrap();
    let s = follower.state.read().await;
    assert!(s.last_synced.is_some());
    assert!(s.orchestrator.apps.contains_key("web"));
    drop(s);

    shutdown_node(leader);
    shutdown_node(follower);
}

#[tokio::test]
async fn dropped_node_rejoins_and_forgets_dead_members() {
    let a = start_node("A", allocate_port()).await;
    let b = start_node("B", allocate_port()).await;
    let c = start_node("C", allocate_port()).await;
    let pool = ClientPool::new(test_token());
    // The cluster dropped C while it was asleep
    wire_peers(&[&a, &b]).await;
    run_raft_ticks(&[&a.state, &b.state], &pool, Duration::from_secs(3)).await;
    {
        let mut s = c.state.write().await;
        s.raft.add_peer(make_peer("A", a.port));
        s.raft.add_peer(make_peer("dead", allocate_port()));
    }

    agent::node::discovery::rejoin(&c.state, &pool).await;
    let states = [&a.state, &b.state, &c.state];
    run_raft_ticks(&states, &pool, Duration::from_secs(3)).await;

    assert!(all_agree_on_leader(&states).await);
    for state in states {
        let peers = get_peers(state).await;
        assert_eq!(peers.len(), 2, "{:?}", peers);
        assert!(peers.iter().all(|p| p.node_id != "dead"));
    }

    shutdown_node(a);
    shutdown_node(b);
    shutdown_node(c);
}

#[tokio::test]
async fn nodes_with_jobs_of_different_clusters_do_not_join() {
    let a = start_node("A", allocate_port()).await;
    let b = start_node("B", allocate_port()).await;
    let new = start_node("C", allocate_port()).await;
    let pool = ClientPool::new(test_token());
    for (node, job) in [(&a, "job-a"), (&b, "job-b")] {
        run_raft_ticks(&[&node.state], &pool, Duration::from_millis(1200)).await;
        let mut s = node.state.write().await;
        submit_tasks_to_orchestrator(&mut s, job, vec![make_proto_task("a", vec![])]);
        s.jobs_changed();
        drop(s);
        save(&node.state).await.unwrap();
    }
    let known = |node: &TestNode, id: &str, port: u16| {
        let (state, peer) = (node.state.clone(), make_peer(id, port));
        async move { state.write().await.raft.add_peer(peer) }
    };

    // Neither side adds the other one
    known(&b, "A", a.port).await;
    agent::node::discovery::rejoin(&b.state, &pool).await;
    assert!(get_peers(&a.state).await.is_empty());

    // A new node joins only the first of the two
    known(&new, "A", a.port).await;
    known(&new, "B", b.port).await;
    agent::node::discovery::rejoin(&new.state, &pool).await;
    assert_eq!(get_peers(&a.state).await.len(), 1);
    assert_eq!(get_peers(&b.state).await.len(), 1);

    let s = a.state.read().await;
    assert!(s.orchestrator.get_job_status("job-a").is_some());
    let mut foreign = b.state.read().await.jobs_request();
    foreign.term = 99;
    drop(s);
    let addr = format!("http://127.0.0.1:{}", a.port);
    assert!(
        agent::client::replicate_jobs(&pool, &addr, foreign)
            .await
            .is_err()
    );

    shutdown_node(a);
    shutdown_node(b);
    shutdown_node(new);
}

// Needs Docker, which would block the heartbeats on a single thread
#[tokio::test(flavor = "multi_thread")]
async fn app_comes_back_from_a_copy() {
    use mesh::undergrid::{
        App, CopySource, DeployAppRequest, ForgetAppRequest, ForgetNodeRequest, GetAppFilesRequest,
        GetAppVolumesRequest, GetAppsRequest, GetNodesRequest, RemoveAppRequest, RestoreAppRequest,
        RunInAppRequest, run_in_app_request::Place,
    };

    let mut nodes = vec![
        start_node("A", allocate_port()).await,
        start_node("B", allocate_port()).await,
    ];
    wire_peers(&[&nodes[0], &nodes[1]]).await;
    let pool = ClientPool::new(test_token());
    let mut tasks = vec![];
    let mut dirs = vec![];
    for node in &nodes {
        let dir = temp_dir();
        node.state.write().await.load(&dir).unwrap();
        dirs.push(dir);
        set_fake_resources(&node.state).await;
        let (state, tick_pool) = (node.state.clone(), pool.clone());
        let ticks = tokio::spawn(async move {
            loop {
                agent::node::runner::handle_raft_tick(&state, &tick_pool).await;
                agent::node::runner::handle_orchestrator_tick(&state, &tick_pool).await;
                sleep(Duration::from_millis(50)).await;
            }
        });
        let apps = tokio::spawn(agent::apps::run_apps(node.state.clone(), test_token()));
        let service = NodeAgentService::new(node.state.clone(), pool.clone());
        tasks.push([ticks, apps, tokio::spawn(service.run_restores())]);
    }
    sleep(Duration::from_millis(3000)).await;

    let compose = "
services:
  once:
    image: alpine:3
    command: ['true']
  web:
    image: alpine:3
    init: true
    command: [sleep, '1000']
    restart: always
    volumes: ['data:/data']
volumes: {data: {}}
";
    let app = App {
        id: "test".to_string(),
        cpu_cores: 0.1,
        memory_bytes: 1000,
        disk_bytes: 1000,
        bundle: make_bundle("test", compose),
        ..Default::default()
    };
    let ports = [nodes[0].port, nodes[1].port];
    let addr = |i: usize| format!("http://127.0.0.1:{}", ports[i]);
    let volume = |i: usize| format!("undergrid-{}-test_data", ports[i]);
    let web = |i: usize, state: &str| {
        let output = std::process::Command::new("docker")
            .args(["ps", "-q", "--filter"])
            .arg(format!("name=undergrid-{}-test-web", ports[i]))
            .args(["--filter", &format!("status={}", state)])
            .output()
            .unwrap();
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    };
    let wait_until = async |done: &dyn Fn() -> bool| {
        for _ in 0..300 {
            if done() {
                return;
            }
            sleep(Duration::from_millis(100)).await;
        }
        panic!("Timed out");
    };
    let deploy = DeployAppRequest {
        app: Some(app),
        ..Default::default()
    };
    let mut client = pool.get(&addr(0)).await.unwrap();
    let deployed = client.deploy_app(deploy.clone()).await.unwrap();
    assert_eq!(deployed.into_inner().error, "");
    wait_until(&|| !web(0, "running").is_empty() || !web(1, "running").is_empty()).await;
    let old = web(0, "running").is_empty() as usize;
    let new = 1 - old;
    let service = |i: usize| NodeAgentService::new(nodes[i].state.clone(), pool.clone());
    let copies = |sources: Vec<CopySource>| -> Vec<_> {
        sources.into_iter().filter_map(|s| s.copy).collect()
    };

    // Both nodes get a copy, and the app keeps running
    in_volume(&volume(old), "chown 70:80 . && echo one > file");
    // Docker keeps volumes that were taken out of the compose file
    let unused = |i: usize| format!("undergrid-{}-test_unused", ports[i]);
    let project = format!("com.docker.compose.project=undergrid-{}-test", ports[old]);
    std::process::Command::new("docker")
        .args(["volume", "create", "--label", &project, "--label"])
        .args(["com.docker.compose.volume=unused", &unused(old)])
        .output()
        .unwrap();
    in_volume(&unused(old), "echo unused > file");
    let container = web(old, "running");
    for _ in 0..100 {
        // The app counts as started a bit later
        let mut attempts = Default::default();
        service(old)
            .copy_own_apps(&mut attempts, Duration::ZERO)
            .await;
        if !attempts.is_empty() {
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    let errors = nodes[old].state.read().await.copy_errors.clone();
    assert!(errors.is_empty(), "{:?}", errors);
    service(new).share_copies().await;
    let known = client
        .get_apps(GetAppsRequest {})
        .await
        .unwrap()
        .into_inner();
    let shared = copies(known.copies);
    assert_eq!(shared.len(), 2);
    assert_eq!(shared[0], shared[1]);
    assert_eq!(web(old, "running"), container);

    // Commands run in a service or with a volume, also from the other node
    let mut other = pool.open(&addr(new)).unwrap();
    let volumes = other.get_app_volumes(GetAppVolumesRequest {
        app_id: "test".to_string(),
    });
    assert_eq!(
        volumes.await.unwrap().into_inner().volumes,
        ["data", "unused"]
    );
    let mut run = async |place, script: &str| {
        let request = RunInAppRequest {
            app_id: "test".to_string(),
            place: Some(place),
            command: ["sh", "-c", script].map(String::from).to_vec(),
            input: b"in".to_vec(),
        };
        let response = other.run_in_app(request).await;
        response
            .map(|r| r.into_inner())
            .map_err(|e| e.message().to_string())
    };
    let web_service = || Place::Service("web".to_string());
    let data_volume = || Place::Volume("data".to_string());
    let result = run(web_service(), "cat; cat /data/file; exit 3").await;
    let result = result.unwrap();
    assert_eq!((&result.stdout[..], result.exit_code), (&b"inone\n"[..], 3));
    let result = run(data_volume(), "cat; cat file; stat -c %u file").await;
    assert_eq!(result.unwrap().stdout, b"inone\n0\n");
    for place in [web_service(), data_volume()] {
        // The answer comes after the end of the command
        let script = "yes | head -c 9000000; sleep 1; echo done > /tmp/done; exit 3";
        let result = run(place, script).await.unwrap();
        assert!(result.truncated && result.stdout.len() > 1_000_000);
        assert_eq!(result.exit_code, 3);
    }
    let result = run(web_service(), "cat /tmp/done").await.unwrap();
    assert_eq!(result.stdout, b"done\n");
    // Looking into an empty volume does not change its owner
    in_volume(&unused(old), "rm file && chown 1000 . && chmod 700 .");
    let owner = run(Place::Volume("unused".to_string()), "stat -c '%u %a' .").await;
    assert_eq!(owner.unwrap().stdout, b"1000 700\n");
    in_volume(&unused(old), "echo unused > file");
    let left = std::process::Command::new("docker")
        .args(["ps", "-q", "--filter"])
        .arg(format!("volume={}", volume(old)))
        .output()
        .unwrap();
    assert_eq!(String::from_utf8(left.stdout).unwrap().lines().count(), 1);
    let error = run(Place::Volume("other".to_string()), "ls").await;
    assert!(error.unwrap_err().contains("Unknown volume"));
    let lock = nodes[old].state.write().await.app_lock("test");
    let lock = lock.lock_owned().await;
    for place in [web_service(), data_volume()] {
        let waiting = run(place, "ls");
        let result = tokio::time::timeout(Duration::from_secs(2), waiting).await;
        assert!(result.is_err(), "Ran during a copy");
    }
    drop(lock);
    let lock = nodes[old].state.write().await.app_lock("test");
    for place in [web_service(), data_volume()] {
        let is_locked = async {
            sleep(Duration::from_millis(1500)).await;
            for _ in 0..15 {
                assert!(lock.try_lock().is_err(), "A copy could pause the command");
                sleep(Duration::from_millis(100)).await;
            }
        };
        let (result, ()) = tokio::join!(run(place, "sleep 4"), is_locked);
        assert_eq!(result.unwrap().exit_code, 0);
    }

    // Settings that were changed meanwhile are not overwritten
    let files = GetAppFilesRequest {
        app_id: "test".to_string(),
    };
    let bundle = client.get_app_files(files).await.unwrap().into_inner();
    assert_eq!(bundle.bundle, deploy.app.as_ref().unwrap().bundle);
    let outdated = DeployAppRequest {
        replaces: "other".to_string(),
        ..deploy.clone()
    };
    let refused = client.deploy_app(outdated).await.unwrap().into_inner();
    assert!(refused.error.contains("meanwhile"), "{}", refused.error);

    // Every node knows the resources of all nodes and the leader
    for i in [old, new] {
        let mut client = pool.get(&addr(i)).await.unwrap();
        let known = client.get_nodes(GetNodesRequest {}).await.unwrap();
        let known = known.into_inner();
        assert!(
            nodes
                .iter()
                .any(|n| Some(&n.node_id) == known.leader_id.as_ref())
        );
        assert_eq!(known.nodes.len(), 2);
        assert!(known.nodes.iter().all(|n| n.resources.is_some()));
    }

    // The agent could stop while the app is paused
    std::process::Command::new("docker")
        .args(["pause", &container])
        .output()
        .unwrap();
    wait_until(&|| web(old, "paused").is_empty() && web(old, "running") == container).await;

    // An app is only recovered if its node is gone
    let recover = RestoreAppRequest {
        app_id: "test".to_string(),
        node: Some(nodes[new].node_id.clone()),
        ..Default::default()
    };
    let mut client = pool.get(&addr(new)).await.unwrap();
    assert!(client.restore_app(recover.clone()).await.is_err());
    for task in &tasks[old] {
        task.abort();
    }
    nodes[old].shutdown_tx.take().unwrap().send(()).unwrap();
    let old_hostname = nodes[old].state.read().await.hostname.clone();
    // The app is still listed without a leader
    let mut status = Default::default();
    for _ in 0..100 {
        if let Ok(response) = client.get_apps(GetAppsRequest {}).await {
            status = response.into_inner().apps.remove(0);
            if !status.online {
                break;
            }
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert_eq!((&status.hostname, status.online), (&old_hostname, false));
    assert_eq!(status.address, "");
    let mut leader_id = Some(String::new());
    for _ in 0..50 {
        let cluster = client.get_nodes(GetNodesRequest {}).await.unwrap();
        leader_id = cluster.into_inner().leader_id;
        if leader_id.is_none() {
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(leader_id, None);
    let forget = ForgetNodeRequest {
        node: nodes[old].node_id.clone(),
    };
    let forgotten = client.forget_node(forget).await.unwrap().into_inner();
    assert_eq!(forgotten.error, "");
    let mut known = None;
    for _ in 0..50 {
        if let Ok(response) = client.get_apps(GetAppsRequest {}).await {
            known = Some(response.into_inner());
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    let status = known.unwrap().apps.remove(0);
    assert_eq!((status.hostname, status.online), (old_hostname, false));
    let mut error = String::new();
    for _ in 0..50 {
        // It has to become the leader first
        error = match client.restore_app(recover.clone()).await {
            Ok(response) => response.into_inner().error,
            Err(e) => e.message().to_string(),
        };
        if error.is_empty() {
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(error, "");
    wait_until(&|| !web(new, "running").is_empty()).await;
    let content = "stat -c '%u:%g' . && cat file";
    assert_eq!(in_volume(&volume(new), content), "70:80\none\n");

    assert_eq!(in_volume(&unused(new), "cat file"), "unused\n");

    // Without a last copy it keeps its data and runs on
    let remove = RemoveAppRequest {
        app_id: "test".to_string(),
        keep_volumes: false,
    };
    let limit = std::mem::take(&mut nodes[new].state.write().await.copy_limit);
    let mut error = String::new();
    for _ in 0..50 {
        let result = client.remove_app(remove.clone()).await;
        error = result.unwrap_err().message().to_string();
        if error.contains("last copy") {
            break;
        }
        sleep(Duration::from_millis(200)).await;
    }
    assert!(error.contains("last copy"), "{}", error);
    assert!(!web(new, "running").is_empty());
    assert_eq!(in_volume(&volume(new), content), "70:80\none\n");
    nodes[new].state.write().await.copy_limit = limit;

    // Removing it makes a last copy, which can be started again
    in_volume(&volume(new), "echo two > file");
    for _ in 0..50 {
        if client.remove_app(remove.clone()).await.is_ok() {
            break;
        }
        sleep(Duration::from_millis(200)).await;
    }
    assert!(!has_volume(&volume(new)));
    assert!(web(new, "running").is_empty());
    let known = client
        .get_apps(GetAppsRequest {})
        .await
        .unwrap()
        .into_inner();
    assert!(known.apps.is_empty());
    let created_ms = copies(known.copies)[0].created_ms;
    let restore = RestoreAppRequest {
        created_ms,
        ..recover
    };
    let restored = client.restore_app(restore).await.unwrap();
    assert_eq!(restored.into_inner().error, "");
    let known = client
        .get_apps(GetAppsRequest {})
        .await
        .unwrap()
        .into_inner();
    let report = known.apps[0].report.clone().unwrap_or_default();
    assert!(report.services.is_empty(), "Report of the removed app");
    wait_until(&|| !web(new, "running").is_empty()).await;
    assert_eq!(in_volume(&volume(new), content), "70:80\ntwo\n");

    // Only copies of a removed app can be deleted
    let forget = ForgetAppRequest {
        app_id: "test".to_string(),
        created_ms,
    };
    assert!(client.forget_app(forget.clone()).await.is_err());
    for _ in 0..50 {
        if client.remove_app(remove.clone()).await.is_ok() {
            break;
        }
        sleep(Duration::from_millis(200)).await;
    }

    // A new app with the same name starts empty and leaves the copy alone
    let deployed = client.deploy_app(deploy.clone()).await.unwrap();
    assert_eq!(deployed.into_inner().error, "");
    wait_until(&|| !web(new, "running").is_empty()).await;
    assert_eq!(in_volume(&volume(new), "ls -A"), "");
    client.forget_app(forget).await.unwrap();
    let known = client
        .get_apps(GetAppsRequest {})
        .await
        .unwrap()
        .into_inner();
    assert!(
        copies(known.copies)
            .iter()
            .all(|c| c.created_ms != created_ms)
    );

    // Volumes that were kept are not deleted for the copy
    in_volume(&volume(new), "echo old > file");
    let copier = NodeAgentService::new(nodes[new].state.clone(), pool.clone());
    for _ in 0..100 {
        let mut attempts = Default::default();
        copier.copy_own_apps(&mut attempts, Duration::ZERO).await;
        if !attempts.is_empty() {
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    in_volume(&volume(new), "echo three > file");
    let keep = RemoveAppRequest {
        keep_volumes: true,
        ..remove.clone()
    };
    client.remove_app(keep.clone()).await.unwrap();
    let reported = nodes[new].state.read().await.copies.nodes[&nodes[new].node_id].clone();
    assert_eq!(reported.older_data, ["test"]);
    let known = client.get_apps(GetAppsRequest {}).await.unwrap();
    let copy = copies(known.into_inner().copies).remove(0);
    let restore = RestoreAppRequest {
        app_id: "test".to_string(),
        created_ms: copy.created_ms,
        ..Default::default()
    };
    // Only used if it is chosen
    let refused = client.restore_app(restore.clone()).await.unwrap();
    let refused = refused.into_inner().error;
    assert!(refused.contains("Older data"), "{}", refused);
    let chosen = RestoreAppRequest {
        node: Some(nodes[new].node_id.clone()),
        ..restore.clone()
    };
    let restored = client.restore_app(chosen).await.unwrap();
    assert_eq!(restored.into_inner().error, "");
    let mut error = String::new();
    for _ in 0..100 {
        let s = nodes[new].state.read().await;
        error = s.copy_errors.get("test").cloned().unwrap_or_default();
        drop(s);
        if !error.is_empty() {
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert!(error.contains("older data"), "{}", error);
    client.remove_app(remove.clone()).await.unwrap();
    assert_eq!(in_volume(&volume(new), "cat file"), "three\n");

    // Volumes from before a move are used if they are newer than the copy
    let apps_dir = nodes[new].state.read().await.apps_dir();
    let data = agent::apps::data::AppData::new(&apps_dir, ports[new], "test");
    let moved = App {
        created_ms: copy.created_ms,
        ..Default::default()
    };
    data.mark_spare(&moved, Some(copy.taken_ms)).unwrap();
    let restored = client.restore_app(restore).await.unwrap();
    assert_eq!(restored.into_inner().error, "");
    // The container from before could still be running
    wait_until(&|| data.spare().is_none() && !web(new, "running").is_empty()).await;
    assert_eq!(in_volume(&volume(new), "cat file"), "three\n");

    // An app that has to start empty does not use older volumes
    client.remove_app(keep).await.unwrap();
    let mut fresh = deploy;
    fresh.app.as_mut().unwrap().empty = true;
    let deployed = client.deploy_app(fresh.clone()).await.unwrap();
    assert_eq!(deployed.into_inner().error, "");
    let mut status = Default::default();
    for _ in 0..200 {
        let known = client.get_apps(GetAppsRequest {}).await.unwrap();
        status = known.into_inner().apps.remove(0);
        let report = status.report.clone().unwrap_or_default();
        if report.error.contains("older data") {
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    let report = status.report.unwrap_or_default();
    assert!(report.error.contains("older data"), "{:?}", report);
    assert!(web(new, "running").is_empty());
    client.remove_app(remove).await.unwrap();
    assert_eq!(in_volume(&volume(new), "cat file"), "three\n");
    let deployed = client.deploy_app(fresh).await.unwrap();
    assert_eq!(deployed.into_inner().error, "");
    std::process::Command::new("docker")
        .args(["volume", "rm", &volume(new)])
        .output()
        .unwrap();
    wait_until(&|| !web(new, "running").is_empty()).await;
    assert_eq!(in_volume(&volume(new), "ls -A"), "");

    // Docker could still be starting containers
    let mut locks = vec![];
    for node in &nodes {
        let lock = node.state.write().await.app_lock("test");
        locks.push(lock.lock_owned().await);
    }
    for task in tasks.iter().flatten() {
        task.abort();
    }
    for i in [old, new] {
        let project = format!("undergrid-{}-test", ports[i]);
        std::process::Command::new("docker")
            .args(["compose", "-p", &project, "down", "-v", "-t", "0"])
            .output()
            .unwrap();
        std::process::Command::new("docker")
            .args(["volume", "rm", &volume(i), &unused(i)])
            .output()
            .unwrap();
    }
    for dir in dirs {
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[tokio::test]
async fn old_copies_do_not_replace_newer_ones() {
    use mesh::undergrid::{
        App, CopyInfo, ForgetAppRequest, NextCopyRequest, NodeCopies, RestoreAppRequest,
        node_agent_server::NodeAgent,
    };
    use tonic::Request;

    let a = start_node("A", allocate_port()).await;
    let b = start_node("B", allocate_port()).await;
    wire_peers(&[&a, &b]).await;
    let pool = ClientPool::new(test_token());
    run_raft_ticks(&[&a.state, &b.state], &pool, Duration::from_millis(3000)).await;
    let is_a = matches!(a.state.read().await.raft.role, raft::Role::Leader);
    let (leader, other) = if is_a { (&a, &b) } else { (&b, &a) };
    let app = App {
        id: "test".to_string(),
        node_id: leader.node_id.clone(),
        created_ms: 1,
        ..Default::default()
    };
    let mut s = leader.state.write().await;
    s.orchestrator.apps.insert(app.id.clone(), app);
    drop(s);
    let ticks_pool = pool.clone();
    let service = NodeAgentService::new(leader.state.clone(), pool);
    let copy = |created_ms| CopyInfo {
        app_id: "test".to_string(),
        created_ms,
        taken_ms: 5,
        bytes: 1,
    };
    let ask = async |node: &str, copies: Vec<CopyInfo>, pending: Option<CopyInfo>| {
        let request = NextCopyRequest {
            node_id: node.to_string(),
            copies: Some(NodeCopies {
                copies,
                limit_bytes: 100,
                ..Default::default()
            }),
            pending,
        };
        service.next_copy(Request::new(request)).await
    };

    // The app was recovered on the leader while the other node was gone
    let old = ask(&other.node_id, vec![], Some(copy(1))).await;
    assert!(old.unwrap_err().message().contains("not on this node"));
    let new = ask(&leader.node_id, vec![], Some(copy(1))).await;
    assert!(new.unwrap().into_inner().order.is_some());

    // A new leader does not know yet who has the newest copy
    leader.state.write().await.copies.nodes.clear();
    let restore = RestoreAppRequest {
        app_id: "test".to_string(),
        created_ms: 2,
        ..Default::default()
    };
    leader.state.write().await.orchestrator.apps.clear();
    let early = service.restore_app(Request::new(restore.clone())).await;
    assert_eq!(early.unwrap_err().code(), tonic::Code::Unavailable);
    let forget = ForgetAppRequest {
        app_id: "test".to_string(),
        created_ms: 1,
    };
    let early = service.forget_app(Request::new(forget)).await;
    assert_eq!(early.unwrap_err().code(), tonic::Code::Unavailable);
    let _ = ask(&other.node_id, vec![copy(1)], None).await;
    let unknown = service.restore_app(Request::new(restore)).await;
    assert_eq!(unknown.unwrap_err().code(), tonic::Code::FailedPrecondition);

    // The chosen node is used, even if only the other one has the copy
    let lost = App {
        id: "test".to_string(),
        node_id: "gone".to_string(),
        created_ms: 1,
        cpu_cores: 0.1,
        memory_bytes: 1000,
        ..Default::default()
    };
    let mut s = leader.state.write().await;
    s.orchestrator.apps.insert(lost.id.clone(), lost);
    drop(s);
    set_fake_resources(&leader.state).await;
    let recover = |node: &str| {
        let request = RestoreAppRequest {
            app_id: "test".to_string(),
            node: Some(node.to_string()),
            ..Default::default()
        };
        service.restore_app(Request::new(request))
    };
    let refused = recover("gone").await.unwrap_err();
    assert!(refused.message().contains("No node gone"), "{}", refused);
    let states = [&a.state, &b.state];
    let ticks = run_raft_ticks(&states, &ticks_pool, Duration::from_millis(1500));
    let (recovered, ()) = tokio::join!(recover(&leader.node_id), ticks);
    assert_eq!(recovered.unwrap().into_inner().error, "");
    let s = leader.state.read().await;
    assert_eq!(s.orchestrator.apps["test"].node_id, leader.node_id);
    drop(s);

    shutdown_node(a);
    shutdown_node(b);
}

#[tokio::test]
async fn apps_are_listed_without_a_leader() {
    use mesh::undergrid::{
        App, GetAppsRequest, MoveAppRequest, RemoveAppRequest, node_agent_server::NodeAgent,
    };
    use tonic::Request;

    let a = start_node("A", allocate_port()).await;
    let b = start_node("B", allocate_port()).await;
    wire_peers(&[&a, &b]).await;
    let mut s = a.state.write().await;
    for id in ["a", "b"] {
        let app = App {
            id: id.to_string(),
            node_id: id.to_uppercase(),
            ..Default::default()
        };
        s.orchestrator.apps.insert(app.id.clone(), app);
    }
    let error = ("other".to_string(), "error".to_string());
    s.copy_errors.extend([error]);
    drop(s);
    let service = NodeAgentService::new(a.state.clone(), ClientPool::new(test_token()));
    let online = async || {
        let known = service.get_apps(Request::new(GetAppsRequest {})).await;
        let apps = known.unwrap().into_inner().apps;
        let online = apps.into_iter().filter(|s| s.online);
        let mut ids: Vec<_> = online.map(|s| s.app.unwrap().id).collect();
        ids.sort();
        ids
    };
    assert_eq!(online().await, ["a", "b"]);
    shutdown_node(b);
    sleep(Duration::from_millis(200)).await;
    assert_eq!(online().await, ["a"]);

    let known = service.get_apps(Request::new(GetAppsRequest {})).await;
    assert_eq!(known.unwrap().into_inner().copy_errors["other"], "error");

    // Copies need the leader
    let mut attempts = Default::default();
    service.copy_own_apps(&mut attempts, Duration::ZERO).await;
    assert_eq!(a.state.read().await.copy_errors.len(), 1);

    // The app would be stopped for nothing
    let request = RemoveAppRequest {
        app_id: "a".to_string(),
        keep_volumes: false,
    };
    let removed = service.remove_app(Request::new(request)).await;
    assert_eq!(removed.unwrap_err().code(), tonic::Code::Unavailable);
    let request = MoveAppRequest {
        app_id: "a".to_string(),
        hostname: "B".to_string(),
    };
    let moved = service.move_app(Request::new(request)).await;
    assert_eq!(moved.unwrap_err().code(), tonic::Code::Unavailable);
    shutdown_node(a);
}

#[tokio::test]
async fn apps_of_lost_nodes_start_elsewhere() {
    use mesh::undergrid::{App, AppReport, CopyInfo, NodeCopies, Restore};
    use std::{collections::HashMap, time::SystemTime};

    let a = start_node("A", allocate_port()).await;
    let b = start_node("B", allocate_port()).await;
    wire_peers(&[&a, &b]).await;
    let pool = ClientPool::new(test_token());
    let states = [&a.state, &b.state];
    run_raft_ticks(&states, &pool, Duration::from_millis(3000)).await;
    let is_a = matches!(a.state.read().await.raft.role, raft::Role::Leader);
    let (leader, other) = if is_a { (&a, &b) } else { (&b, &a) };
    set_fake_resources(&leader.state).await;
    let app = |id: &str, minutes| App {
        id: id.to_string(),
        node_id: "gone".to_string(),
        running: id != "stopped",
        auto_recover_minutes: minutes,
        created_ms: 1,
        cpu_cores: 0.1,
        memory_bytes: 1000,
        ..Default::default()
    };
    let copy = |id: &str| CopyInfo {
        app_id: id.to_string(),
        created_ms: 1,
        taken_ms: 5,
        bytes: 1,
    };
    {
        let mut s = leader.state.write().await;
        for app in [
            app("auto", Some(10)),
            app("slow", Some(20)),
            app("empty", Some(10)),
            app("stopped", Some(10)),
            app("manual", None),
        ] {
            s.orchestrator.apps.insert(app.id.clone(), app);
        }
        let copies = NodeCopies {
            copies: ["auto", "slow", "stopped", "manual"].map(copy).to_vec(),
            ..Default::default()
        };
        s.copies.term = s.raft.term;
        s.copies.nodes.insert(other.node_id.clone(), copies);
    }
    let service = NodeAgentService::new(leader.state.clone(), pool.clone());
    let mut gone = HashMap::new();
    service.recover_lost_apps(&mut gone).await;
    let text = leader.state.read().await.recoveries["auto"].clone();
    assert_eq!(text, "starts on another node in 10 min");

    let long_ago = Instant::now() - Duration::from_secs(601);
    gone.insert("gone".to_string(), long_ago);
    let ticks = run_raft_ticks(&states, &pool, Duration::from_millis(2000));
    tokio::join!(service.recover_lost_apps(&mut gone), ticks);
    {
        let s = leader.state.read().await;
        assert_eq!(s.orchestrator.apps["auto"].node_id, other.node_id);
        assert!(s.orchestrator.apps["auto"].restore.is_some());
        for id in ["slow", "empty", "stopped", "manual"] {
            assert_eq!(s.orchestrator.apps[id].node_id, "gone", "{}", id);
        }
        let mut waiting: Vec<_> = s.recoveries.keys().collect();
        waiting.sort();
        assert_eq!(waiting, ["empty", "slow"]);
        assert!(s.recoveries["empty"].contains("has a copy"));
    }

    // The only node with a copy still has old volumes
    {
        let mut s = leader.state.write().await;
        let blocked = app("blocked", Some(10));
        s.orchestrator.apps.insert(blocked.id.clone(), blocked);
        let node = s.copies.nodes.get_mut(&other.node_id).unwrap();
        node.copies.push(copy("blocked"));
        node.older_data.push("blocked".to_string());
    }
    let ticks = run_raft_ticks(&states, &pool, Duration::from_millis(2000));
    tokio::join!(service.recover_lost_apps(&mut gone), ticks);
    {
        let s = leader.state.read().await;
        assert_ne!(s.orchestrator.apps["blocked"].node_id, other.node_id);
    }

    // A failing app from a copy only moves to a node that reported no old volumes of it
    {
        let mut s = leader.state.write().await;
        let failing = App {
            node_id: leader.node_id.clone(),
            restore: Some(Restore { id: 1, taken_ms: 5 }),
            ..app("failing", None)
        };
        let report = AppReport {
            app_id: failing.id.clone(),
            node_id: failing.node_id.clone(),
            failing: true,
            ..Default::default()
        };
        s.app_reports.insert(failing.id.clone(), report);
        s.orchestrator.apps.insert(failing.id.clone(), failing);
    }
    let with_old_data = NodeCopies {
        older_data: vec!["failing".to_string()],
        ..Default::default()
    };
    for (report, moves) in [
        (None, false),
        (Some(with_old_data), false),
        (Some(NodeCopies::default()), true),
    ] {
        let mut s = leader.state.write().await;
        s.copies.term = s.raft.term;
        s.copies.nodes.remove(&other.node_id);
        if let Some(report) = report {
            s.copies.nodes.insert(other.node_id.clone(), report);
        }
        drop(s);
        agent::node::runner::handle_orchestrator_tick(&leader.state, &pool).await;
        let s = leader.state.read().await;
        assert_eq!(s.moving_apps.contains_key("failing"), moves);
    }

    // Its report is about the version before
    {
        let mut s = leader.state.write().await;
        assert!(s.is_failing("failing", &leader.node_id));
        let app = s.orchestrator.apps.get_mut("failing").unwrap();
        app.bundle = vec![1; 24];
        assert!(!s.is_failing("failing", &leader.node_id));
    }

    for minutes in [0, 2, 3] {
        let app = app("minimum", Some(minutes));
        let mut o = Orchestrator::new(DrfScheduler);
        assert_eq!(o.deploy_app(app.clone()).is_ok(), minutes == 3);
        let result = o.bring_back(app, Some("gone".to_string()), [&[], &[]]);
        let error = result.unwrap_err().to_string();
        assert_eq!(error.contains("at least 3"), minutes != 3, "{}", error);
    }

    // The old node would not know a new setting
    {
        let s = leader.state.read().await;
        assert!(!s.can_set_recovery(&app("slow", Some(5))));
        assert!(s.can_set_recovery(&app("slow", Some(1000))));
        assert!(s.can_set_recovery(&app("slow", None)));
        assert!(s.can_set_recovery(&app("new", Some(5))));
    }

    // A node stops these apps before the others start them
    let mut s = other.state.write().await;
    let auto = app("auto", Some(3));
    assert!(!s.is_cut_off(&auto));
    let secs = Duration::from_secs;
    let (clock, now) = (SystemTime::now(), tokio::time::Instant::now());
    s.last_synced = Some((clock - secs(130), now - secs(130)));
    assert!(!s.is_cut_off(&auto), "Only two nodes");
    s.raft.last_day_of_three = agent::orchestrator::now_ms() / 86_400_000;
    assert!(s.is_cut_off(&auto), "The third node is asleep");
    s.raft.last_day_of_three = 0;
    s.raft.add_peer(make_peer("C", 1));
    assert!(s.is_cut_off(&auto));
    assert!(!s.is_cut_off(&app("auto", Some(4))));
    assert!(!s.is_cut_off(&app("auto", None)));
    // A healthy node that waits for a big update stays in contact
    let newer = raft::DataVersion {
        term: 1000,
        index: 1,
    };
    assert!(!s.is_up_to_date(newer));
    s.last_synced = Some((clock - secs(50), now - secs(50)));
    assert!(s.is_up_to_date(newer));
    // The clock was set back
    s.last_synced = Some((clock + secs(1000), now - secs(130)));
    assert!(s.is_cut_off(&auto));
    // The first message after sleep could be from before
    s.last_synced = Some((clock - secs(130), now));
    s.record_contact();
    assert!(s.is_cut_off(&auto));
    sleep(Duration::from_millis(4100)).await;
    s.record_contact();
    assert!(!s.is_cut_off(&auto));
    // After a restart
    s.last_synced = None;
    assert!(!s.is_cut_off(&auto));
    s.started_at = now - secs(61);
    assert!(s.is_cut_off(&auto));
    drop(s);

    // Only contact with the majority counts
    leader.state.write().await.last_synced = None;
    backdate_peer_last_seen(&leader.state, &other.node_id, Duration::ZERO).await;
    agent::node::runner::handle_raft_tick(&leader.state, &pool).await;
    assert!(leader.state.read().await.last_synced.is_some());
    {
        let mut s = leader.state.write().await;
        s.raft.add_peer(make_peer("C", 1));
        s.raft.add_peer(make_peer("D", 1));
        s.last_synced = None;
    }
    for id in ["C", "D"] {
        backdate_peer_last_seen(&leader.state, id, Duration::from_secs(5)).await;
    }
    agent::node::runner::handle_raft_tick(&leader.state, &pool).await;
    assert!(leader.state.read().await.last_synced.is_none());

    let dir = temp_dir();
    let port = other.port;
    let mut s = other.state.write().await;
    s.load(&dir).unwrap();
    s.raft.add_peer(make_peer("C", 1));
    s.record_contact();
    drop(s);
    agent::node::state::save(&other.state).await.unwrap();
    let restarted = start_node("B", allocate_port()).await;
    let mut s = restarted.state.write().await;
    s.port = port;
    s.load(&dir).unwrap();
    assert!(s.raft.last_day_of_three > 0);
    drop(s);
    shutdown_node(restarted);
    std::fs::remove_dir_all(dir).unwrap();

    shutdown_node(a);
    shutdown_node(b);
}

#[tokio::test]
async fn reports_of_moved_apps_are_forgotten() {
    let node = start_node("A", allocate_port()).await;
    let dir = temp_dir();
    node.state.write().await.load(&dir).unwrap();
    {
        let mut s = node.state.write().await;
        s.record_contact();
        for (id, node_id) in [("moved", "A"), ("other", "B")] {
            let report = mesh::undergrid::AppReport {
                app_id: id.to_string(),
                node_id: node_id.to_string(),
                failing: true,
                ..Default::default()
            };
            s.app_reports.insert(id.to_string(), report);
        }
    }
    let apps = tokio::spawn(agent::apps::run_apps(node.state.clone(), test_token()));
    sleep(Duration::from_millis(1500)).await;
    let s = node.state.read().await;
    assert!(s.app_reports.keys().eq(["other"]));
    drop(s);
    apps.abort();
    shutdown_node(node);
    std::fs::remove_dir_all(dir).unwrap();
}

// Needs Docker, which would block the heartbeats on a single thread
#[tokio::test(flavor = "multi_thread")]
async fn last_node_of_two_takes_over_the_apps() {
    use mesh::undergrid::{App, CopyInfo};
    use std::collections::HashMap;

    let a = start_node("A", allocate_port()).await;
    let b = start_node("B", allocate_port()).await;
    wire_peers(&[&a, &b]).await;
    let dir = temp_dir();
    a.state.write().await.load(&dir).unwrap();
    set_fake_resources(&a.state).await;
    let pool = ClientPool::new(test_token());
    let service = NodeAgentService::new(a.state.clone(), pool.clone());
    let app = |id: &str| App {
        id: id.to_string(),
        node_id: "B".to_string(),
        running: true,
        auto_recover_minutes: Some(10),
        created_ms: 1,
        cpu_cores: 0.1,
        memory_bytes: 1000,
        ..Default::default()
    };
    let add = async |id: &str| {
        let mut s = a.state.write().await;
        s.orchestrator.apps.insert(id.to_string(), app(id));
    };
    let long_ago = Instant::now() - Duration::from_secs(601);
    let mut gone = HashMap::from([("B".to_string(), long_ago)]);
    let problem = async |id: &str| a.state.read().await.recoveries[id].clone();

    // A third node that is asleep could come back and elect a leader with the other one
    add("empty").await;
    let today = agent::orchestrator::now_ms() / 86_400_000;
    a.state.write().await.raft.last_day_of_three = today - 1;
    service.recover_lost_apps(&mut gone).await;
    assert!(a.state.read().await.recoveries.is_empty());
    a.state.write().await.raft.last_day_of_three = today - 2;
    gone.insert("B".to_string(), long_ago);

    // After a restart this node may not know the newest apps
    service.recover_lost_apps(&mut gone).await;
    assert!(problem("empty").await.contains("off or asleep"));
    let clock = std::time::SystemTime::now() - Duration::from_secs(600);
    a.state.write().await.last_synced = Some((clock, tokio::time::Instant::now()));
    service.recover_lost_apps(&mut gone).await;
    assert!(problem("empty").await.contains("off or asleep"));
    a.state.write().await.last_synced = None;
    a.state.write().await.record_contact();

    // The other node stays if nothing can be recovered
    service.recover_lost_apps(&mut gone).await;
    assert!(problem("empty").await.contains("has a copy"));
    let copies = a.state.read().await.copies_dir();
    std::fs::create_dir_all(&copies).unwrap();
    for id in ["web", "with-old-data"] {
        let copy = CopyInfo {
            app_id: id.to_string(),
            created_ms: 1,
            taken_ms: 5,
            bytes: 1,
        };
        std::fs::write(agent::apps::copies::path(&copies, &copy), "x").unwrap();
        add(id).await;
    }
    let volumes = ["with-old-data", "removed"].map(|id| create_volume(a.port, id));
    service.recover_lost_apps(&mut gone).await;
    assert!(problem("web").await.contains("still running"));
    assert!(problem("with-old-data").await.contains("older data"));
    assert_eq!(a.state.read().await.raft.peers.len(), 1);

    let port = b.port;
    shutdown_node(b);
    sleep(Duration::from_millis(200)).await;
    let states = [&a.state];
    let ticks = run_raft_ticks(&states, &pool, Duration::from_millis(4000));
    tokio::join!(service.recover_lost_apps(&mut gone), ticks);
    {
        let s = a.state.read().await;
        assert!(s.raft.peers.is_empty(), "{:?}", s.recoveries);
        assert_eq!(s.orchestrator.apps["web"].node_id, "A");
        for id in ["empty", "with-old-data"] {
            assert_eq!(s.orchestrator.apps[id].node_id, "B");
        }
        assert!(!s.recoveries.contains_key("web"));
    }

    service.share_copies().await;
    let mut reported = a.state.read().await.copies.nodes["A"].older_data.clone();
    reported.sort();
    assert_eq!(reported, ["removed", "with-old-data"]);

    let mut docker = std::process::Command::new("docker");
    docker.args(["volume", "rm"]).args(&volumes);
    docker.output().unwrap();

    // Without mDNS and Tailscale
    let b = start_node("B", port).await;
    sleep(Duration::from_secs(11)).await;
    assert!(a.state.read().await.raft.is_peer_by_node_id("B"));
    assert!(b.state.read().await.raft.is_peer_by_node_id("A"));
    shutdown_node(b);
    shutdown_node(a);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn app_that_waits_for_its_copy_can_be_moved() {
    use mesh::undergrid::{App, MoveAppRequest, Restore, node_agent_server::NodeAgent};
    use tonic::Request;

    let mut a = start_node("A", allocate_port()).await;
    let mut b = start_node("B", allocate_port()).await;
    let dirs = [temp_dir(), temp_dir()];
    for (node, dir) in [&a, &b].into_iter().zip(&dirs) {
        node.state.write().await.load(dir).unwrap();
    }
    wire_peers(&[&a, &b]).await;
    let pool = ClientPool::new(test_token());
    run_raft_ticks(&[&a.state, &b.state], &pool, Duration::from_millis(3000)).await;
    if !matches!(a.state.read().await.raft.role, raft::Role::Leader) {
        std::mem::swap(&mut a, &mut b);
    }
    set_fake_resources(&a.state).await;
    let restore = Some(Restore { id: 1, taken_ms: 5 });
    let app = |id: &str, cpu_cores| App {
        id: id.to_string(),
        node_id: a.node_id.clone(),
        created_ms: 1,
        cpu_cores,
        restore,
        ..Default::default()
    };
    let mut s = a.state.write().await;
    for app in [app("small", 1.0), app("large", 100.0)] {
        s.orchestrator.apps.insert(app.id.clone(), app);
    }
    drop(s);

    let service = NodeAgentService::new(a.state.clone(), pool.clone());
    let move_app = async |id: &str| {
        let request = MoveAppRequest {
            app_id: id.to_string(),
            hostname: b.node_id.clone(),
        };
        service.move_app(Request::new(request)).await
    };
    let states = [&a.state, &b.state];
    let ticks = run_raft_ticks(&states, &pool, Duration::from_millis(1500));
    let moves = async { (move_app("small").await, move_app("large").await) };
    let moves = tokio::time::timeout(Duration::from_secs(5), moves);
    let (_, moved) = tokio::join!(ticks, moves);
    let (small, large) = moved.unwrap();
    small.unwrap();
    assert!(large.unwrap_err().message().contains("enough free"));
    let s = a.state.read().await;
    assert_eq!(s.orchestrator.apps["small"].node_id, b.node_id);
    assert_eq!(s.orchestrator.apps["small"].restore, restore);
    assert_eq!(s.orchestrator.apps["large"].node_id, a.node_id);
    drop(s);
    shutdown_node(a);
    shutdown_node(b);
    for dir in dirs {
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn copies_are_shared_while_the_state_changes() {
    let state = start_node("node", allocate_port()).await;
    let service = NodeAgentService::new(Arc::clone(&state.state), ClientPool::new(test_token()));
    let writer = {
        let state = Arc::clone(&state.state);
        tokio::spawn(async move {
            loop {
                state.write().await.raft.last_heartbeat = Instant::now();
                tokio::task::yield_now().await;
            }
        })
    };
    let share = async {
        for _ in 0..200 {
            service.share_copies().await;
        }
    };
    let shared = tokio::time::timeout(Duration::from_secs(30), share).await;
    writer.abort();
    assert!(shared.is_ok(), "the state is locked forever");
}

#[tokio::test]
async fn nodes_without_a_reachable_address_do_not_join() {
    let a = start_node("A", allocate_port()).await;
    let b = start_node("B", allocate_port()).await;
    let pool = ClientPool::new(test_token());
    let addr = format!("http://127.0.0.1:{}", a.port);

    // Only the address that A knows about itself matters here
    a.state.write().await.bind_address = "100.64.0.1".to_string();
    let refused = agent::client::register_with_leader(&pool, &addr, &b.state).await;
    assert!(refused.is_err());
    assert!(get_peers(&a.state).await.is_empty());

    a.state.write().await.bind_address = "127.0.0.1".to_string();
    let joined = agent::client::register_with_leader(&pool, &addr, &b.state).await;
    assert!(joined.unwrap().accepted);
    assert_eq!(get_peers(&a.state).await.len(), 1);

    // A node that lost its address does not start alone with the jobs of its cluster
    let dir = temp_dir();
    let start = |ip: &str| {
        let orchestrator = Orchestrator::new(DrfScheduler);
        let mut state = NodeState::new("C".into(), "c".into(), ip.into(), 1, orchestrator);
        state.load(&dir).map(|()| state)
    };
    let mut c = start("100.64.0.3").unwrap();
    let mut peer = make_peer("A", a.port);
    peer.ip_address = "100.64.0.1".to_string();
    c.raft.add_peer(peer);
    save(&RwLock::new(c)).await.unwrap();
    let refused = start("127.0.0.1").err().unwrap().to_string();
    assert!(start("100.64.0.3").is_ok());

    // The error names the file to delete if the others are gone for good
    let file = dir.join("raft-1.json");
    assert!(refused.contains(&file.display().to_string()), "{}", refused);
    std::fs::remove_file(file).unwrap();
    assert!(start("127.0.0.1").is_ok());

    std::fs::remove_dir_all(dir).unwrap();
    shutdown_node(a);
    shutdown_node(b);
}
