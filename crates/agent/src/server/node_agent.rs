use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::{Duration, Instant},
};

use mesh::undergrid::{
    AddPeerRequest, AddPeerResponse, App, AppAction, AppStatus, AppendEntriesRequest,
    AppendEntriesResponse, AssignAppRequest, AssignAppResponse, ChangeAppRequest,
    ChangeAppResponse, CopyInfo, DeleteCopyResponse, DeployAppRequest, DispatchTaskRequest,
    DispatchTaskResponse, ForgetAppRequest, ForgetNodeRequest, ForgetNodeResponse,
    GetAppFilesRequest, GetAppFilesResponse, GetAppLogsRequest, GetAppLogsResponse,
    GetAppVolumesRequest, GetAppVolumesResponse, GetAppsRequest, GetAppsResponse,
    GetJobStatusRequest, GetJobStatusResponse, GetJobsRequest, GetJobsResponse, GetNodesRequest,
    GetNodesResponse, HeartbeatRequest, HeartbeatResponse, JobSnapshot, MoveAppRequest,
    MoveAppResponse, NextCopyRequest, NextCopyResponse, PingRequest, PingResponse,
    PullVolumeRequest, PushVolumeResponse, ReceiveAppResponse, RegisterRequest, RegisterResponse,
    RemoveAppRequest, RemoveAppResponse, RemovePeerRequest, RemovePeerResponse,
    ReplicateJobsRequest, ReplicateJobsResponse, ReportTaskResultRequest, ReportTaskResultResponse,
    ResourceSnapshot, RestoreAppRequest, RunInAppRequest, RunInAppResponse, SubmitJobRequest,
    SubmitJobResponse, UpdateNodeRequest, UpdateNodeResponse, VolumeData, VoteRequest,
    VoteResponse, node_agent_server::NodeAgent,
};
use raft::{DataVersion, RaftMessage, Role};
use runtime::{
    executor::Executor,
    job::{Job, JobSpec},
    task::{Task, TaskId, TaskOutput, TaskSpec},
};
use tokio::sync::{Mutex, RwLock, mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Code, Request, Response, Status, Streaming};

use crate::{
    apps,
    client::{
        add_peer,
        client_pool::{Client, ClientPool},
        get_job_status, ping, remove_peer, report_task_result, submit_job,
    },
    node::state::{NodeState, save},
    orchestrator::{
        Orchestrator, is_valid_app_id, orchestrator_error::OrchestratorError, task_key,
    },
    server::{app_copies::COPIES_UNKNOWN, app_data::no_room},
    system::SystemSnapshot,
    update,
};

const COMMIT_TIMEOUT: Duration = Duration::from_secs(5);
const REPORT_ATTEMPTS: u32 = 30;
const REPORT_RETRY_DELAY: Duration = Duration::from_secs(1);
const LEADER_TIMEOUT: Duration = Duration::from_secs(2);
const BUSY_TIMEOUT: Duration = Duration::from_secs(60);

static UPDATING: Mutex<()> = Mutex::const_new(());

#[derive(Clone)]
pub struct NodeAgentService {
    pub(super) state: Arc<RwLock<NodeState>>,
    pub(super) client_pool: ClientPool,
}

impl NodeAgentService {
    pub fn new(state: Arc<RwLock<NodeState>>, client_pool: ClientPool) -> Self {
        Self { state, client_pool }
    }

    /// Wait until a majority has this version
    async fn wait_until_committed(&self, version: DataVersion) -> bool {
        let deadline = Instant::now() + COMMIT_TIMEOUT;
        loop {
            {
                let s = self.state.read().await;
                if !matches!(s.raft.role, Role::Leader) || Instant::now() > deadline {
                    return false;
                }
                if s.is_committed(version) {
                    return true;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Client for the leader, or None if this node leads
    pub(super) async fn leader(&self) -> Result<Option<Client>, Status> {
        let addr = {
            let s = self.state.read().await;
            if matches!(s.raft.role, Role::Leader) {
                return Ok(None);
            }
            s.raft
                .leader_id
                .as_ref()
                .and_then(|id| s.raft.get_peer_addr(id))
                .ok_or_else(|| Status::unavailable("No leader available"))?
        };
        self.client_pool
            .get(&addr)
            .await
            .map(Some)
            .map_err(|e| Status::internal(e.to_string()))
    }

    /// The apps as the leader knows them
    pub(super) async fn leader_apps(&self) -> Result<GetAppsResponse, Status> {
        match self.leader().await? {
            Some(mut leader) => Ok(leader.get_apps(GetAppsRequest {}).await?.into_inner()),
            None => Ok(self.list_apps(&HashSet::new()).await),
        }
    }

    async fn list_apps(&self, offline: &HashSet<String>) -> GetAppsResponse {
        let own_copies = self.list_own_copies().await;
        let s = self.state.read().await;
        let apps = s
            .orchestrator
            .apps
            .values()
            .map(|app| {
                let (hostname, address) = s.hostname_and_addr(&app.node_id).unzip();
                let recovery = if app.running && app.node_id == s.raft.node_id && s.is_cut_off(app)
                {
                    "stopped until this node reaches the others, or it could run twice".to_string()
                } else if app.needs_move && s.moving_apps.contains(&app.id) {
                    "moving to a node with enough room".to_string()
                } else if app.needs_move {
                    "its node does not have enough room, moves once another one can take it"
                        .to_string()
                } else {
                    s.recoveries.get(&app.id).cloned().unwrap_or_default()
                };
                let online = hostname.is_some() && !offline.contains(&app.node_id);
                AppStatus {
                    app: Some(App {
                        bundle: vec![],
                        ..app.clone()
                    }),
                    online,
                    hostname: hostname
                        .or_else(|| Some(app.hostname.clone()).filter(|h| !h.is_empty()))
                        .unwrap_or_else(|| app.node_id.clone()),
                    report: s
                        .app_reports
                        .get(&app.id)
                        .filter(|r| r.node_id == app.node_id)
                        .cloned(),
                    address: address.filter(|_| online).unwrap_or_default(),
                    recovery,
                }
            })
            .collect();
        let is_current = s.copies.term == s.raft.term;
        let nodes = s.copies.nodes.values().filter(|_| is_current);
        let errors = nodes.flat_map(|n| n.errors.clone());
        GetAppsResponse {
            apps,
            copies: s.copy_sources(own_copies),
            copy_errors: errors.chain(s.copy_errors.clone()).collect(),
        }
    }

    async fn offline_peers(&self) -> HashSet<String> {
        let peers = self.state.read().await.raft.peers.clone();
        let pings: Vec<_> = peers
            .into_iter()
            .map(|peer| {
                let pool = self.client_pool.clone();
                tokio::spawn(async move {
                    let addr = peer.addr();
                    let ping = tokio::time::timeout(LEADER_TIMEOUT, ping(&pool, &addr));
                    (!matches!(ping.await, Ok(Ok(_)))).then_some(peer.node_id)
                })
            })
            .collect();
        let mut offline = HashSet::new();
        for ping in pings {
            offline.extend(ping.await.ok().flatten());
        }
        offline
    }

    /// Change the apps as the leader and wait until a majority knows
    pub(super) async fn change_apps(
        &self,
        change: impl FnOnce(&mut Orchestrator) -> Result<(), OrchestratorError>,
    ) -> Result<Response<ChangeAppResponse>, Status> {
        let error = match self.commit_apps(change).await? {
            Err(e) => e.to_string(),
            Ok(true) => String::new(),
            Ok(false) => {
                "A majority of nodes did not confirm this, check the status of the app".to_string()
            }
        };
        Ok(Response::new(ChangeAppResponse {
            accepted: error.is_empty(),
            error,
        }))
    }

    /// Returns whether a majority confirmed the change
    async fn commit_apps(
        &self,
        change: impl FnOnce(&mut Orchestrator) -> Result<(), OrchestratorError>,
    ) -> Result<Result<bool, OrchestratorError>, Status> {
        let changed = {
            let mut s = self.state.write().await;
            if !matches!(s.raft.role, Role::Leader) {
                return Err(Status::unavailable("Leader changed, try again"));
            }
            change(&mut s.orchestrator).map(|()| s.jobs_changed())
        };
        Ok(match changed {
            Ok(version) => {
                save(&self.state).await.map_err(save_failed)?;
                Ok(self.wait_until_committed(version).await)
            }
            Err(e) => Err(e),
        })
    }
}

/// The ID is used in a path
fn checked_copy(request: Request<CopyInfo>) -> Result<CopyInfo, Status> {
    Some(request.into_inner())
        .filter(|copy| is_valid_app_id(&copy.app_id))
        .ok_or_else(|| Status::invalid_argument("Invalid app ID"))
}

pub(super) fn save_failed(e: std::io::Error) -> Status {
    tracing::error!("Could not save state: {}", e);
    Status::internal(format!("Could not save state: {}", e))
}

async fn forget_task(state: &RwLock<NodeState>, key: &str) {
    let mut s = state.write().await;
    if let Some(i) = s.running_tasks.iter().position(|k| k == key) {
        s.running_tasks.swap_remove(i);
    }
}

#[tonic::async_trait]
impl NodeAgent for NodeAgentService {
    async fn ping(&self, request: Request<PingRequest>) -> Result<Response<PingResponse>, Status> {
        let req = request.into_inner();
        let state = self.state.read().await;

        tracing::info!(from = %req.from_node_id, "Received ping");

        Ok(Response::new(PingResponse {
            node_id: state.raft.node_id.clone(),
            uptime_secs: state.uptime_secs(),
            version: update::VERSION.to_string(),
        }))
    }

    async fn register(
        &self,
        request: Request<RegisterRequest>,
    ) -> Result<Response<RegisterResponse>, Status> {
        let req = request.into_inner();
        let node_info = req
            .node_info
            .ok_or_else(|| Status::invalid_argument("Missing node_info"))?;

        tracing::info!(
            peer_node_id = %node_info.node_id,
            hostname = %node_info.hostname,
            "Registering node"
        );

        let (existing_peers, peer_list) = {
            let mut state = self.state.write().await;
            if !state.can_reach(&node_info.ip_address) {
                tracing::warn!(
                    hostname = %node_info.hostname,
                    "Refused a node that is only reachable at {}, is Tailscale running there?",
                    node_info.ip_address
                );
                return Err(Status::failed_precondition(format!(
                    "{} cannot be reached from {}",
                    node_info.ip_address, state.bind_address
                )));
            }
            if !state.enter_cluster(&req.cluster_id) {
                return Ok(Response::new(RegisterResponse {
                    accepted: false,
                    cluster_id: state.cluster_id().cloned().unwrap_or_default(),
                    ..Default::default()
                }));
            }
            let existing_peers = state.raft.peers.clone();
            let peer_list = state.members();
            state.raft.add_peer(node_info.clone().into());
            (existing_peers, peer_list)
        };

        let pool_clone = self.client_pool.clone();
        tokio::spawn(async move {
            for peer in existing_peers {
                let _ = add_peer(&pool_clone, &peer.addr(), node_info.clone()).await;
            }
        });

        // TODO: This accepts everyone for now. Change to only the leader later
        let state = self.state.read().await;

        Ok(Response::new(RegisterResponse {
            accepted: true,
            cluster_id: state.cluster_id().cloned().unwrap_or_default(),
            leader_id: state.raft.node_id.clone(),
            peers: peer_list,
        }))
    }

    async fn heartbeat(
        &self,
        request: Request<HeartbeatRequest>,
    ) -> Result<Response<HeartbeatResponse>, Status> {
        let req = request.into_inner();

        tracing::debug!(
            from = %req.node_id,
            tasks = req.running_tasks.len(),
            "Received heartbeat"
        );

        let mut s = self.state.write().await;
        if matches!(s.raft.role, Role::Leader)
            && s.orchestrator
                .requeue_missing_tasks(&req.node_id, &req.running_tasks)
        {
            s.jobs_changed();
        }
        for report in req.apps {
            s.app_reports.insert(report.app_id.clone(), report);
        }
        if let Some(resources) = req.resources {
            s.peer_resources
                .insert(req.node_id.clone(), SystemSnapshot::from(resources));
            s.raft.handle_heartbeat_response(req.node_id);
        }

        drop(s);

        Ok(Response::new(HeartbeatResponse { acknowledged: true }))
    }

    async fn vote(&self, request: Request<VoteRequest>) -> Result<Response<VoteResponse>, Status> {
        let req = request.into_inner();

        tracing::debug!(
            from = %req.candidate_id.clone(),
            term = req.term,
            "Received request to vote"
        );

        let resp: RaftMessage = self.state.write().await.raft.handle_vote_request(
            req.candidate_id,
            req.term,
            req.data_version.map(Into::into).unwrap_or_default(),
        );
        save(&self.state).await.map_err(save_failed)?;

        match resp {
            RaftMessage::VoteResponse { term, granted, .. } => {
                Ok(Response::new(VoteResponse { term, granted }))
            }
            _ => Err(Status::internal("Unexpected raft message type")),
        }
    }

    async fn append_entries(
        &self,
        request: Request<AppendEntriesRequest>,
    ) -> Result<Response<AppendEntriesResponse>, Status> {
        let req = request.into_inner();

        tracing::debug!(
            from = %req.leader_id.clone(),
            term = req.term,
            "Received request to append entries from leader"
        );

        let mut state = self.state.write().await;
        let resp: RaftMessage = state
            .raft
            .handle_append_entries_request(req.leader_id, req.term);
        let data_version = state.saved_version();
        if matches!(
            resp,
            RaftMessage::AppendEntriesResponse { success: true, .. }
        ) {
            if req
                .data_version
                .is_some_and(|v| state.is_up_to_date(v.into()))
            {
                state.record_contact();
            }
            if !req.members.is_empty() {
                state
                    .raft
                    .set_members(req.members.into_iter().map(Into::into).collect());
            }
        }
        let is_term_saved = state.is_term_saved();
        drop(state);
        // The rest is saved by the orchestrator tick, a slow disk must not look like a dead node
        if !is_term_saved {
            save(&self.state).await.map_err(save_failed)?;
        }

        match resp {
            RaftMessage::AppendEntriesResponse {
                term,
                success,
                from,
                ..
            } => Ok(Response::new(AppendEntriesResponse {
                node_id: from,
                term,
                success,
                data_version: Some(data_version.into()),
            })),
            _ => Err(Status::internal("Unexpected raft message type")),
        }
    }

    async fn replicate_jobs(
        &self,
        request: Request<ReplicateJobsRequest>,
    ) -> Result<Response<ReplicateJobsResponse>, Status> {
        let req = request.into_inner();
        let version = req.data_version.map(Into::into).unwrap_or_default();
        let jobs = req
            .jobs
            .into_iter()
            .map(Job::try_from)
            .collect::<Result<Vec<_>, _>>()
            .map_err(Status::invalid_argument)?;
        let apps = req.apps;

        let mut state = self.state.write().await;
        if !state.enter_cluster(&req.cluster_id) {
            return Err(Status::failed_precondition("Belongs to another cluster"));
        }
        let from_leader = matches!(
            state
                .raft
                .handle_append_entries_request(req.leader_id, req.term),
            RaftMessage::AppendEntriesResponse { success: true, .. }
        );
        // Ignore older updates
        if from_leader && version > state.raft.data_version {
            state.orchestrator.restore(jobs, apps);
            state.raft.data_version = version;
        }
        if from_leader && state.raft.data_version >= version {
            state.record_contact();
        }
        drop(state);
        save(&self.state).await.map_err(save_failed)?;

        let state = self.state.read().await;
        Ok(Response::new(ReplicateJobsResponse {
            term: state.raft.term,
            data_version: Some(state.saved_version().into()),
        }))
    }

    async fn add_peer(
        &self,
        request: Request<AddPeerRequest>,
    ) -> Result<Response<AddPeerResponse>, Status> {
        let req = request.into_inner();

        let mut state = self.state.write().await;
        let peer_info = req
            .peer_node_info
            .ok_or_else(|| Status::invalid_argument("Missing peer_node_info"))?;

        let node_id = peer_info.node_id.clone();
        let resp = state.raft.handle_add_peer_request(peer_info.into());

        drop(state);

        tracing::info!(node_id, "Received request to add peer node");

        match resp {
            RaftMessage::AddPeerResponse { success } => {
                Ok(Response::new(AddPeerResponse { success }))
            }
            _ => Err(Status::internal("Unexpected raft message type")),
        }
    }

    async fn remove_peer(
        &self,
        request: Request<RemovePeerRequest>,
    ) -> Result<Response<RemovePeerResponse>, Status> {
        let req = request.into_inner();

        let mut state = self.state.write().await;
        let peer_node_id = req.peer_node_id;

        let resp = state.raft.handle_remove_peer_request(peer_node_id.clone());

        drop(state);

        tracing::info!(
            node_id = peer_node_id,
            "Received request to remove peer node"
        );

        match resp {
            RaftMessage::RemovePeerResponse { success } => {
                Ok(Response::new(RemovePeerResponse { success }))
            }
            _ => Err(Status::internal("Unexpected raft message type")),
        }
    }

    async fn forget_node(
        &self,
        request: Request<ForgetNodeRequest>,
    ) -> Result<Response<ForgetNodeResponse>, Status> {
        let node = request.into_inner().node;
        let peers = self.state.read().await.raft.peers.clone();
        let mut matching = peers
            .iter()
            .filter(|p| p.node_id == node || p.hostname == node);
        let error = match (matching.next(), matching.next()) {
            (Some(_), Some(_)) => "Several nodes have this name, use the node ID".to_string(),
            (None, _) => format!(
                "Unknown node, the known nodes are: {}",
                peers
                    .iter()
                    .map(|p| format!("{} ({})", p.hostname, p.node_id))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            (Some(peer), None) if ping(&self.client_pool, &peer.addr()).await.is_ok() => {
                "The node is still running, stop its agent first".to_string()
            }
            (Some(peer), None) => {
                let removed = peer.node_id.clone();
                self.state.write().await.raft.remove_peer(&removed);
                save(&self.state).await.map_err(save_failed)?;
                tracing::info!(node_id = %removed, "Node removed");
                // The other survivors count it as well
                for other in peers.iter().filter(|p| p.node_id != removed) {
                    if let Err(e) =
                        remove_peer(&self.client_pool, &other.addr(), removed.clone()).await
                    {
                        tracing::warn!(peer = %other.node_id, "RemovePeer failed: {}", e);
                    }
                }
                String::new()
            }
        };

        Ok(Response::new(ForgetNodeResponse {
            success: error.is_empty(),
            error,
        }))
    }

    async fn get_nodes(
        &self,
        _request: Request<GetNodesRequest>,
    ) -> Result<Response<GetNodesResponse>, Status> {
        // This node is the last one
        let (mut nodes, mut known, leader_id) = {
            let s = self.state.read().await;
            let is_leader = matches!(s.raft.role, Role::Leader);
            let own_id = is_leader.then(|| s.raft.node_id.clone());
            (
                s.members(),
                s.peer_resources
                    .iter()
                    .filter(|_| is_leader)
                    .map(|(id, r)| (id.clone(), ResourceSnapshot::from(r)))
                    .collect::<HashMap<_, _>>(),
                own_id.or(s.raft.leader_id.clone()),
            )
        };
        // Nodes send their resources only to the leader
        if let Ok(Some(mut leader)) = self.leader().await {
            let request = leader.get_nodes(GetNodesRequest {});
            if let Ok(Ok(response)) = tokio::time::timeout(LEADER_TIMEOUT, request).await {
                let nodes = response.into_inner().nodes.into_iter();
                known.extend(nodes.filter_map(|n| Some((n.node_id, n.resources?))));
            }
        }
        for node in &mut nodes {
            if node.resources.is_none() {
                node.resources = known.remove(&node.node_id);
            }
        }
        Ok(Response::new(GetNodesResponse { nodes, leader_id }))
    }

    async fn update_node(
        &self,
        request: Request<UpdateNodeRequest>,
    ) -> Result<Response<UpdateNodeResponse>, Status> {
        let bin = update::bin_dir().ok_or_else(|| {
            Status::failed_precondition("this node was not installed with install.sh")
        })?;
        let updating = UPDATING
            .try_lock()
            .map_err(|_| Status::unavailable("it is already updating"))?;
        let commit = request.into_inner().commit;
        let Some(version) = update::download(&bin, &update::releases(), commit.as_deref())
            .await
            .map_err(Status::internal)?
        else {
            return Ok(Response::new(UpdateNodeResponse { version: None }));
        };

        // A restart must not interrupt copying data
        let locks = self.state.read().await.all_app_locks();
        let count = locks.len();
        let wait = async {
            let mut held = Vec::new();
            for lock in locks {
                held.push(lock.lock_owned().await);
            }
            held
        };
        let held = tokio::time::timeout(BUSY_TIMEOUT, wait)
            .await
            .map_err(|_| Status::unavailable("the data of an app is being copied"))?;
        {
            let s = self.state.read().await;
            if s.all_app_locks().len() > count {
                return Err(Status::unavailable("it is receiving a new app"));
            }
            if !s.running_tasks.is_empty() {
                return Err(Status::unavailable("it is running a task"));
            }
        }
        update::install(&bin).await.map_err(Status::internal)?;

        tracing::info!(version, "Restarting with a new version");
        tokio::spawn(async move {
            let _held = (held, updating);
            // Lets the response go out, the service starts the agent again
            tokio::time::sleep(Duration::from_secs(1)).await;
            std::process::exit(0);
        });
        Ok(Response::new(UpdateNodeResponse {
            version: Some(version),
        }))
    }

    async fn dispatch_task(
        &self,
        request: Request<DispatchTaskRequest>,
    ) -> Result<Response<DispatchTaskResponse>, Status> {
        let req = request.into_inner();
        let mesh_task_spec = req
            .task_spec
            .ok_or_else(|| Status::invalid_argument("Missing task_spec"))?;
        let task_spec = TaskSpec::try_from(mesh_task_spec).map_err(Status::invalid_argument)?;
        let job_id = req.job_id.clone();

        let state = self.state.clone();

        let pool = self.client_pool.clone();

        let key = task_key(&job_id, &task_spec.id);
        state.write().await.running_tasks.push(key.clone());

        tokio::spawn(async move {
            let executor = Executor::new();
            let result = executor.execute(&task_spec).await;

            tracing::info!("Running task {}.", task_spec.id.clone());

            let (executed, error) = {
                match result.clone() {
                    Ok(_) => (true, String::new()),
                    Err(e) => (false, e.to_string()),
                }
            };

            let output = result.unwrap_or_default();
            // Leader may change between attempts
            for _ in 0..REPORT_ATTEMPTS {
                let (node_id, leader_addr) = {
                    let s = state.read().await;
                    let addr = if matches!(s.raft.role, Role::Leader) {
                        Some(format!("http://{}:{}", s.bind_address, s.port))
                    } else {
                        s.raft
                            .leader_id
                            .as_ref()
                            .and_then(|id| s.raft.get_peer_addr(id))
                    };
                    (s.raft.node_id.clone(), addr)
                };

                if let Some(addr) = leader_addr {
                    match report_task_result(
                        &pool,
                        &addr,
                        node_id,
                        job_id.clone(),
                        task_spec.id.clone(),
                        output.clone(),
                        executed,
                        error.clone(),
                    )
                    .await
                    {
                        Ok(_) => {
                            forget_task(&state, &key).await;
                            return;
                        }
                        Err(e) => tracing::warn!("Reporting task {} failed: {}", task_spec.id, e),
                    }
                }
                tokio::time::sleep(REPORT_RETRY_DELAY).await;
            }
            tracing::error!("Gave up reporting task {}", task_spec.id);
            forget_task(&state, &key).await;
        });

        Ok(Response::new(DispatchTaskResponse {
            accepted: true,
            error: String::new(),
        }))
    }

    async fn submit_job(
        &self,
        request: Request<SubmitJobRequest>,
    ) -> Result<Response<SubmitJobResponse>, Status> {
        let req = request.into_inner();

        let job_id = req.job_id;
        let mesh_task_specs = req.tasks;
        let task_specs: Vec<TaskSpec> = mesh_task_specs
            .into_iter()
            .map(TaskSpec::try_from)
            .collect::<Result<_, _>>()
            .map_err(Status::invalid_argument)?;

        {
            let s = self.state.read().await;

            if !matches!(s.raft.role, Role::Leader) {
                let leader_addr = s
                    .raft
                    .peers
                    .iter()
                    .find(|p| Some(&p.node_id) == s.raft.leader_id.as_ref())
                    .map(|p| format!("http://{}:{}", p.ip_address, p.port));
                drop(s);

                if let Some(addr) = leader_addr {
                    return match submit_job(&self.client_pool, &addr, job_id, task_specs).await {
                        Ok(resp) => Ok(Response::new(resp)),
                        Err(e) => Err(Status::internal(e.to_string())),
                    };
                } else {
                    return Ok(Response::new(SubmitJobResponse {
                        accepted: false,
                        error: "No leader found to submit job to.".to_string(),
                    }));
                }
            }
        }

        let tasks: HashMap<TaskId, Task> = task_specs
            .into_iter()
            .map(|spec| {
                let task = Task::new(spec);
                (task.spec.id.clone(), task)
            })
            .collect();
        let job_spec = JobSpec {
            id: job_id.clone(),
            tasks,
        };

        let submit_job_res = {
            let mut state = self.state.write().await;
            if !matches!(state.raft.role, Role::Leader) {
                return Ok(Response::new(SubmitJobResponse {
                    accepted: false,
                    error: "Leader changed, submit again.".to_string(),
                }));
            }
            state
                .orchestrator
                .submit_job(job_spec)
                .map(|()| state.jobs_changed())
        };

        let version = match submit_job_res {
            Ok(version) => version,
            Err(e) => {
                return Ok(Response::new(SubmitJobResponse {
                    accepted: false,
                    error: e.to_string(),
                }));
            }
        };

        save(&self.state).await.map_err(save_failed)?;
        if !self.wait_until_committed(version).await {
            return Ok(Response::new(SubmitJobResponse {
                accepted: false,
                error: "A majority of nodes did not confirm the job. It may still run, \
                        check its status before submitting it again."
                    .to_string(),
            }));
        }

        tracing::info!("Job {} submitted.", job_id);

        Ok(Response::new(SubmitJobResponse {
            accepted: true,
            error: String::new(),
        }))
    }

    async fn report_task_result(
        &self,
        request: Request<ReportTaskResultRequest>,
    ) -> Result<Response<ReportTaskResultResponse>, Status> {
        let req = request.into_inner();

        let job_id = req.job_id;
        let task_id = req.task_id as TaskId;
        let proto_output = req
            .output
            .ok_or_else(|| Status::invalid_argument("Missing output"))?;
        let mut task_output = TaskOutput::from(proto_output);
        if !req.executed {
            task_output.exit_code = -1;
            task_output.stderr = req.error.into_bytes();
        }
        let success = task_output.exit_code == 0;

        tracing::debug!(
            "Task data for task {} from node {} exited with code {}, stdout={}, stderr={}",
            task_id,
            req.node_id,
            &task_output.exit_code,
            String::from_utf8_lossy(&task_output.stdout),
            String::from_utf8_lossy(&task_output.stderr),
        );

        // Update task state and result
        let mut state = self.state.write().await;
        if !matches!(state.raft.role, Role::Leader) {
            return Err(Status::unavailable("Not the leader"));
        }
        let _ = state
            .orchestrator
            .handle_task_result(&job_id, &task_id, success, task_output)
            .map_err(|e| {
                tracing::error!("Error occured when handling task result: {}", e.to_string())
            });

        state.orchestrator.complete_job(&job_id);
        state.jobs_changed();

        tracing::info!(
            success = success,
            "Task result received for task {} from node {}.",
            task_id,
            req.node_id
        );

        Ok(Response::new(ReportTaskResultResponse {
            acknowledged: true,
        }))
    }

    async fn deploy_app(
        &self,
        request: Request<DeployAppRequest>,
    ) -> Result<Response<ChangeAppResponse>, Status> {
        let req = request.into_inner();
        if let Some(mut leader) = self.leader().await? {
            return leader.deploy_app(req).await;
        }
        let mut app = req
            .app
            .ok_or_else(|| Status::invalid_argument("Missing app"))?;
        let dir = self.state.read().await.apps_dir();
        if let Err(error) = apps::check(self.client_pool.token(), &dir, &app).await {
            return Ok(Response::new(ChangeAppResponse {
                accepted: false,
                error,
            }));
        }
        if !self.state.read().await.can_set_recovery(&app) {
            let error = "The node of this app is offline and would not stop it in time, so \
                         auto_recover_minutes cannot be added or lowered. Recover the app on \
                         another node first";
            return Ok(Response::new(ChangeAppResponse {
                accepted: false,
                error: error.to_string(),
            }));
        }
        let needs_move = {
            let mut s = self.state.write().await;
            // The new settings may work there
            s.refused_moves.retain(|(id, _), _| *id != app.id);
            s.needs_move(&app)
        };
        app.needs_move = match needs_move {
            Ok(needs_move) => needs_move,
            Err(error) => {
                return Ok(Response::new(ChangeAppResponse {
                    accepted: false,
                    error,
                }));
            }
        };
        self.change_apps(|o| match req.replaces.as_str() {
            "" => o.deploy_app(app),
            replaces => o.replace_app(app, replaces),
        })
        .await
    }

    async fn change_app(
        &self,
        request: Request<ChangeAppRequest>,
    ) -> Result<Response<ChangeAppResponse>, Status> {
        let req = request.into_inner();
        if let Some(mut leader) = self.leader().await? {
            return leader.change_app(req).await;
        }
        let action = AppAction::try_from(req.action)
            .map_err(|_| Status::invalid_argument("Unknown action"))?;
        self.change_apps(|o| o.change_app(&req.app_id, action))
            .await
    }

    async fn get_apps(
        &self,
        _request: Request<GetAppsRequest>,
    ) -> Result<Response<GetAppsResponse>, Status> {
        let apps = match self.leader_apps().await {
            // Without a leader this node tells what it knows
            Err(e) if e.code() == Code::Unavailable => {
                self.list_apps(&self.offline_peers().await).await
            }
            result => result?,
        };
        Ok(Response::new(apps))
    }

    async fn get_app_logs(
        &self,
        request: Request<GetAppLogsRequest>,
    ) -> Result<Response<GetAppLogsResponse>, Status> {
        let req = request.into_inner();
        if let Some(mut node) = self.node_of_app(&req.app_id).await? {
            return node.get_app_logs(req).await;
        }
        let (dir, port) = {
            let s = self.state.read().await;
            (s.apps_dir(), s.port)
        };
        let logs = apps::logs(&dir, port, &req.app_id, &req.service)
            .await
            .map_err(Status::internal)?;
        Ok(Response::new(GetAppLogsResponse { logs }))
    }

    async fn get_app_files(
        &self,
        request: Request<GetAppFilesRequest>,
    ) -> Result<Response<GetAppFilesResponse>, Status> {
        let req = request.into_inner();
        if let Some(mut leader) = self.leader().await? {
            return leader.get_app_files(req).await;
        }
        let bundle = self.find_app(&req.app_id).await?.bundle;
        Ok(Response::new(GetAppFilesResponse { bundle }))
    }

    async fn get_app_volumes(
        &self,
        request: Request<GetAppVolumesRequest>,
    ) -> Result<Response<GetAppVolumesResponse>, Status> {
        let req = request.into_inner();
        if let Some(mut node) = self.node_of_app(&req.app_id).await? {
            return node.get_app_volumes(req).await;
        }
        let volumes = self.app_data(&req.app_id).await.volumes().await;
        Ok(Response::new(GetAppVolumesResponse {
            volumes: volumes.map_err(Status::internal)?.into_keys().collect(),
        }))
    }

    async fn run_in_app(
        &self,
        request: Request<RunInAppRequest>,
    ) -> Result<Response<RunInAppResponse>, Status> {
        let req = request.into_inner();
        if let Some(mut node) = self.node_of_app(&req.app_id).await? {
            return node.run_in_app(req).await;
        }
        let service = self.clone();
        // The container has to be removed even if the client is gone
        tokio::spawn(async move { service.run(req).await })
            .await
            .map_err(|e| Status::internal(e.to_string()))?
            .map(Response::new)
    }

    async fn push_volume(
        &self,
        request: Request<Streaming<VolumeData>>,
    ) -> Result<Response<PushVolumeResponse>, Status> {
        let service = self.clone();
        // The app has to start again even if the client is gone
        tokio::spawn(async move { service.push(request.into_inner()).await })
            .await
            .map_err(|e| Status::internal(e.to_string()))??;
        Ok(Response::new(PushVolumeResponse {}))
    }

    type PullVolumeStream = ReceiverStream<Result<VolumeData, Status>>;

    async fn pull_volume(
        &self,
        request: Request<PullVolumeRequest>,
    ) -> Result<Response<Self::PullVolumeStream>, Status> {
        self.pull(request.into_inner()).await.map(Response::new)
    }

    async fn move_app(
        &self,
        request: Request<MoveAppRequest>,
    ) -> Result<Response<MoveAppResponse>, Status> {
        let service = self.clone();
        tokio::spawn(async move { service.move_app_away(request.into_inner()).await })
            .await
            .map_err(|e| Status::internal(e.to_string()))??;
        Ok(Response::new(MoveAppResponse {}))
    }

    type ReceiveAppStream = ReceiverStream<Result<ReceiveAppResponse, Status>>;

    async fn receive_app(
        &self,
        request: Request<Streaming<VolumeData>>,
    ) -> Result<Response<Self::ReceiveAppStream>, Status> {
        let service = self.clone();
        let (tx, rx) = mpsc::channel(2);
        tokio::spawn(async move {
            let result = service.receive(request.into_inner(), tx.clone()).await;
            if let Err(e) = result {
                tracing::warn!("Could not receive an app: {}", e.message());
                let _ = tx.send(Err(e)).await;
            }
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn assign_app(
        &self,
        request: Request<AssignAppRequest>,
    ) -> Result<Response<AssignAppResponse>, Status> {
        let req = request.into_inner();
        if let Some(mut leader) = self.leader().await? {
            return leader.assign_app(req).await;
        }
        let (is_member, is_failing) = {
            let s = self.state.read().await;
            (
                req.to_node_id == s.raft.node_id || s.raft.is_peer_by_node_id(&req.to_node_id),
                s.is_failing(&req.app_id, &req.from_node_id),
            )
        };
        if !is_member {
            // An unconfirmed attempt may have assigned it already
            let back = AssignAppRequest {
                from_node_id: req.to_node_id.clone(),
                to_node_id: req.from_node_id.clone(),
                ..req
            };
            return Err(match self.commit_apps(|o| o.assign_app(&back)).await? {
                Ok(false) => Status::unavailable("A majority of nodes did not confirm"),
                _ => Status::failed_precondition("The other node left the cluster"),
            });
        }
        // Otherwise the new node has checked this before it got the data
        if req.restore.is_some() {
            let s = self.state.read().await;
            let app = s.orchestrator.apps.get(&req.app_id);
            if let Some(app) = app.filter(|a| a.node_id != req.to_node_id)
                && !s.has_room(&req.to_node_id, app)
            {
                return Err(Status::failed_precondition(no_room("The other node")));
            }
        }
        let assign = |o: &mut Orchestrator| {
            o.assign_app(&req)?;
            if is_failing {
                o.mark_failed(&req.app_id, &req.from_node_id);
            }
            Ok(())
        };
        match self.commit_apps(assign).await? {
            Ok(true) => Ok(Response::new(AssignAppResponse {})),
            Ok(false) => Err(Status::unavailable("A majority of nodes did not confirm")),
            Err(e) => Err(Status::failed_precondition(e.to_string())),
        }
    }

    async fn remove_app(
        &self,
        request: Request<RemoveAppRequest>,
    ) -> Result<Response<RemoveAppResponse>, Status> {
        let service = self.clone();
        tokio::spawn(async move { service.remove(request.into_inner()).await })
            .await
            .map_err(|e| Status::internal(e.to_string()))??;
        Ok(Response::new(RemoveAppResponse {}))
    }

    async fn restore_app(
        &self,
        request: Request<RestoreAppRequest>,
    ) -> Result<Response<ChangeAppResponse>, Status> {
        let req = request.into_inner();
        if let Some(mut leader) = self.leader().await? {
            return leader.restore_app(req).await;
        }
        self.bring_back(req).await
    }

    async fn forget_app(
        &self,
        request: Request<ForgetAppRequest>,
    ) -> Result<Response<ChangeAppResponse>, Status> {
        let req = request.into_inner();
        if let Some(mut leader) = self.leader().await? {
            return leader.forget_app(req).await;
        }
        let own_copies = self.list_own_copies().await;
        let (is_live, sources) = {
            let s = self.state.read().await;
            if !s.knows_all_copies() {
                return Err(Status::unavailable(COPIES_UNKNOWN));
            }
            let app = s.orchestrator.apps.get(&req.app_id);
            (
                app.is_some_and(|a| a.created_ms == req.created_ms),
                s.copy_sources(own_copies),
            )
        };
        if is_live {
            return Err(Status::failed_precondition("Remove the app first"));
        }
        for source in sources {
            let Some(copy) = source.copy else { continue };
            if (&copy.app_id, copy.created_ms) != (&req.app_id, req.created_ms) {
                continue;
            }
            let mut node = self
                .client_pool
                .get(&source.address)
                .await
                .map_err(|e| Status::internal(e.to_string()))?;
            node.delete_copy(copy.clone()).await?;
            let mut s = self.state.write().await;
            for node in s.copies.nodes.values_mut() {
                node.copies.retain(|c| *c != copy);
            }
        }
        Ok(Response::new(ChangeAppResponse {
            accepted: true,
            error: String::new(),
        }))
    }

    async fn next_copy(
        &self,
        request: Request<NextCopyRequest>,
    ) -> Result<Response<NextCopyResponse>, Status> {
        let req = request.into_inner();
        if let Some(mut leader) = self.leader().await? {
            return leader.next_copy(req).await;
        }
        self.decide_next_copy(req).await.map(Response::new)
    }

    type FetchCopyStream = ReceiverStream<Result<VolumeData, Status>>;

    async fn fetch_copy(
        &self,
        request: Request<CopyInfo>,
    ) -> Result<Response<Self::FetchCopyStream>, Status> {
        let copy = checked_copy(request)?;
        let dir = self.state.read().await.copies_dir();
        let stream = apps::copies::read(&apps::copies::path(&dir, &copy))
            .await
            .map_err(|e| Status::not_found(e.to_string()))?;
        Ok(Response::new(stream))
    }

    async fn delete_copy(
        &self,
        request: Request<CopyInfo>,
    ) -> Result<Response<DeleteCopyResponse>, Status> {
        let copy = checked_copy(request)?;
        self.delete_own_copy(&copy)
            .await
            .map_err(Status::internal)?;
        Ok(Response::new(DeleteCopyResponse {}))
    }

    async fn get_jobs(
        &self,
        request: Request<GetJobsRequest>,
    ) -> Result<Response<GetJobsResponse>, Status> {
        if let Some(mut leader) = self.leader().await? {
            return leader.get_jobs(request.into_inner()).await;
        }
        let s = self.state.read().await;
        let jobs = s.orchestrator.jobs.values().map(JobSnapshot::from);
        Ok(Response::new(GetJobsResponse {
            jobs: jobs.collect(),
        }))
    }

    async fn get_job_status(
        &self,
        request: Request<GetJobStatusRequest>,
    ) -> Result<Response<GetJobStatusResponse>, Status> {
        let req = request.into_inner();

        let job_id = req.job_id;
        {
            let s = self.state.read().await;

            if !matches!(s.raft.role, Role::Leader) {
                let leader_addr = s
                    .raft
                    .peers
                    .iter()
                    .find(|p| Some(&p.node_id) == s.raft.leader_id.as_ref())
                    .map(|p| format!("http://{}:{}", p.ip_address, p.port));
                drop(s);

                if let Some(addr) = leader_addr {
                    return match get_job_status(&self.client_pool, &addr, job_id).await {
                        Ok(resp) => Ok(Response::new(resp)),
                        Err(e) => Err(Status::internal(e.to_string())),
                    };
                } else {
                    return Err(Status::unavailable("No leader available"));
                }
            }
        }

        let s = self.state.read().await;
        let mut resp = GetJobStatusResponse::from(s.orchestrator.get_job_status(&job_id));
        if let Some(reason) = s.orchestrator.get_waiting_reason(&job_id) {
            resp.error = reason.clone();
        }

        Ok(Response::new(resp))
    }
}
