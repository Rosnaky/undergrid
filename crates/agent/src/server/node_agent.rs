use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use mesh::undergrid::{
    AddPeerRequest, AddPeerResponse, AppendEntriesRequest, AppendEntriesResponse,
    DispatchTaskRequest, DispatchTaskResponse, GetJobStatusRequest, GetJobStatusResponse,
    HeartbeatRequest, HeartbeatResponse, NodeInfo, PingRequest, PingResponse, RegisterRequest,
    RegisterResponse, RemovePeerRequest, RemovePeerResponse, ReportTaskResultRequest,
    ReportTaskResultResponse, ResourceSnapshot, SubmitJobRequest, SubmitJobResponse, VoteRequest,
    VoteResponse, node_agent_server::NodeAgent,
};
use raft::{RaftMessage, Role};
use runtime::{
    executor::Executor,
    job::JobSpec,
    task::{Task, TaskId, TaskOutput, TaskSpec},
};
use tokio::sync::RwLock;
use tonic::{Request, Response, Status};

use crate::{
    client::{add_peer, client_pool::ClientPool, get_job_status, report_task_result, submit_job},
    node::state::NodeState,
    system::SystemSnapshot,
};

const REPORT_ATTEMPTS: u32 = 30;
const REPORT_RETRY_DELAY: Duration = Duration::from_secs(1);

pub struct NodeAgentService {
    state: Arc<RwLock<NodeState>>,
    client_pool: ClientPool,
}

impl NodeAgentService {
    pub fn new(state: Arc<RwLock<NodeState>>) -> Self {
        Self {
            state,
            client_pool: ClientPool::new(),
        }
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

        let state = self.state.read().await;
        let existing_peers = state.raft.peers.clone();
        let peer_node_info = NodeInfo {
            node_id: node_info.node_id.clone(),
            hostname: node_info.hostname.clone(),
            ip_address: node_info.ip_address.clone(),
            port: node_info.port,
            resources: state.last_snapshot.as_ref().map(ResourceSnapshot::from),
        };
        drop(state);

        // Scope in closure to avoid deadlock of mutex
        {
            let mut state = self.state.write().await;
            state.raft.add_peer(raft::Peer {
                node_id: node_info.node_id.clone(),
                hostname: node_info.hostname.clone(),
                ip_address: node_info.ip_address.clone(),
                port: node_info.port,
                last_seen: Instant::now(),
                status: raft::Status::Operational,
            });
        }

        let peer_list = {
            let state = self.state.read().await;
            let mut peers: Vec<NodeInfo> = state
                .raft
                .peers
                .iter()
                .map(|p| NodeInfo {
                    node_id: p.node_id.clone(),
                    hostname: p.hostname.clone(),
                    ip_address: p.ip_address.clone(),
                    port: p.port,
                    resources: None,
                })
                .collect();

            peers.push(peer_node_info.clone());

            peers
        };

        let state = self.state.read().await;
        let pool_clone = self.client_pool.clone();

        drop(state);
        tokio::spawn(async move {
            for peer in existing_peers {
                let _ = add_peer(&pool_clone, &peer.addr(), peer_node_info.clone()).await;
            }
        });

        // TODO: This accepts everyone for now. Change to only the leader later
        let state = self.state.read().await;

        Ok(Response::new(RegisterResponse {
            accepted: true,
            cluster_id: state.cluster_id.clone().unwrap_or_default(),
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

        let mut state = self.state.write().await;
        let resp: RaftMessage = state.raft.handle_vote_request(req.candidate_id, req.term);

        drop(state);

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

        drop(state);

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
            })),
            _ => Err(Status::internal("Unexpected raft message type")),
        }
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

        let resp = state.raft.handle_add_peer_request(raft::Peer {
            node_id: peer_info.node_id.clone(),
            hostname: peer_info.hostname,
            ip_address: peer_info.ip_address,
            port: peer_info.port,
            last_seen: Instant::now(),
            status: raft::Status::Operational,
        });

        drop(state);

        tracing::info!(
            node_id = peer_info.node_id,
            "Received request to add peer node"
        );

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
                        Ok(_) => return,
                        Err(e) => tracing::warn!("Reporting task {} failed: {}", task_spec.id, e),
                    }
                }
                tokio::time::sleep(REPORT_RETRY_DELAY).await;
            }
            tracing::error!("Gave up reporting task {}", task_spec.id);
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
            state.orchestrator.submit_job(job_spec)
        };

        if let Err(e) = submit_job_res {
            return Ok(Response::new(SubmitJobResponse {
                accepted: false,
                error: e.to_string(),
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
        let _ = state
            .orchestrator
            .handle_task_result(&job_id, &task_id, success, task_output)
            .map_err(|e| {
                tracing::error!("Error occured when handling task result: {}", e.to_string())
            });

        state.orchestrator.complete_job(&job_id);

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

        let job_status = {
            let s = self.state.read().await;
            s.orchestrator.get_job_status(&job_id)
        };

        Ok(Response::new(job_status.into()))
    }
}
