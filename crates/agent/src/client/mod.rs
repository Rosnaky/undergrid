pub mod client_error;
pub mod client_pool;

use std::{future::Future, sync::Arc, time::Duration};

use mesh::undergrid::{
    AddPeerRequest, AddPeerResponse, AppendEntriesRequest, AppendEntriesResponse,
    DispatchTaskRequest, DispatchTaskResponse, GetJobStatusRequest, GetJobStatusResponse,
    HeartbeatRequest, HeartbeatResponse, NodeInfo, PingRequest, PingResponse, RegisterRequest,
    RegisterResponse, RemovePeerRequest, RemovePeerResponse, ReplicateJobsRequest,
    ReplicateJobsResponse, ReportTaskResultRequest, ReportTaskResultResponse, ResourceSnapshot,
    SubmitJobRequest, SubmitJobResponse, VoteRequest, VoteResponse,
};
use runtime::{
    job::JobId,
    task::{TaskId, TaskOutput, TaskSpec},
};
use tokio::sync::RwLock;

use crate::{
    client::{client_error::ClientError, client_pool::ClientPool},
    node::state::NodeState,
};

/// Must be shorter than the election timeout
const RAFT_RPC_TIMEOUT: Duration = Duration::from_millis(250);

async fn raft_rpc<T>(
    call: impl Future<Output = Result<tonic::Response<T>, tonic::Status>>,
) -> Result<T, ClientError> {
    tokio::time::timeout(RAFT_RPC_TIMEOUT, call)
        .await
        .map_err(|_| ClientError::QueryError("timed out".to_string()))?
        .map(tonic::Response::into_inner)
        .map_err(|e| ClientError::QueryError(e.to_string()))
}

pub async fn register_with_leader(
    pool: &ClientPool,
    addr: &str,
    state: &Arc<RwLock<NodeState>>,
) -> Result<RegisterResponse, ClientError> {
    let mut client = pool.get(addr).await?;

    let s = state.read().await;

    let request = RegisterRequest {
        node_info: Some(NodeInfo {
            node_id: s.raft.node_id.clone(),
            hostname: s.hostname.clone(),
            ip_address: s.bind_address.clone(),
            port: s.port as u32,
            resources: s.last_snapshot.as_ref().map(ResourceSnapshot::from),
        }),
    };

    // Release read
    drop(s);

    let response = client
        .register(request)
        .await
        .map_err(|e| ClientError::QueryError(e.to_string()))?;
    Ok(response.into_inner())
}

pub async fn send_heartbeat(
    pool: &ClientPool,
    addr: &str,
    state: &Arc<RwLock<NodeState>>,
) -> Result<HeartbeatResponse, ClientError> {
    let mut client = pool.get(addr).await?;

    let s = state.read().await;

    let request = HeartbeatRequest {
        node_id: s.raft.node_id.clone(),
        resources: s.last_snapshot.as_ref().map(ResourceSnapshot::from),
        running_tasks: s.running_tasks.clone(),
        apps: s
            .app_reports
            .values()
            .filter(|r| r.node_id == s.raft.node_id)
            .cloned()
            .collect(),
    };

    // Release read
    drop(s);

    let response = client
        .heartbeat(request)
        .await
        .map_err(|e| ClientError::QueryError(e.to_string()))?;

    Ok(response.into_inner())
}

pub async fn send_vote_request(
    pool: &ClientPool,
    addr: &str,
    candidate_id: String,
    term: u64,
    data_version: raft::DataVersion,
) -> Result<VoteResponse, ClientError> {
    let mut client = pool.get(addr).await?;

    let request = VoteRequest {
        term,
        candidate_id,
        data_version: Some(data_version.into()),
    };

    raft_rpc(client.vote(request)).await
}

pub async fn send_append_entries(
    pool: &ClientPool,
    addr: &str,
    leader_id: String,
    term: u64,
    data_version: raft::DataVersion,
) -> Result<AppendEntriesResponse, ClientError> {
    let mut client = pool.get(addr).await?;

    let request = AppendEntriesRequest {
        term,
        leader_id,
        data_version: Some(data_version.into()),
    };

    raft_rpc(client.append_entries(request)).await
}

pub async fn replicate_jobs(
    pool: &ClientPool,
    addr: &str,
    request: ReplicateJobsRequest,
) -> Result<ReplicateJobsResponse, ClientError> {
    let mut client = pool.get(addr).await?;

    let response = client
        .replicate_jobs(request)
        .await
        .map_err(|e| ClientError::QueryError(e.to_string()))?;

    Ok(response.into_inner())
}

pub async fn add_peer(
    pool: &ClientPool,
    addr: &str,
    peer_node_info: NodeInfo,
) -> Result<AddPeerResponse, ClientError> {
    let mut client = pool.get(addr).await?;

    let request = AddPeerRequest {
        peer_node_info: Some(peer_node_info),
    };

    let response = client
        .add_peer(request)
        .await
        .map_err(|e| ClientError::QueryError(e.to_string()))?;

    Ok(response.into_inner())
}

pub async fn remove_peer(
    pool: &ClientPool,
    addr: &str,
    peer_node_id: String,
) -> Result<RemovePeerResponse, ClientError> {
    let mut client = pool.get(addr).await?;

    let request = RemovePeerRequest { peer_node_id };

    raft_rpc(client.remove_peer(request)).await
}

pub async fn ping(pool: &ClientPool, addr: &str) -> Result<PingResponse, ClientError> {
    let mut client = pool.get(addr).await?;

    let response = client
        .ping(PingRequest::default())
        .await
        .map_err(|e| ClientError::QueryError(e.to_string()))?;

    Ok(response.into_inner())
}

pub async fn submit_job(
    pool: &ClientPool,
    addr: &str,
    job_id: JobId,
    task_specs: Vec<TaskSpec>,
) -> Result<SubmitJobResponse, ClientError> {
    let mut client = pool.get(addr).await?;

    let mesh_task_specs = task_specs
        .into_iter()
        .map(mesh::undergrid::TaskSpec::from)
        .collect();

    let request = SubmitJobRequest {
        job_id,
        tasks: mesh_task_specs,
    };

    let response = client
        .submit_job(request)
        .await
        .map_err(|e| ClientError::QueryError(e.to_string()))?;

    Ok(response.into_inner())
}

pub async fn dispatch_task(
    pool: &ClientPool,
    addr: &str,
    job_id: JobId,
    task_spec: TaskSpec,
) -> Result<DispatchTaskResponse, ClientError> {
    let mut client = pool.get(addr).await?;

    let mesh_task_spec = mesh::undergrid::TaskSpec::from(task_spec);

    let request = DispatchTaskRequest {
        job_id,
        task_spec: Some(mesh_task_spec),
    };

    let response = client
        .dispatch_task(request)
        .await
        .map_err(|e| ClientError::QueryError(e.to_string()))?;

    Ok(response.into_inner())
}

#[allow(clippy::too_many_arguments)]
pub async fn report_task_result(
    pool: &ClientPool,
    addr: &str,
    node_id: String,
    job_id: JobId,
    task_id: TaskId,
    output: TaskOutput,
    executed: bool,
    error: String,
) -> Result<ReportTaskResultResponse, ClientError> {
    let mut client = pool.get(addr).await?;

    let mesh_output = mesh::undergrid::TaskOutput::from(output);

    let request = ReportTaskResultRequest {
        node_id,
        job_id,
        task_id,
        output: Some(mesh_output),
        executed,
        error,
    };

    let response = client
        .report_task_result(request)
        .await
        .map_err(|e| ClientError::QueryError(e.to_string()))?;

    Ok(response.into_inner())
}

pub async fn get_job_status(
    pool: &ClientPool,
    addr: &str,
    job_id: JobId,
) -> Result<GetJobStatusResponse, ClientError> {
    let mut client = pool.get(addr).await?;

    let request = GetJobStatusRequest { job_id };

    let response = client
        .get_job_status(request)
        .await
        .map_err(|e| ClientError::QueryError(e.to_string()))?;

    Ok(response.into_inner())
}
