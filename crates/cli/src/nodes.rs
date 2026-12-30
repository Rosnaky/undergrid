use std::time::{Duration, Instant};

use mesh::{
    auth::AddToken,
    undergrid::{
        ForgetNodeRequest, GetNodesRequest, NodeInfo, PingRequest, PingResponse, UpdateNodeRequest,
        node_agent_client::NodeAgentClient,
    },
};
use tonic::{Code, transport::Endpoint};

use crate::{Client, Error, message};

const RESTART_TIMEOUT: Duration = Duration::from_secs(120);
/// Longer than the trial of a new version
const STABLE_SECS: u64 = 25;

/// Fails if the node was not updated. It may still be restarting, so the next one has to wait
pub async fn update(
    node: &NodeInfo,
    token: &AddToken,
    commit: Option<&str>,
    log: &(dyn Fn(String) + Send + Sync),
) -> Result<(), Error> {
    let name = &node.hostname;
    let mut client = connect(node, token)?;
    if ping(&mut client).await.is_none() {
        return Err(format!("{}: offline, stopped here", name).into());
    }
    log(format!("{}: downloading...", name));
    let request = UpdateNodeRequest {
        commit: commit.map(String::from),
    };
    let version = match client.update_node(request).await {
        Ok(response) => response.into_inner().version,
        Err(e) if e.code() == Code::Unimplemented => {
            return Err(format!("{}: too old for this, run ./install.sh there once", name).into());
        }
        Err(e) => {
            return Err(format!("{}: not updated, {}", name, e.message()).into());
        }
    };
    let Some(version) = version else {
        log(format!("{}: already has this version", name));
        return Ok(());
    };

    log(format!("{}: restarting with version {}...", name, version));
    let start = Instant::now();
    while start.elapsed() < RESTART_TIMEOUT {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let Some(p) = ping(&mut client).await else {
            continue;
        };
        if p.uptime_secs > start.elapsed().as_secs() {
            continue; // not restarted yet
        }
        if p.version != version {
            // The other nodes keep the version that works
            return Err(format!(
                "{}: the new version failed, it went back to the old one",
                name
            )
            .into());
        }
        if p.uptime_secs >= STABLE_SECS {
            log(format!("{}: updated", name));
            return Ok(());
        }
    }
    Err(format!(
        "{}: did not come back, the other nodes were not updated",
        name
    )
    .into())
}

/// Remove a node that is gone for good
pub async fn remove(client: &mut Client, node: &str) -> Result<String, Error> {
    let request = ForgetNodeRequest {
        node: node.to_string(),
    };
    let response = client.forget_node(request).await.map_err(message)?;
    let response = response.into_inner();
    if !response.success {
        return Err(format!("Node not removed: {}", response.error).into());
    }
    Ok(format!("Node '{}' removed", node))
}

/// All nodes, the one that was asked last
pub async fn nodes(client: &mut Client) -> Result<Vec<NodeInfo>, Error> {
    let nodes = client
        .get_nodes(GetNodesRequest {})
        .await?
        .into_inner()
        .nodes;
    Ok(nodes)
}

pub fn connect(node: &NodeInfo, token: &AddToken) -> Result<Client, Error> {
    let endpoint = Endpoint::from_shared(format!("http://{}:{}", node.ip_address, node.port))?
        .connect_timeout(Duration::from_secs(3))
        // Notices a node that disappears during the download
        .http2_keep_alive_interval(Duration::from_secs(10));
    Ok(NodeAgentClient::with_interceptor(
        endpoint.connect_lazy(),
        token.clone(),
    ))
}

pub async fn ping(client: &mut Client) -> Option<PingResponse> {
    let call = client.ping(PingRequest::default());
    let response = tokio::time::timeout(Duration::from_secs(5), call).await;
    Some(response.ok()?.ok()?.into_inner())
}
