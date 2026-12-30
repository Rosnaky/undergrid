use std::time::{Duration, Instant};

use clap::Subcommand;
use mesh::{
    auth::AddToken,
    undergrid::{
        ForgetNodeRequest, GetNodesRequest, NodeInfo, PingRequest, PingResponse, UpdateNodeRequest,
        node_agent_client::NodeAgentClient,
    },
};
use tonic::{Code, transport::Endpoint};

use crate::app::{Client, Error};

const RESTART_TIMEOUT: Duration = Duration::from_secs(120);
/// Longer than the trial of a new version
const STABLE_SECS: u64 = 25;

#[derive(Subcommand)]
pub enum NodeCommands {
    /// Show all nodes and their versions
    List,
    /// Update a node, or all nodes one after another, to the latest release
    Update {
        /// Hostname or node ID
        node: Option<String>,
        /// Use the release of this commit, also to go back to an older version
        #[arg(long)]
        commit: Option<String>,
    },
    /// Remove a node that is gone for good, so that the others can continue
    Remove {
        /// Hostname or node ID
        node: String,
    },
}

pub async fn run(
    command: NodeCommands,
    client: &mut Client,
    token: &AddToken,
) -> Result<(), Error> {
    match command {
        NodeCommands::List => {
            for node in nodes(client).await? {
                let state = match ping(&mut connect(&node, token)?).await {
                    Some(p) if p.version.is_empty() => "version unknown".to_string(),
                    Some(p) => format!("version {}", p.version),
                    None => "offline".to_string(),
                };
                println!("{} ({}): {}", node.hostname, node.ip_address, state);
            }
        }
        NodeCommands::Update { node: name, commit } => {
            let commit = commit.unwrap_or_default();
            let mut nodes = nodes(client).await?;
            if let Some(name) = name {
                nodes.retain(|n| n.hostname == name || n.node_id == name);
                match nodes.len() {
                    1 => {}
                    0 => return Err(format!("Unknown node '{}'", name).into()),
                    _ => return Err("Several nodes have this name, use the node ID".into()),
                }
            }
            let mut skipped = false;
            for node in nodes {
                skipped |= !update(&node, token, &commit).await?;
            }
            if skipped {
                std::process::exit(1);
            }
        }
        NodeCommands::Remove { node } => {
            let response = client
                .forget_node(ForgetNodeRequest { node: node.clone() })
                .await?
                .into_inner();
            if !response.success {
                eprintln!("Node not removed: {}", response.error);
                std::process::exit(1);
            }
            println!("Node '{}' removed", node);
        }
    }
    Ok(())
}

/// Returns false if the node did not start the update
async fn update(node: &NodeInfo, token: &AddToken, commit: &str) -> Result<bool, Error> {
    let name = &node.hostname;
    let mut client = connect(node, token)?;
    if ping(&mut client).await.is_none() {
        eprintln!("{}: offline, skipped", name);
        return Ok(false);
    }
    println!("{}: downloading...", name);
    let request = UpdateNodeRequest {
        commit: commit.to_string(),
    };
    let version = match client.update_node(request).await {
        Ok(response) => response.into_inner().version,
        Err(e) if e.code() == Code::Unimplemented => {
            eprintln!("{}: too old for this, run ./install.sh there once", name);
            return Ok(false);
        }
        Err(e) => {
            eprintln!("{}: not updated, {}", name, e.message());
            return Ok(false);
        }
    };
    if version.is_empty() {
        println!("{}: already has this version", name);
        return Ok(true);
    }

    println!("{}: restarting with version {}...", name, version);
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
            println!("{}: updated", name);
            return Ok(true);
        }
    }
    Err(format!(
        "{}: did not come back, the other nodes were not updated",
        name
    )
    .into())
}

/// All nodes, the one that was asked last
async fn nodes(client: &mut Client) -> Result<Vec<NodeInfo>, Error> {
    let nodes = client
        .get_nodes(GetNodesRequest {})
        .await?
        .into_inner()
        .nodes;
    Ok(nodes)
}

fn connect(node: &NodeInfo, token: &AddToken) -> Result<Client, Error> {
    let endpoint = Endpoint::from_shared(format!("http://{}:{}", node.ip_address, node.port))?
        .connect_timeout(Duration::from_secs(3));
    Ok(NodeAgentClient::with_interceptor(
        endpoint.connect_lazy(),
        token.clone(),
    ))
}

async fn ping(client: &mut Client) -> Option<PingResponse> {
    let call = client.ping(PingRequest::default());
    let response = tokio::time::timeout(Duration::from_secs(5), call).await;
    Some(response.ok()?.ok()?.into_inner())
}
