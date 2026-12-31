use std::{
    future::Future,
    mem::ManuallyDrop,
    sync::mpsc::{Receiver, Sender, channel},
    time::Duration,
};

use cli::{Client, Error, apps, message, nodes};
use eframe::egui::Context;
use mesh::{
    auth::{AddToken, Token},
    undergrid::{
        GetAppsResponse, GetJobsRequest, GetNodesRequest, JobSnapshot, NodeInfo,
        node_agent_client::NodeAgentClient,
    },
};
use tonic::{Code, transport::Endpoint};

use crate::state::State;

const LOAD_TIMEOUT: Duration = Duration::from_secs(15);

/// Changes the state once something is done in the background
pub type Update = Box<dyn FnOnce(&mut State) + Send>;

/// Runs everything that waits for the network, so that the window never does
pub struct Net {
    // Dropping it would wait for files that are still read
    runtime: ManuallyDrop<tokio::runtime::Runtime>,
    ctx: Context,
    tx: Sender<Update>,
    rx: Receiver<Update>,
}

impl Net {
    pub fn new(ctx: Context) -> std::io::Result<Self> {
        let (tx, rx) = channel();
        Ok(Self {
            runtime: ManuallyDrop::new(tokio::runtime::Runtime::new()?),
            ctx,
            tx,
            rx,
        })
    }

    /// `work` returns what to change in the state
    pub fn spawn<U>(&self, work: impl Future<Output = U> + Send + 'static)
    where
        U: FnOnce(&mut State) + Send + 'static,
    {
        let sender = self.sender();
        self.runtime
            .spawn(async move { sender.send(Box::new(work.await)) });
    }

    pub fn sender(&self) -> UpdateSender {
        UpdateSender {
            tx: self.tx.clone(),
            ctx: self.ctx.clone(),
        }
    }

    pub fn updates(&self) -> Vec<Update> {
        self.rx.try_iter().collect()
    }

    #[cfg(test)]
    pub fn wait_for_update(&self) -> Update {
        self.rx.recv_timeout(Duration::from_secs(10)).unwrap()
    }
}

#[derive(Clone)]
pub struct UpdateSender {
    tx: Sender<Update>,
    ctx: Context,
}

impl UpdateSender {
    pub fn send(&self, update: Update) {
        let _ = self.tx.send(update);
        self.ctx.request_repaint();
    }
}

/// How to reach the cluster
#[derive(Clone)]
pub struct Target {
    pub address: String,
    pub token: Token,
}

impl Target {
    pub async fn connect(&self) -> Result<Client, Error> {
        let channel = Endpoint::from_shared(self.address.clone())?
            .connect_timeout(Duration::from_secs(3))
            .http2_keep_alive_interval(Duration::from_secs(10))
            .connect()
            .await
            .map_err(|e| {
                let reason = std::error::Error::source(&e).map(|s| s.to_string());
                let reason = reason.unwrap_or_else(|| e.to_string());
                format!("Could not connect to {}: {}", self.address, reason)
            })?;
        Ok(NodeAgentClient::with_interceptor(
            channel,
            AddToken(self.token.clone()),
        ))
    }
}

/// What the cluster looks like
#[derive(Default)]
pub struct Snapshot {
    pub nodes: Vec<Node>,
    pub leader_id: Option<String>,
    pub apps: GetAppsResponse,
    pub jobs: Vec<JobSnapshot>,
    /// Why apps and jobs are missing
    pub problem: Option<String>,
}

pub struct Node {
    pub info: NodeInfo,
    /// None if it does not answer
    pub version: Option<String>,
}

pub async fn load(target: Target) -> Result<Snapshot, Error> {
    let address = target.address.clone();
    tokio::time::timeout(LOAD_TIMEOUT, load_all(target))
        .await
        .unwrap_or_else(|_| Err(format!("{} does not answer", address).into()))
}

async fn load_all(target: Target) -> Result<Snapshot, Error> {
    let mut client = target.connect().await?;
    let known = client
        .get_nodes(GetNodesRequest {})
        .await
        .map_err(message)?
        .into_inner();
    let token = AddToken(target.token);
    let versions: Vec<_> = known
        .nodes
        .iter()
        .map(|info| {
            let client = nodes::connect(info, &token);
            tokio::spawn(async move { Some(nodes::ping(&mut client.ok()?).await?.version) })
        })
        .collect();

    let mut snapshot = Snapshot {
        leader_id: known.leader_id,
        ..Default::default()
    };
    match apps::get_apps(&mut client).await {
        Ok(apps) => snapshot.apps = apps,
        Err(e) => snapshot.problem = Some(e.to_string()),
    }
    match client.get_jobs(GetJobsRequest {}).await {
        Ok(response) => snapshot.jobs = response.into_inner().jobs,
        Err(e) if e.code() == Code::Unimplemented => {
            snapshot.problem = Some("Update your machines to see all jobs".to_string());
        }
        Err(e) => snapshot.problem = Some(e.message().to_string()),
    }
    for (info, version) in known.nodes.into_iter().zip(versions) {
        let version = version.await.ok().flatten();
        snapshot.nodes.push(Node { info, version });
    }
    let total = snapshot.nodes.len();
    let online = snapshot.nodes.iter().filter(|n| n.version.is_some());
    let online = online.count();
    if snapshot.problem.is_some() && online <= total / 2 {
        snapshot.problem = Some(format!(
            "Only {online} of {total} machines answer, but more than half are needed. \
             Turn the others on, or remove one that is gone for good"
        ));
    }
    snapshot.nodes.sort_by_key(|n| n.info.hostname.clone());
    Ok(snapshot)
}
