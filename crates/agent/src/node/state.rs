use std::{
    collections::{HashMap, HashSet},
    io,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime},
};

use mesh::undergrid::{
    App, AppReport, CopyInfo, CopySource, JobSnapshot, NodeCopies, NodeInfo, ReplicateJobsRequest,
    ResourceSnapshot,
};
use raft::{DataVersion, RaftNode, Role};
use runtime::job::Job;
use scheduler::NodeResources;
use tokio::{
    sync::{Mutex, RwLock},
    time::Instant,
};

use crate::{
    apps::deployment,
    config::DEFAULT_COPY_SPACE_GB,
    defines::{DISK_TIMEOUT, QUORUM_TIMEOUT_MS, SYNC_TIMEOUT_SECS},
    node::storage::Storage,
    orchestrator::{Orchestrator, now_ms},
    system::SystemSnapshot,
};

/// Longer than QUORUM_TIMEOUT_MS and than handling the messages from before a sleep
const WAKE_DELAY: Duration = Duration::from_secs(4);

/// A node that slept for longer does not take over the apps of the other one
const MAX_SLEEP: Duration = Duration::from_secs(5 * 60);

fn today() -> u64 {
    now_ms() / (24 * 60 * 60 * 1000)
}

/// Copies of apps on each node, only up to date on the leader
#[derive(Default)]
pub struct ClusterCopies {
    pub term: u64,
    pub nodes: HashMap<String, NodeCopies>,
}

fn fits(node: &NodeResources, app: &App) -> bool {
    node.available_cpu >= app.cpu_cores
        && node.available_memory_bytes >= app.memory_bytes
        && node.available_disk_bytes >= app.disk_bytes
        && (!app.gpu || node.available_gpu > 0)
}

pub struct NodeState {
    pub hostname: String,
    pub bind_address: String,
    pub port: u16,
    pub started_at: Instant,
    pub last_snapshot: Option<SystemSnapshot>,
    pub peer_resources: HashMap<String, SystemSnapshot>, // node_id -> latest snapshot
    pub running_tasks: Vec<String>,
    pub app_reports: HashMap<String, AppReport>, // app_id -> latest report
    app_locks: HashMap<String, Arc<Mutex<()>>>,
    pub copies: ClusterCopies,
    pub copy_errors: HashMap<String, String>, // app_id -> why there is no new copy
    pub copy_limit: u64,
    pub changed_apps: HashSet<String>, // got new files, maybe while they were stopped
    pub moving_apps: HashMap<String, String>, // app_id -> node it moves to, as its own cannot run it
    pub refused_moves: HashMap<(String, String), (std::time::Instant, String)>, // deployment and node_id -> reason
    /// Last contact with a majority that has the same jobs and apps
    pub last_synced: Option<(SystemTime, Instant)>,
    woke_at: Option<Instant>,
    pub recoveries: HashMap<String, String>, // app_id -> when it starts on another node
    pub replicated: HashMap<String, DataVersion>, // node_id -> version of its jobs
    pub replicating: HashSet<String>,        // node_ids being updated
    cluster_id: Option<String>,
    pub raft: RaftNode,
    pub orchestrator: Orchestrator,
    storage: Option<Arc<Mutex<Storage>>>,
    saved_term: u64,
    saved_version: DataVersion,
    pub saved_apps: Vec<App>,
    pub unsaved_since: Option<Instant>, // since when nothing could be saved
    data_dir: PathBuf,
}

/// Must succeed before other nodes rely on the state. The disk can be slow, so the state is only
/// locked to read what to write
pub async fn save(state: &RwLock<NodeState>) -> io::Result<()> {
    let Some(storage) = state.read().await.storage.clone() else {
        state.write().await.complete_jobs();
        return Ok(());
    };
    // Locked before the state is read, so that an older state never replaces a newer one
    let mut storage = storage.lock_owned().await;
    let (snapshot, term, version, apps) = {
        let mut s = state.write().await;
        s.complete_jobs();
        s.unsaved_since.get_or_insert_with(Instant::now);
        let snapshot = storage.snapshot(&s.raft, || s.jobs_request());
        let version = s.raft.data_version;
        let apps = (version != s.saved_version)
            .then(|| s.orchestrator.apps.values().cloned().collect::<Vec<_>>());
        (snapshot, s.raft.term, version, apps)
    };
    // The next save has to wait until the state knows about this one
    let (result, _storage) = tokio::task::spawn_blocking(move || (storage.save(snapshot), storage))
        .await
        .map_err(io::Error::other)?;
    result?;
    let mut s = state.write().await;
    s.unsaved_since = None;
    s.saved_term = term;
    s.saved_version = version;
    if let Some(apps) = apps {
        s.saved_apps = apps;
    }
    Ok(())
}

impl NodeState {
    pub fn new(
        node_id: String,
        hostname: String,
        bind_address: String,
        port: u16,
        orchestrator: Orchestrator,
    ) -> Self {
        NodeState {
            hostname,
            bind_address,
            port,
            started_at: Instant::now(),
            last_snapshot: None,
            peer_resources: HashMap::new(),
            running_tasks: Vec::new(),
            app_reports: HashMap::new(),
            app_locks: HashMap::new(),
            copies: ClusterCopies::default(),
            copy_errors: HashMap::new(),
            copy_limit: DEFAULT_COPY_SPACE_GB * 1_000_000_000,
            changed_apps: HashSet::new(),
            moving_apps: HashMap::new(),
            refused_moves: HashMap::new(),
            last_synced: None,
            woke_at: None,
            recoveries: HashMap::new(),
            replicated: HashMap::new(),
            replicating: HashSet::new(),
            cluster_id: None,
            raft: RaftNode::new(node_id.clone(), Vec::new()),
            orchestrator,
            storage: None,
            saved_term: 0,
            saved_version: DataVersion::default(),
            saved_apps: Vec::new(),
            unsaved_since: None,
            data_dir: std::env::temp_dir(),
        }
    }

    /// Restore the state saved in `dir` and keep saving to it
    pub fn load(&mut self, dir: &Path) -> io::Result<()> {
        let (storage, jobs) = Storage::open(dir, self.port, &mut self.raft)?;
        let is_local = self.bind_address.starts_with("127.");
        if let Some(peer) = self
            .raft
            .peers
            .iter()
            .find(|p| is_local && !self.can_reach(&p.ip_address))
        {
            return Err(io::Error::other(format!(
                "This node only has the address {}, but its cluster has nodes on other machines like {} ({}). \
                 Start Tailscale, or use --bind with an address they can reach. \
                 If all of them are gone for good, delete {}",
                self.bind_address,
                peer.hostname,
                peer.ip_address,
                dir.join(format!("raft-{}.json", self.port)).display()
            )));
        }
        if let Some(request) = jobs {
            self.cluster_id = Some(request.cluster_id).filter(|id| !id.is_empty());
            let jobs = request
                .jobs
                .into_iter()
                .map(Job::try_from)
                .collect::<Result<_, _>>()
                .map_err(io::Error::other)?;
            self.saved_apps = request.apps.clone();
            self.orchestrator.restore(jobs, request.apps);
        }
        self.storage = Some(Arc::new(Mutex::new(storage)));
        self.saved_term = self.raft.term;
        self.saved_version = self.raft.data_version;
        self.data_dir = dir.to_path_buf();
        Ok(())
    }

    /// 127.0.0.1 is a different machine for every node
    pub fn can_reach(&self, ip: &str) -> bool {
        ip.starts_with("127.") == self.bind_address.starts_with("127.")
    }

    pub fn apps_dir(&self) -> PathBuf {
        self.data_dir.join(format!("apps-{}", self.port))
    }

    pub fn copies_dir(&self) -> PathBuf {
        self.data_dir.join(format!("copies-{}", self.port))
    }

    /// None if the node is not in the cluster
    pub fn hostname_and_addr(&self, node_id: &str) -> Option<(String, String)> {
        if node_id == self.raft.node_id {
            let addr = format!("http://{}:{}", self.bind_address, self.port);
            return Some((self.hostname.clone(), addr));
        }
        let peer = self.raft.peers.iter().find(|p| p.node_id == node_id)?;
        Some((peer.hostname.clone(), peer.addr()))
    }

    /// Call after contact with a majority that has the same jobs and apps
    pub fn record_contact(&mut self) {
        if self.raft.peers.len() > 1 {
            self.raft.last_day_of_three = today();
        }
        if let Some((time, instant)) = self.last_synced {
            // Instant stops during sleep. The first messages after it can be from before
            let slept = time.elapsed().unwrap_or_default();
            if slept.saturating_sub(instant.elapsed()) > Duration::from_secs(5) {
                let woke_at = *self.woke_at.get_or_insert_with(Instant::now);
                if woke_at.elapsed() < WAKE_DELAY {
                    return;
                }
            }
        }
        self.woke_at = None;
        self.last_synced = Some((SystemTime::now(), Instant::now()));
    }

    /// Whether there are at most two nodes. A third one can be asleep and come back.
    /// shortcut: it only counts for a day, save which nodes are gone if they sleep for longer
    pub fn is_small(&self) -> bool {
        self.raft.peers.len() < 2 && self.raft.last_day_of_three + 1 < today()
    }

    /// Whether the other nodes may soon start this app, since they do not reach this one
    pub fn is_cut_off(&self, app: &App) -> bool {
        let Some(minutes) = app.auto_recover_minutes else {
            return false;
        };
        // Two nodes cannot tell which of them is cut off
        if self.is_small() {
            return false;
        }
        // One minute to stop the app
        let limit = Duration::from_secs(60 * u64::from(minutes.saturating_sub(1)));
        match self.since_contact() {
            Some(time) => time >= limit,
            None => self.uptime_secs() > SYNC_TIMEOUT_SECS,
        }
    }

    fn since_contact(&self) -> Option<Duration> {
        // The clock can be set back, but only it notices when a virtual machine like WSL slept
        let (time, instant) = self.last_synced?;
        Some(instant.elapsed().max(time.elapsed().unwrap_or_default()))
    }

    /// Whether this node was running since its last contact. Otherwise it may have missed
    /// newer apps
    pub fn was_awake(&self) -> bool {
        self.last_synced.is_some_and(|(time, instant)| {
            let slept = time.elapsed().unwrap_or_default();
            slept.saturating_sub(instant.elapsed()) < MAX_SLEEP
        })
    }

    /// Whether a message of the leader counts as contact. After a longer time without it,
    /// this node needs the newest apps first, since they may have started elsewhere
    pub fn is_up_to_date(&self, version: DataVersion) -> bool {
        self.raft.data_version >= version
            || (self.since_contact()).is_some_and(|t| t.as_secs() < SYNC_TIMEOUT_SECS)
    }

    /// Whether the node of an app can still hear that it has to stop the app earlier
    pub fn can_set_recovery(&self, app: &App) -> bool {
        let Some(old) = self.orchestrator.apps.get(&app.id) else {
            return true;
        };
        let is_earlier = app
            .auto_recover_minutes
            .is_some_and(|new| old.auto_recover_minutes.is_none_or(|old| new < old));
        let timeout = Duration::from_millis(QUORUM_TIMEOUT_MS);
        let mut peers = self.raft.peers.iter();
        !is_earlier
            || old.node_id.is_empty()
            || old.node_id == self.raft.node_id
            || peers.any(|p| p.node_id == old.node_id && p.last_seen.elapsed() < timeout)
    }

    /// ID of the node with this hostname or ID
    pub fn find_node(&self, name: &str) -> Result<String, String> {
        let members = self.members().into_iter();
        let mut found = members.filter(|n| n.hostname == name || n.node_id == name);
        match (found.next(), found.next()) {
            (Some(node), None) => Ok(node.node_id),
            (None, _) => Err(format!("No node {} is online", name)),
            _ => Err("Several nodes have this name, use the node ID".to_string()),
        }
    }

    /// Copies on online nodes, as far as they have told this leader
    pub fn copy_sources(&self, own_copies: Vec<CopyInfo>) -> Vec<CopySource> {
        let own_id = &self.raft.node_id;
        let own = (own_id, own_copies);
        let others = self.copies.nodes.iter();
        others
            .filter(|(id, _)| self.copies.term == self.raft.term && *id != own_id)
            .map(|(id, node)| (id, node.copies.clone()))
            .chain([own])
            .filter_map(|(id, copies)| Some((self.hostname_and_addr(id)?, copies)))
            .flat_map(|((hostname, address), copies)| {
                copies.into_iter().map(move |copy| CopySource {
                    copy: Some(copy),
                    hostname: hostname.clone(),
                    address: address.clone(),
                })
            })
            .collect()
    }

    /// Whether all online nodes have told this leader about their copies
    pub fn knows_all_copies(&self) -> bool {
        let mut peers = self.raft.peers.iter();
        peers.all(|p| self.knows_copies_of(&p.node_id))
    }

    pub fn knows_copies_of(&self, node_id: &str) -> bool {
        self.copies.term == self.raft.term && self.copies.nodes.contains_key(node_id)
    }

    /// Whether a node refuses the data of an app because of old volumes
    pub fn has_older_data(&self, node_id: &str, app_id: &str) -> bool {
        let node = self.copies.nodes.get(node_id);
        node.is_some_and(|n| n.older_data.iter().any(|id| id == app_id))
    }

    /// Nodes with jobs of another cluster must not join, one side would lose them
    pub fn cluster_id(&self) -> Option<&String> {
        self.cluster_id
            .as_ref()
            .filter(|_| self.raft.data_version.index > 0 || !self.raft.peers.is_empty())
    }

    /// Returns false if this node belongs to another cluster
    pub fn enter_cluster(&mut self, id: &str) -> bool {
        if id.is_empty() {
            return true;
        }
        if self.cluster_id().is_some_and(|own| own != id) {
            return false;
        }
        self.cluster_id = Some(id.to_string());
        true
    }

    pub fn node_info(&self) -> NodeInfo {
        NodeInfo {
            node_id: self.raft.node_id.clone(),
            hostname: self.hostname.clone(),
            ip_address: self.bind_address.clone(),
            port: self.port as u32,
            resources: self.last_snapshot.as_ref().map(ResourceSnapshot::from),
        }
    }

    /// All peers and this node
    pub fn members(&self) -> Vec<NodeInfo> {
        self.raft
            .peers
            .iter()
            .map(NodeInfo::from)
            .chain([self.node_info()])
            .collect()
    }

    /// Call after each change of the jobs or apps
    pub fn jobs_changed(&mut self) -> DataVersion {
        self.raft.bump_data_version();
        self.complete_jobs();
        self.raft.data_version
    }

    /// Fill in what other nodes need to know about the jobs and apps
    fn complete_jobs(&mut self) {
        // The first job or app starts a cluster
        if self.cluster_id.is_none()
            && self.raft.data_version.index > 0
            && matches!(self.raft.role, Role::Leader)
        {
            self.cluster_id = Some(uuid::Uuid::new_v4().to_string());
        }
        let mut apps = std::mem::take(&mut self.orchestrator.apps);
        for app in apps.values_mut() {
            if let Some((hostname, _)) = self.hostname_and_addr(&app.node_id) {
                app.hostname = hostname;
            }
        }
        self.orchestrator.apps = apps;
    }

    pub fn is_disk_broken(&self) -> bool {
        self.unsaved_since
            .is_some_and(|since| since.elapsed() > DISK_TIMEOUT)
    }

    pub fn is_term_saved(&self) -> bool {
        self.storage.is_none() || self.saved_term >= self.raft.term
    }

    /// Version of the jobs that is still there after a crash
    pub fn saved_version(&self) -> DataVersion {
        match self.storage {
            Some(_) => self.saved_version,
            None => self.raft.data_version,
        }
    }

    pub fn jobs_request(&self) -> ReplicateJobsRequest {
        ReplicateJobsRequest {
            term: self.raft.term,
            leader_id: self.raft.node_id.clone(),
            data_version: Some(self.raft.data_version.into()),
            jobs: self
                .orchestrator
                .jobs
                .values()
                .map(JobSnapshot::from)
                .collect(),
            apps: self.orchestrator.apps.values().cloned().collect(),
            cluster_id: self.cluster_id.clone().unwrap_or_default(),
        }
    }

    pub fn uptime_secs(&self) -> u64 {
        self.started_at.elapsed().as_secs()
    }

    /// Whether a node has the newest jobs and apps
    pub fn is_current(&self, node_id: &str) -> bool {
        let version = self.replicated.get(node_id);
        node_id == self.raft.node_id || version.is_some_and(|v| *v >= self.raft.data_version)
    }

    /// True if a majority has this version of the jobs
    pub fn is_committed(&self, version: DataVersion) -> bool {
        let holders = self
            .raft
            .peers
            .iter()
            .filter(|p| {
                self.replicated
                    .get(&p.node_id)
                    .is_some_and(|v| *v >= version)
            })
            .count();
        holders + 1 >= self.raft.quorum()
    }

    /// Held while the containers or the data of an app change
    pub fn app_lock(&mut self, id: &str) -> Arc<Mutex<()>> {
        self.app_locks.entry(id.to_string()).or_default().clone()
    }

    pub fn all_app_locks(&self) -> Vec<Arc<Mutex<()>>> {
        self.app_locks.values().cloned().collect()
    }

    /// Whether the app does not recover on this node
    pub fn is_failing(&self, app_id: &str, node_id: &str) -> bool {
        let report = self.app_reports.get(app_id);
        let app = self.orchestrator.apps.get(app_id);
        // A new version has to fail first. While a copy is brought back there is more at the end
        report.zip(app).is_some_and(|(r, app)| {
            r.failing && r.node_id == node_id && r.deployment.starts_with(&deployment(app))
        })
    }

    pub fn has_room(&self, node_id: &str, app: &App) -> bool {
        // It may be on its way there already
        let nodes = self.free_resources_without(Some(app));
        nodes.iter().any(|n| n.node_id == node_id && fits(n, app))
    }

    /// Why an app is not on a node with enough room
    pub fn describe_move(&self, app: &App) -> String {
        if self.moving_apps.contains_key(&app.id) {
            return "moving to a node with enough room".to_string();
        }
        let current = deployment(app);
        let mut refused = self.refused_moves.iter();
        match refused.find(|((refused, _), _)| *refused == current) {
            Some((_, (_, e))) => format!("its node has not enough room, but moving failed: {}", e),
            None => "its node has not enough room, moves once another one can take it".to_string(),
        }
    }

    /// Another node that can take an app with its data
    pub fn other_node(&self, app: &App) -> Option<String> {
        let mut nodes = self.free_resources_without(Some(app));
        nodes.retain(|n| {
            let key = (deployment(app), n.node_id.clone());
            // A node that is back may still have the volumes from before the copy was used
            let is_known = app.restore.is_none() || self.knows_copies_of(&n.node_id);
            is_known
                && !self.refused_moves.contains_key(&key)
                && !self.has_older_data(&n.node_id, &app.id)
        });
        self.orchestrator.find_other_node(app, &nodes)
    }

    /// Whether an app has to leave its node to run with new limits.
    /// Fails if no node can run it with them
    pub fn needs_move(&self, new: &App) -> Result<bool, String> {
        let old = self.orchestrator.apps.get(&new.id);
        let Some(old) = old.filter(|a| !a.node_id.is_empty()) else {
            return Ok(false);
        };
        let limits = |a: &App| (a.cpu_cores, a.memory_bytes, a.disk_bytes, a.gpu);
        if limits(new) == limits(old) {
            return Ok(old.needs_move);
        }
        let is_larger = new.cpu_cores > old.cpu_cores
            || new.memory_bytes > old.memory_bytes
            || new.disk_bytes > old.disk_bytes
            || new.gpu && !old.gpu;
        let nodes = self.free_resources_without(Some(old));
        let Some(node) = nodes.iter().find(|n| n.node_id == old.node_id) else {
            if is_larger {
                return Err(format!(
                    "The free resources of {} are not known, so the limits of this app cannot be \
                     raised now",
                    old.hostname
                ));
            }
            return Ok(old.needs_move);
        };
        if fits(node, new) && !(is_larger && old.needs_move) {
            return Ok(false);
        }
        if !is_larger {
            return Ok(old.needs_move);
        }
        let app = App {
            node_id: old.node_id.clone(),
            restore: old.restore,
            ..new.clone()
        };
        if self.other_node(&app).is_none() {
            return Err(format!(
                "{} does not have enough free CPU, memory, disk or a GPU for these limits, \
                 and no other node can take the app",
                old.hostname
            ));
        }
        Ok(true)
    }

    /// Free resources of each node
    pub fn free_resources(&self) -> Vec<NodeResources> {
        self.free_resources_without(None)
    }

    /// As if an app was not there
    fn free_resources_without(&self, app: Option<&App>) -> Vec<NodeResources> {
        let without = app.map(|a| a.id.as_str());
        let mut reserved = self.orchestrator.reserved_resources(without);
        for (id, target) in &self.moving_apps {
            let moving = self.orchestrator.apps.get(id);
            if let Some(app) = moving.filter(|a| a.node_id != *target && Some(&**id) != without) {
                let node = reserved.entry(target).or_default();
                node.0 += app.cpu_cores;
                node.1 = node.1.saturating_add(app.memory_bytes);
                node.2 = node.2.saturating_add(app.disk_bytes);
            }
        }
        self.last_snapshot
            .iter()
            .map(|snapshot| (&self.raft.node_id, snapshot))
            .chain(&self.peer_resources)
            .map(|(node_id, snapshot)| {
                let (cpu, memory, disk) =
                    reserved.get(node_id.as_str()).copied().unwrap_or_default();
                // It uses at most this much
                let (app_memory, app_disk) =
                    app.filter(|a| a.node_id == *node_id).map_or((0, 0), |a| {
                        (a.memory_bytes * u64::from(a.running), a.disk_bytes)
                    });
                // Tasks may not use all of their memory and disk yet
                NodeResources {
                    node_id: node_id.clone(),
                    available_cpu: (snapshot.cpu.cpu_cores as f64 - cpu).max(0.0),
                    available_memory_bytes: snapshot
                        .memory
                        .memory_available_bytes
                        .saturating_add(app_memory)
                        .min(snapshot.memory.memory_total_bytes.saturating_sub(memory)),
                    available_disk_bytes: snapshot
                        .disk
                        .disk_available_bytes
                        .saturating_add(app_disk)
                        .min(snapshot.disk.disk_total_bytes.saturating_sub(disk)),
                    // Apps can share a GPU
                    available_gpu: snapshot.gpu as u32,
                }
            })
            .collect()
    }

    pub fn gather_cluster_resources(&self) -> HashMap<String, &SystemSnapshot> {
        let mut resources = HashMap::new();

        if let Some(ref snapshot) = self.last_snapshot {
            resources.insert(self.raft.node_id.clone(), snapshot);
        }

        for (node_id, snapshot) in &self.peer_resources {
            resources.insert(node_id.clone(), snapshot);
        }

        resources
    }
}
