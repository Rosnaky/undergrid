use std::{
    collections::{HashMap, HashSet},
    io,
    path::{Path, PathBuf},
};

use mesh::undergrid::{AppReport, JobSnapshot, ReplicateJobsRequest};
use raft::{DataVersion, RaftNode};
use runtime::job::Job;
use scheduler::NodeResources;
use tokio::time::Instant;

use crate::{node::storage::Storage, orchestrator::Orchestrator, system::SystemSnapshot};

pub struct NodeState {
    pub hostname: String,
    pub bind_address: String,
    pub port: u16,
    pub started_at: Instant,
    pub last_snapshot: Option<SystemSnapshot>,
    pub peer_resources: HashMap<String, SystemSnapshot>, // node_id -> latest snapshot
    pub running_tasks: Vec<String>,
    pub app_reports: HashMap<String, AppReport>, // app_id -> latest report
    pub synced: bool,                            // has the leader's jobs and apps
    pub replicated: HashMap<String, DataVersion>, // node_id -> version of its jobs
    pub replicating: HashSet<String>,            // node_ids being updated
    pub cluster_id: Option<String>,
    pub raft: RaftNode,
    pub orchestrator: Orchestrator,
    storage: Option<Storage>,
    data_dir: PathBuf,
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
            synced: false,
            replicated: HashMap::new(),
            replicating: HashSet::new(),
            cluster_id: None,
            raft: RaftNode::new(node_id.clone(), Vec::new()),
            orchestrator,
            storage: None,
            data_dir: std::env::temp_dir(),
        }
    }

    /// Restore the state saved in `dir` and keep saving to it
    pub fn load(&mut self, dir: &Path) -> io::Result<()> {
        let (storage, jobs) = Storage::open(dir, self.port, &mut self.raft)?;
        if let Some(request) = jobs {
            let jobs = request
                .jobs
                .into_iter()
                .map(Job::try_from)
                .collect::<Result<_, _>>()
                .map_err(io::Error::other)?;
            self.orchestrator.restore(jobs, request.apps);
        }
        self.storage = Some(storage);
        self.data_dir = dir.to_path_buf();
        Ok(())
    }

    pub fn apps_dir(&self) -> PathBuf {
        self.data_dir.join(format!("apps-{}", self.port))
    }

    /// Must succeed before other nodes rely on the state
    pub fn save(&mut self) -> io::Result<()> {
        // Taken out so that the jobs can be read
        let Some(mut storage) = self.storage.take() else {
            return Ok(());
        };
        let result = storage.save(&self.raft, || self.jobs_request());
        self.storage = Some(storage);
        result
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
        }
    }

    pub fn uptime_secs(&self) -> u64 {
        self.started_at.elapsed().as_secs()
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

    /// Free resources of each node
    pub fn free_resources(&self) -> Vec<NodeResources> {
        let reserved = self.orchestrator.reserved_resources();
        self.last_snapshot
            .iter()
            .map(|snapshot| (&self.raft.node_id, snapshot))
            .chain(&self.peer_resources)
            .map(|(node_id, snapshot)| {
                let (cpu, memory, disk) =
                    reserved.get(node_id.as_str()).copied().unwrap_or_default();
                // Tasks may not use all of their memory and disk yet
                NodeResources {
                    node_id: node_id.clone(),
                    available_cpu: (snapshot.cpu.cpu_cores as f64 - cpu).max(0.0),
                    available_memory_bytes: snapshot
                        .memory
                        .memory_available_bytes
                        .min(snapshot.memory.memory_total_bytes.saturating_sub(memory)),
                    available_disk_bytes: snapshot
                        .disk
                        .disk_available_bytes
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
