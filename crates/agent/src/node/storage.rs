use std::{
    fs::{self, File, OpenOptions},
    io::{self, ErrorKind, Write},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    time::Instant,
};

use mesh::undergrid::ReplicateJobsRequest;
use prost::Message;
use raft::{DataVersion, Peer, RaftNode, Status};
use serde::{Deserialize, Serialize};

#[derive(Default, PartialEq, Serialize, Deserialize)]
struct SavedPeer {
    node_id: String,
    hostname: String,
    ip_address: String,
    port: u32,
}

#[derive(Default, PartialEq, Serialize, Deserialize)]
struct SavedRaft {
    term: u64,
    voted_for: Option<String>,
    #[serde(default)]
    last_day_of_three: u64,
    peers: Vec<SavedPeer>,
}

impl From<&RaftNode> for SavedRaft {
    fn from(raft: &RaftNode) -> Self {
        Self {
            term: raft.term,
            voted_for: raft.voted_for.clone(),
            last_day_of_three: raft.last_day_of_three,
            peers: raft
                .peers
                .iter()
                .map(|p| SavedPeer {
                    node_id: p.node_id.clone(),
                    hostname: p.hostname.clone(),
                    ip_address: p.ip_address.clone(),
                    port: p.port,
                })
                .collect(),
        }
    }
}

/// What has to be written, made while the state is locked
pub struct Snapshot {
    raft: SavedRaft,
    version: DataVersion,
    jobs: Option<ReplicateJobsRequest>,
}

/// Keeps the raft state and the jobs on disk
pub struct Storage {
    // Separate files since the term can change every second
    raft_path: PathBuf,
    jobs_path: PathBuf,
    raft: SavedRaft,
    version: DataVersion,
}

impl Storage {
    /// Read the saved state into `raft` and return the saved jobs
    pub fn open(
        dir: &Path,
        port: u16,
        raft: &mut RaftNode,
    ) -> io::Result<(Self, Option<ReplicateJobsRequest>)> {
        fs::create_dir_all(dir)?;
        let raft_path = dir.join(format!("raft-{}.json", port));
        let jobs_path = dir.join(format!("jobs-{}.bin", port));

        let saved: SavedRaft = match read(&raft_path)? {
            Some(bytes) => serde_json::from_slice(&bytes).map_err(|e| invalid(&raft_path, e))?,
            None => SavedRaft::default(),
        };
        let jobs = read(&jobs_path)?
            .map(|bytes| ReplicateJobsRequest::decode(&bytes[..]))
            .transpose()
            .map_err(|e| invalid(&jobs_path, e))?;
        let version = jobs
            .as_ref()
            .and_then(|j| j.data_version)
            .map(DataVersion::from)
            .unwrap_or_default();

        raft.term = saved.term.max(version.term);
        raft.voted_for = saved.voted_for.clone();
        raft.last_day_of_three = saved.last_day_of_three;
        raft.data_version = version;
        for p in &saved.peers {
            raft.add_peer(Peer {
                node_id: p.node_id.clone(),
                hostname: p.hostname.clone(),
                ip_address: p.ip_address.clone(),
                port: p.port,
                last_seen: Instant::now(),
                status: Status::Operational,
            });
        }

        let storage = Self {
            raft_path,
            jobs_path,
            raft: saved,
            version,
        };
        Ok((storage, jobs))
    }

    pub fn snapshot(
        &self,
        raft: &RaftNode,
        jobs: impl FnOnce() -> ReplicateJobsRequest,
    ) -> Snapshot {
        Snapshot {
            raft: raft.into(),
            version: raft.data_version,
            jobs: (raft.data_version != self.version).then(jobs),
        }
    }

    /// Write what changed since the last save
    pub fn save(&mut self, snapshot: Snapshot) -> io::Result<()> {
        if snapshot.raft != self.raft {
            write(&self.raft_path, &serde_json::to_vec(&snapshot.raft)?)?;
            self.raft = snapshot.raft;
        }
        if let Some(jobs) = snapshot.jobs {
            write(&self.jobs_path, &jobs.encode_to_vec())?;
            self.version = snapshot.version;
        }
        Ok(())
    }
}

fn invalid(path: &Path, e: impl std::fmt::Display) -> io::Error {
    io::Error::new(
        ErrorKind::InvalidData,
        format!("{} is damaged: {}", path.display(), e),
    )
}

fn read(path: &Path) -> io::Result<Option<Vec<u8>>> {
    match fs::read(path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

/// A crash leaves either the old or the new file
fn write(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let partial = path.with_extension("partial");
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&partial)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    fs::rename(&partial, path)?;
    if let Some(dir) = path.parent() {
        File::open(dir)?.sync_all()?;
    }
    Ok(())
}
