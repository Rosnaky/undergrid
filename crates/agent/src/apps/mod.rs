mod compose;

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use mesh::{
    auth::Token,
    secrets,
    undergrid::{App, AppReport, ServiceReport},
};
use raft::Role;
use tokio::{sync::RwLock, task::JoinSet};

use crate::{apps::compose::Compose, node::state::NodeState};

const CHECK_INTERVAL: Duration = Duration::from_secs(10);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(300);

/// Time to find the cluster after a restart, since an app may have moved
const SYNC_TIMEOUT_SECS: u64 = 60;

struct Retry {
    deployment: String,
    failures: u32,
    at: Instant,
}

/// Unique for each deploy, since bundles start with a random nonce
fn deployment(app: &App) -> String {
    app.bundle
        .iter()
        .take(24)
        .map(|b| format!("{:02x}", b))
        .collect()
}

fn retry_delay(failures: u32) -> Duration {
    (CHECK_INTERVAL * 2u32.pow(failures.min(10))).min(MAX_RETRY_DELAY)
}

fn compose(root: &Path, port: u16, id: &str) -> Compose {
    // Nodes on the same machine share Docker
    Compose::new(format!("undergrid-{}-{}", port, id), root.join(id))
}

/// Contains the running deployment, exists as long as there may be containers
fn marker(root: &Path, id: &str) -> PathBuf {
    root.join(format!("{}.deployed", id))
}

fn local_apps(root: &Path) -> Vec<String> {
    fs::read_dir(root)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|e| {
            let name = e.file_name().into_string().ok()?;
            name.strip_suffix(".deployed").map(String::from)
        })
        .collect()
}

/// Find mistakes in the compose file before an app is accepted
pub async fn check(token: &Token, root: &Path, app: &App) -> Result<(), String> {
    let bundle = secrets::open(token, &app.id, &app.bundle)?;
    let name = format!("check-{}", uuid::Uuid::new_v4());
    let dir = root.join(&name);
    let compose = Compose::new(name, dir.clone());
    let result = match compose.unpack(&bundle).await {
        Ok(()) => compose.config().await.map(|_| ()),
        Err(e) => Err(e),
    };
    let _ = fs::remove_dir_all(dir);
    result
}

pub async fn logs(root: &Path, port: u16, id: &str, service: &str) -> Result<String, String> {
    compose(root, port, id).logs(service).await
}

/// Keep the apps of this node running
pub async fn run_apps(state: Arc<RwLock<NodeState>>, token: Token) {
    let mut last_version = None;
    let mut last_check = Instant::now();
    let mut busy: HashSet<String> = HashSet::new();
    let mut retries: HashMap<String, Retry> = HashMap::new();
    let mut tasks = JoinSet::new();

    loop {
        tokio::time::sleep(Duration::from_secs(1)).await;

        while let Some(result) = tasks.try_join_next() {
            let (id, deployment, result): (String, String, Result<Vec<ServiceReport>, String>) =
                match result {
                    Ok(done) => done,
                    Err(e) => {
                        tracing::error!("App task panicked: {}", e);
                        busy.clear();
                        continue;
                    }
                };
            busy.remove(&id);
            let removed = deployment.is_empty();
            let error = match &result {
                Ok(_) => {
                    retries.remove(&id);
                    String::new()
                }
                Err(e) => {
                    tracing::warn!(app = %id, "App has a problem: {}", e);
                    let failures = retries.get(&id).map_or(0, |r| r.failures) + 1;
                    let at = Instant::now() + retry_delay(failures);
                    retries.insert(
                        id.clone(),
                        Retry {
                            deployment,
                            failures,
                            at,
                        },
                    );
                    e.clone()
                }
            };
            let mut s = state.write().await;
            // Not on this node anymore
            if removed && error.is_empty() {
                s.app_reports.remove(&id);
                continue;
            }
            let node_id = s.raft.node_id.clone();
            let services = result.unwrap_or_else(|_| {
                let old = s.app_reports.remove(&id);
                old.map(|r| r.services).unwrap_or_default()
            });
            s.app_reports.insert(
                id.clone(),
                AppReport {
                    app_id: id,
                    node_id,
                    services,
                    error,
                },
            );
        }

        let (root, port, wanted) = {
            let s = state.read().await;
            let ready = s.synced
                || matches!(s.raft.role, Role::Leader)
                || s.uptime_secs() > SYNC_TIMEOUT_SECS;
            let version = Some(s.raft.data_version);
            if !ready || (version == last_version && last_check.elapsed() < CHECK_INTERVAL) {
                continue;
            }
            last_version = version;
            last_check = Instant::now();
            let wanted: BTreeMap<String, App> = s
                .orchestrator
                .apps
                .values()
                .filter(|app| app.node_id == s.raft.node_id)
                .map(|app| (app.id.clone(), app.clone()))
                .collect();
            (s.apps_dir(), s.port, wanted)
        };

        let mut ids: HashSet<String> = local_apps(&root).into_iter().collect();
        ids.extend(wanted.keys().cloned());
        for id in ids {
            let app = wanted.get(&id).cloned();
            let deployment = app.as_ref().map(deployment).unwrap_or_default();
            let waiting = retries
                .get(&id)
                .is_some_and(|r| r.deployment == deployment && r.at > Instant::now());
            if waiting || !busy.insert(id.clone()) {
                continue;
            }
            let (root, token) = (root.clone(), token.clone());
            tasks.spawn(async move {
                let result = update(&root, port, &token, &id, app.as_ref()).await;
                (id, deployment, result)
            });
        }
    }
}

/// Bring the containers of an app into the wanted state
async fn update(
    root: &Path,
    port: u16,
    token: &Token,
    id: &str,
    app: Option<&App>,
) -> Result<Vec<ServiceReport>, String> {
    let compose = compose(root, port, id);
    let marker = marker(root, id);

    let Some(app) = app else {
        tracing::info!(app = %id, "Removing app");
        compose.down().await?;
        let _ = fs::remove_dir_all(root.join(id));
        fs::remove_file(marker).map_err(|e| e.to_string())?;
        return Ok(vec![]);
    };

    let services = compose.services().await?;
    if !app.running {
        if services
            .iter()
            .any(|s| s.state != "exited" && s.state != "created")
        {
            tracing::info!(app = %id, "Stopping app");
            compose.stop().await?;
        }
        return compose.services().await;
    }

    let deployment = deployment(app);
    if fs::read_to_string(&marker).ok().as_ref() != Some(&deployment) {
        tracing::info!(app = %id, "Deploying app");
        let bundle = secrets::open(token, id, &app.bundle)?;
        compose.unpack(&bundle).await?;
        fs::write(&marker, "").map_err(|e| e.to_string())?;
        let config = compose.config().await?;
        compose.pull(&config).await?;
        compose.up(&config, true).await?;
        fs::write(&marker, deployment).map_err(|e| e.to_string())?;
        return compose.services().await;
    }

    let config = compose.config().await?;
    let missing = config.always_running.iter().any(|name| {
        !services
            .iter()
            .any(|s| s.name == *name && (s.state == "running" || s.state == "restarting"))
    });
    if missing {
        tracing::info!(app = %id, "Starting app");
        compose.up(&config, false).await?;
        return compose.services().await;
    }
    Ok(services)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn broken_apps_are_retried_less_often() {
        assert_eq!(retry_delay(1), Duration::from_secs(20));
        assert_eq!(retry_delay(3), Duration::from_secs(80));
        assert_eq!(retry_delay(100), MAX_RETRY_DELAY);
    }
}
