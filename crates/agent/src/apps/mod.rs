mod compose;
pub mod copies;
pub mod data;
pub mod run;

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

use crate::{
    apps::{compose::Compose, data::AppData},
    defines::SYNC_TIMEOUT_SECS,
    node::state::NodeState,
};

const CHECK_INTERVAL: Duration = Duration::from_secs(10);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(300);
const FENCE_INTERVAL: Duration = Duration::from_secs(5);

/// Healthy for this long means that the last restart helped
const RECOVERED: Duration = Duration::from_secs(600);

struct Retry {
    deployment: String,
    failures: u32,
    at: Instant,
}

/// Restarts of one unhealthy service
struct Restarts {
    count: u32,
    last: Instant,
}

impl Restarts {
    fn may_restart(&self) -> bool {
        self.last.elapsed() >= retry_delay(self.count)
    }
}

/// Restarting does not help after this time, so the app should try another node
const GIVE_UP: Duration = Duration::from_secs(600);

/// A service that crashes in a loop also runs for a moment
const STABLE: Duration = Duration::from_secs(120);

/// Time in which an app was never stable
struct Trouble {
    deployment: String,
    since: Instant,
    last: Instant,
}

/// Returns whether to give up on running the app here
fn track_trouble(
    troubles: &mut HashMap<String, Trouble>,
    id: &str,
    deployment: &str,
    is_broken: Option<bool>,
) -> bool {
    if troubles.get(id).is_some_and(|t| {
        t.deployment != deployment || is_broken == Some(false) && t.last.elapsed() >= STABLE
    }) {
        troubles.remove(id);
    }
    if is_broken == Some(true) {
        let now = Instant::now();
        let trouble = troubles.entry(id.to_string()).or_insert(Trouble {
            deployment: deployment.to_string(),
            since: now,
            last: now,
        });
        trouble.last = now;
    }
    (troubles.get(id)).is_some_and(|t| t.since.elapsed() >= GIVE_UP)
}

/// App and service name
type ServiceKey = (String, String);

/// Count restarts and forget them once a service has recovered
fn track_restarts(
    restarts: &mut HashMap<ServiceKey, Restarts>,
    id: &str,
    restarted: Vec<String>,
    services: &mut [ServiceReport],
) {
    for name in restarted {
        let entry = restarts.entry((id.to_string(), name)).or_insert(Restarts {
            count: 0,
            last: Instant::now(),
        });
        entry.count += 1;
        entry.last = Instant::now();
    }
    restarts.retain(|(app, name), r| {
        app != id
            || services.iter_mut().any(|s| {
                let recovered = s.health == "healthy" && r.last.elapsed() > RECOVERED;
                if s.name != *name || recovered {
                    return false;
                }
                s.restarts = r.count;
                true
            })
    });
}

struct Update {
    services: Vec<ServiceReport>,
    restarted: Vec<String>,
    /// Not known while it starts
    is_broken: Option<bool>,
}

impl From<Vec<ServiceReport>> for Update {
    fn from(services: Vec<ServiceReport>) -> Self {
        Self {
            services,
            restarted: vec![],
            is_broken: None,
        }
    }
}

/// Unique for each deploy, since bundles start with a random nonce
pub fn deployment(app: &App) -> String {
    secrets::deployment(&app.bundle)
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

/// Contains the ID of the last restore that is complete
fn restored_marker(root: &Path, id: &str) -> PathBuf {
    root.join(format!("{}.restored", id))
}

/// Whether the data of an app still has to be brought back from a copy
pub fn needs_restore(root: &Path, app: &App) -> bool {
    app.restore.is_some_and(|r| {
        let done = fs::read_to_string(restored_marker(root, &app.id));
        done.ok() != Some(r.id.to_string())
    })
}

fn empty_marker(root: &Path, id: &str) -> PathBuf {
    root.join(format!("{}.empty", id))
}

/// Whether an app that has to start empty was not checked for older volumes yet
pub fn needs_empty_check(root: &Path, app: &App) -> bool {
    let checked = fs::read_to_string(empty_marker(root, &app.id));
    app.empty && checked.ok() != Some(app.created_ms.to_string())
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

/// Stop cut off apps in time, even while they are deployed or their data is copied
pub async fn stop_cut_off_apps(state: Arc<RwLock<NodeState>>) {
    let mut stopped: HashSet<String> = HashSet::new();
    loop {
        tokio::time::sleep(FENCE_INTERVAL).await;
        let (root, port, ids) = {
            let s = state.read().await;
            let apps = s.orchestrator.apps.values();
            let apps = apps.filter(|a| a.node_id == s.raft.node_id && s.is_cut_off(a));
            let ids: HashSet<String> = apps.map(|a| a.id.clone()).collect();
            (s.apps_dir(), s.port, ids)
        };
        let mut tasks = JoinSet::new();
        for id in &ids {
            if !stopped.contains(id) {
                tracing::warn!(app = %id, "Lost contact with the majority, stopping app");
            }
            let compose = compose(&root, port, id);
            let id = id.clone();
            tasks.spawn(async move {
                if let Err(e) = compose.stop_quickly().await {
                    tracing::warn!(app = %id, "Could not stop app: {}", e);
                }
            });
        }
        tasks.join_all().await;
        stopped = ids;
    }
}

/// Keep the apps of this node running
pub async fn run_apps(state: Arc<RwLock<NodeState>>, token: Token) {
    let mut last_version = None;
    let mut last_check = Instant::now();
    let mut busy: HashSet<String> = HashSet::new();
    let mut retries: HashMap<String, Retry> = HashMap::new();
    let mut restarts: HashMap<ServiceKey, Restarts> = HashMap::new();
    let mut troubles: HashMap<String, Trouble> = HashMap::new();
    let mut tasks = JoinSet::new();

    loop {
        tokio::time::sleep(Duration::from_secs(1)).await;

        while let Some(result) = tasks.try_join_next() {
            let (id, deployment, result): (String, String, Result<Update, String>) = match result {
                Ok(done) => done,
                Err(e) => {
                    tracing::error!("App task panicked: {}", e);
                    busy.clear();
                    continue;
                }
            };
            busy.remove(&id);
            let removed = deployment.is_empty();
            let is_broken = result.as_ref().map_or(Some(true), |u| u.is_broken);
            let failing = !removed && track_trouble(&mut troubles, &id, &deployment, is_broken);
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
                            deployment: deployment.clone(),
                            failures,
                            at,
                        },
                    );
                    e.clone()
                }
            };
            let services = result.ok().map(|mut update| {
                track_restarts(&mut restarts, &id, update.restarted, &mut update.services);
                update.services
            });
            let mut s = state.write().await;
            // Not on this node anymore
            if removed && error.is_empty() {
                s.app_reports.remove(&id);
                continue;
            }
            let node_id = s.raft.node_id.clone();
            let services = services.unwrap_or_else(|| {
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
                    failing,
                    deployment,
                },
            );
        }

        let (root, port, wanted, saved, cut_off) = {
            let s = state.read().await;
            let ready = s.last_synced.is_some()
                || matches!(s.raft.role, Role::Leader)
                || s.uptime_secs() > SYNC_TIMEOUT_SECS;
            let version = Some(s.raft.data_version);
            let is_saved = s.saved_version() >= s.raft.data_version;
            let is_new = is_saved && version != last_version;
            if !ready || (!is_new && last_check.elapsed() < CHECK_INTERVAL) {
                continue;
            }
            if is_saved {
                last_version = version;
            }
            last_check = Instant::now();
            let wanted: BTreeMap<String, App> = s
                .orchestrator
                .apps
                .values()
                .filter(|app| app.node_id == s.raft.node_id)
                .map(|app| (app.id.clone(), app.clone()))
                .collect();
            let saved = (!is_saved).then(|| s.saved_apps.clone());
            let cut_off = wanted.values().filter(|app| s.is_cut_off(app));
            let cut_off: HashSet<String> = cut_off.map(|app| app.id.clone()).collect();
            (s.apps_dir(), s.port, wanted, saved, cut_off)
        };

        let mut ids: HashSet<String> = local_apps(&root).into_iter().collect();
        ids.extend(wanted.keys().cloned());
        // An app that moved before it was deployed here leaves no files
        troubles.retain(|id, _| ids.contains(id));
        {
            let mut guard = state.write().await;
            let s = &mut *guard;
            s.app_reports
                .retain(|id, r| r.node_id != s.raft.node_id || ids.contains(id));
        }
        for id in ids {
            let mut app = wanted.get(&id).cloned();
            // Otherwise a crash could bring back an app whose data is already deleted
            if let Some(saved) = &saved
                && !app.as_ref().is_some_and(|a| saved.contains(a))
            {
                continue;
            }
            let is_cut_off = cut_off.contains(&id);
            if let Some(app) = app.as_mut().filter(|_| is_cut_off) {
                app.running = false;
            }
            let mut deployment = app.as_ref().map(deployment).unwrap_or_default();
            let is_restoring = app.as_ref().is_some_and(|a| needs_restore(&root, a));
            if is_restoring {
                // Problems with the copy do not count once the data is there
                deployment.push_str(" restore");
            }
            let waiting = retries
                .get(&id)
                .is_some_and(|r| r.deployment == deployment && r.at > Instant::now());
            if app.as_ref().is_none_or(|a| !a.running) {
                troubles.remove(&id);
            }
            if waiting && !is_cut_off || busy.contains(&id) {
                continue;
            }
            // Its data is being copied
            let Ok(lock) = state.write().await.app_lock(&id).try_lock_owned() else {
                continue;
            };
            busy.insert(id.clone());
            let restarted_lately: HashSet<String> = restarts
                .iter()
                .filter(|((app, _), r)| *app == id && !r.may_restart())
                .map(|((_, name), _)| name.clone())
                .collect();
            let (root, token) = (root.clone(), token.clone());
            let restore_failed = is_restoring && state.read().await.copy_errors.contains_key(&id);
            tasks.spawn(async move {
                let _lock = lock;
                let mut result =
                    update(&root, port, &token, &id, app.as_ref(), &restarted_lately).await;
                if restore_failed && let Ok(update) = &mut result {
                    update.is_broken = Some(true);
                }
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
    restarted_lately: &HashSet<String>,
) -> Result<Update, String> {
    let compose = compose(root, port, id);
    let marker = marker(root, id);

    let Some(app) = app else {
        tracing::info!(app = %id, "Removing app");
        compose.down().await?;
        let _ = fs::remove_dir_all(root.join(id));
        fs::remove_file(marker).map_err(|e| e.to_string())?;
        return Ok(vec![].into());
    };

    if needs_restore(root, app) {
        return Ok(vec![].into());
    }
    let data = AppData::new(root, port, id);
    if needs_empty_check(root, app) {
        if let Err(e) = data.make_room().await {
            // Volumes in use cannot be deleted
            compose.down().await?;
            return Err(e);
        }
        fs::write(empty_marker(root, id), app.created_ms.to_string()).map_err(|e| e.to_string())?;
    }
    data.claim_spare(app).await?;

    let mut services = compose.services().await?;
    if services.iter().any(|s| s.state == "paused") {
        // The agent stopped while it copied the app
        compose.unpause().await?;
        services = compose.services().await?;
    }
    if !app.running {
        if is_running(&services) {
            tracing::info!(app = %id, "Stopping app");
            compose.stop().await?;
        }
        return compose.services().await.map(Update::from);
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
        return compose.services().await.map(Update::from);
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
        return Ok(Update {
            is_broken: Some(true),
            ..compose.services().await?.into()
        });
    }

    let is_broken = is_broken(&services, &config.always_running);
    // Docker only restarts services that stop
    let unhealthy: Vec<String> = services
        .iter()
        .filter(|s| s.health == "unhealthy" && s.state == "running")
        .filter(|s| config.always_running.contains(&s.name) && !restarted_lately.contains(&s.name))
        .map(|s| s.name.clone())
        .collect();
    if unhealthy.is_empty() {
        return Ok(Update {
            is_broken,
            ..services.into()
        });
    }
    for name in &unhealthy {
        tracing::warn!(app = %id, service = %name, "Service is unhealthy, restarting it");
        compose.restart(name).await?;
    }
    Ok(Update {
        services: compose.services().await?,
        restarted: unhealthy,
        is_broken,
    })
}

fn is_running(services: &[ServiceReport]) -> bool {
    services
        .iter()
        .any(|s| s.state != "exited" && s.state != "created")
}

fn is_broken(services: &[ServiceReport], always_running: &[String]) -> Option<bool> {
    let mut services = services.iter().filter(|s| always_running.contains(&s.name));
    let is_bad = |s: &ServiceReport| s.state != "running" || s.health == "unhealthy";
    if services.clone().any(is_bad) {
        Some(true)
    } else if services.any(|s| s.health == "starting") {
        None
    } else {
        Some(false)
    }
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

    #[test]
    fn app_fails_if_it_is_never_stable() {
        let mut troubles = HashMap::new();
        let mut track = |deployment: &str, is_broken, minutes: u64| {
            for t in troubles.values_mut() {
                let t: &mut Trouble = t;
                t.since -= Duration::from_secs(minutes * 60);
                t.last -= Duration::from_secs(minutes * 60);
            }
            track_trouble(&mut troubles, "app", deployment, is_broken)
        };
        assert!(!track("1", Some(true), 0));
        // A moment without problems and starting do not count
        assert!(!track("1", Some(false), 1));
        assert!(!track("1", Some(true), 1));
        assert!(!track("1", None, 5));
        assert!(track("1", Some(true), 4));

        assert!(!track("2", Some(true), 0));
        assert!(!track("2", Some(false), 3));
        assert!(!track("2", Some(true), 60));
    }

    #[test]
    fn restarts_are_counted_until_the_service_recovers() {
        let mut restarts = HashMap::new();
        let key = ("app".to_string(), "web".to_string());
        let mut services = [ServiceReport {
            name: "web".to_string(),
            health: "healthy".to_string(),
            ..Default::default()
        }];
        let web = || vec!["web".to_string()];
        track_restarts(&mut restarts, "app", web(), &mut services);
        track_restarts(&mut restarts, "app", web(), &mut services);
        assert_eq!(services[0].restarts, 2);
        assert!(!restarts[&key].may_restart());

        // Other apps do not change the count
        track_restarts(&mut restarts, "other", vec![], &mut []);
        restarts.get_mut(&key).unwrap().last -= Duration::from_secs(60);
        assert!(restarts[&key].may_restart());
        track_restarts(&mut restarts, "app", vec![], &mut services);
        assert_eq!(restarts[&key].count, 2);

        restarts.get_mut(&key).unwrap().last -= RECOVERED;
        track_restarts(&mut restarts, "app", vec![], &mut services);
        assert!(restarts.is_empty());
    }
}
