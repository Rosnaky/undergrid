use std::{
    collections::{HashMap, HashSet},
    fs,
    time::{Duration, Instant},
};

use mesh::{
    transfer::{next_part, send_part},
    undergrid::{
        App, AppAction, ChangeAppRequest, ChangeAppResponse, CopyInfo, CopySource,
        ForgetNodeRequest, NextCopyRequest, NextCopyResponse, NodeCopies, RemoveAppRequest,
        Restore, RestoreAppRequest, VolumeData, next_copy_response::Order,
        node_agent_server::NodeAgent, volume_data::Part,
    },
};
use raft::Role;
use tokio::sync::mpsc;
use tokio_stream::{Stream, wrappers::ReceiverStream};
use tonic::{Request, Response, Status};

use crate::{
    apps::{
        self,
        copies::{self, Key, key},
        data::AppData,
    },
    node::{discovery::rejoin_removed, state::save},
    orchestrator::now_ms,
    server::{
        app_data::{failed, fill_volumes, no_room, send_volumes},
        node_agent::{NodeAgentService, save_failed},
    },
};

const COPY_INTERVAL: Duration = Duration::from_secs(15 * 60);
const SHARE_INTERVAL: Duration = Duration::from_secs(30);
const RESTORE_RETRY_DELAY: Duration = Duration::from_secs(30);
const REMOVE_TIMEOUT: Duration = Duration::from_secs(10);

pub(super) const COPIES_UNKNOWN: &str =
    "Not all machines have told the leader about their copies yet, try again in a minute";

/// Stops a node that never gets done, e.g. because files cannot be deleted
const MAX_ORDERS: usize = 100;

/// Copying pauses the app, so do not repeat what does not work
const FAILED_COPY_DELAY: Duration = Duration::from_secs(6 * 60 * 60);

/// Last try to copy an app
pub struct Attempt {
    at: Instant,
    /// The app could have changed its data since then
    changed: bool,
    /// Tries in a row
    failures: u32,
    deployment: String,
}

impl Attempt {
    fn is_due(&self, app: &App, interval: Duration) -> bool {
        let wait = match self.failures {
            // It could be fixed now
            1.. if self.deployment != apps::deployment(app) => return true,
            // The first time could be a short problem
            0 | 1 => interval,
            _ => interval.max(FAILED_COPY_DELAY),
        };
        // The data of a stopped app does not change
        self.at.elapsed() >= wait && (app.running || self.changed || self.failures > 0)
    }
}

pub type Attempts = HashMap<Key, Attempt>;

impl NodeAgentService {
    pub async fn run_copies(self) {
        let dir = self.state.read().await.copies_dir();
        for entry in fs::read_dir(dir).into_iter().flatten().flatten() {
            // Not finished before the last restart
            if entry.path().extension().is_some_and(|e| e == "part") {
                let _ = fs::remove_file(entry.path());
            }
        }
        let copy = async {
            let mut attempts = Attempts::new();
            loop {
                tokio::time::sleep(SHARE_INTERVAL).await;
                self.copy_own_apps(&mut attempts, COPY_INTERVAL).await;
            }
        };
        // A download can take hours
        let share = async {
            loop {
                tokio::time::sleep(SHARE_INTERVAL).await;
                self.share_copies().await;
            }
        };
        tokio::join!(copy, share);
    }

    /// Copy the apps of this node that have no recent copy
    pub async fn copy_own_apps(&self, attempts: &mut Attempts, interval: Duration) {
        // After a restart this node may not know yet that an app was recovered elsewhere
        let Ok(known) = self.leader_apps().await else {
            return;
        };
        let known = known.apps;
        let (own_apps, dir) = {
            let s = self.state.read().await;
            let is_own = |app: &App| app.node_id == s.raft.node_id;
            let own = s.orchestrator.apps.values().filter(|app| {
                let mut known = known.iter().filter_map(|k| k.app.as_ref());
                // Do not replace a good copy with the data of a broken app
                is_own(app)
                    && known.any(|k| k.id == app.id && k.created_ms == app.created_ms && is_own(k))
                    && !s.is_failing(&app.id, &app.node_id)
            });
            (own.cloned().collect::<Vec<_>>(), s.copies_dir())
        };
        attempts.retain(|k, _| {
            own_apps
                .iter()
                .any(|a| (&a.id, a.created_ms) == (&k.0, k.1))
        });
        let mut guard = self.state.write().await;
        let s = &mut *guard;
        let (apps, node_id) = (&s.orchestrator.apps, &s.raft.node_id);
        s.copy_errors
            .retain(|id, _| apps.get(id).is_some_and(|a| a.node_id == *node_id));
        drop(guard);
        for app in own_apps {
            let k = (app.id.clone(), app.created_ms);
            let is_due = match attempts.get_mut(&k) {
                Some(attempt) => {
                    let mut s = self.state.write().await;
                    attempt.changed |= app.running | s.changed_apps.remove(&app.id);
                    drop(s);
                    attempt.is_due(&app, interval)
                }
                None => !copies::list(&dir).iter().any(|c| {
                    let age = now_ms().checked_sub(c.taken_ms);
                    key(c) == k && age.is_some_and(|a| (a as u128) < interval.as_millis())
                }),
            };
            if !is_due {
                continue;
            }
            let Ok(_lock) = self.lock_app(&app.id).await else {
                continue;
            };
            // Not started yet
            let Ok((app, data)) = self.own_app(&app.id).await else {
                continue;
            };
            // Wait for the last changes, nothing is copied after that
            if !app.running && data.is_running().await.unwrap_or(true) {
                continue;
            }
            let result = self.take_copy(&app, &data).await;
            let failures = attempts.get(&k).map_or(0, |a| a.failures);
            let attempt = Attempt {
                at: Instant::now(),
                changed: app.running,
                failures: if result.is_ok() { 0 } else { failures + 1 },
                deployment: apps::deployment(&app),
            };
            attempts.insert(k, attempt);
            if let Err(e) = &result {
                tracing::warn!(app = %app.id, "Could not copy app: {}", e);
            }
            self.set_copy_error(&app.id, result.err()).await;
        }
    }

    async fn set_copy_error(&self, id: &str, error: Option<String>) {
        let mut s = self.state.write().await;
        match error {
            Some(e) => s.copy_errors.insert(id.to_string(), e),
            None => s.copy_errors.remove(id),
        };
    }

    /// Save an app and its volumes, the app must be locked
    async fn take_copy(&self, app: &App, data: &AppData) -> Result<(), String> {
        if let Some(path) = data.unnamed_volume().await? {
            return Err(format!(
                "The data in {} would be missing, add a named volume for it in docker-compose.yml",
                path
            ));
        }
        let (dir, limit) = {
            let s = self.state.read().await;
            (s.copies_dir(), s.copy_limit)
        };
        let part = dir.join(format!("{}.own.part", app.id));
        let taken_ms = now_ms();
        let was_running = data.is_running().await?;

        // Like a power cut for the copy, databases can recover from that
        let written = match data.pause().await {
            Ok(()) => {
                let (tx, rx) = mpsc::channel(4);
                let mut stream = ReceiverStream::new(rx);
                let send = async move {
                    let sent = async {
                        send_part(Part::App(app.clone()), &tx, Ok).await?;
                        send_volumes(app, data, &tx, Ok).await
                    };
                    if let Err(e) = sent.await {
                        let _ = tx.try_send(Err(Status::aborted(e)));
                    }
                };
                let write = async {
                    let result = copies::write(&part, &mut stream, limit).await;
                    drop(stream);
                    result
                };
                tokio::join!(send, write).1
            }
            Err(e) => Err(e),
        };
        // A node that is cut off stops its apps, which changes files during the copy
        let stopped = data.is_running().await.map(|r| was_running && !r);
        let resumed = data.unpause().await;

        let result = match (written, resumed, stopped) {
            (Ok(_), Ok(()), Ok(true)) => Err("The app was stopped during the copy".to_string()),
            (Ok(bytes), Ok(()), Ok(false)) => {
                let copy = CopyInfo {
                    app_id: app.id.clone(),
                    created_ms: app.created_ms,
                    taken_ms,
                    bytes,
                };
                self.keep_copy(&part, copy).await
            }
            (Err(e), ..) | (_, Err(e), _) | (.., Err(e)) => Err(e),
        };
        let _ = fs::remove_file(part);
        result
    }

    /// Make room for a new copy and use it
    async fn keep_copy(&self, part: &std::path::Path, copy: CopyInfo) -> Result<(), String> {
        let dir = self.state.read().await.copies_dir();
        for _ in 0..MAX_ORDERS {
            let order = self.ask_for_order(Some(copy.clone())).await;
            match order.map_err(message)? {
                Some(Order::Keep(copy)) => {
                    tracing::info!(app = %copy.app_id, bytes = copy.bytes, "App copied");
                    copies::keep(&dir, part, &copy).map_err(|e| e.to_string())?;
                    // Only tells the leader about it
                    let _ = self.ask_for_order(None).await;
                    return Ok(());
                }
                Some(Order::Delete(old)) => self.delete_own_copy(&old).await?,
                _ => break,
            }
        }
        Err(format!(
            "No room for a copy of {} MB, raise backup_space_gb",
            copy.bytes / 1_000_000
        ))
    }

    /// Download missing copies as long as there is room
    pub async fn share_copies(&self) {
        for _ in 0..MAX_ORDERS {
            let result = match self.ask_for_order(None).await {
                Ok(Some(Order::Fetch(source))) => {
                    // A new leader has to know the copies before apps can be brought back
                    let report = async {
                        loop {
                            tokio::time::sleep(SHARE_INTERVAL).await;
                            let _ = self.ask_for_order(None).await;
                        }
                    };
                    tokio::select! {
                        result = self.download_copy(source) => result,
                        () = report => unreachable!(),
                    }
                }
                Ok(Some(Order::Delete(copy))) => self.delete_own_copy(&copy).await,
                Ok(_) => return,
                Err(e) => {
                    tracing::debug!("Could not ask for copies: {}", e.message());
                    return;
                }
            };
            if let Err(e) = result {
                tracing::warn!("Could not share copies: {}", e);
                return;
            }
        }
    }

    pub(super) async fn list_own_copies(&self) -> Vec<CopyInfo> {
        let dir = self.state.read().await.copies_dir();
        copies::list(&dir)
    }

    async fn own_copies(&self) -> NodeCopies {
        let copies = self.list_own_copies().await;
        let (dir, limit_bytes, errors, others, apps_dir, port) = {
            let s = self.state.read().await;
            let apps = &s.orchestrator.apps;
            // Removed apps can come back too
            let mut others: HashSet<_> = copies.into_iter().map(|c| c.app_id).collect();
            others.extend(apps.keys().cloned());
            others.retain(|id| apps.get(id).is_none_or(|a| a.node_id != s.raft.node_id));
            let others = others.into_iter().collect();
            (
                s.copies_dir(),
                s.copy_limit,
                s.copy_errors.clone(),
                others,
                s.apps_dir(),
                s.port,
            )
        };
        let older_data = crate::apps::data::refused(&apps_dir, port, others).await;
        // It does not exist before the first copy
        let _ = fs::create_dir_all(&dir);
        NodeCopies {
            copies: copies::list(&dir),
            limit_bytes,
            errors,
            free_bytes: copies::usable_bytes(&dir),
            older_data,
        }
    }

    async fn ask_for_order(&self, pending: Option<CopyInfo>) -> Result<Option<Order>, Status> {
        // Its lock would still be held while the copies are read
        let node_id = self.state.read().await.raft.node_id.clone();
        let request = NextCopyRequest {
            node_id,
            copies: Some(self.own_copies().await),
            pending,
        };
        let response = self.next_copy(Request::new(request)).await?;
        Ok(response.into_inner().order)
    }

    pub(super) async fn delete_own_copy(&self, copy: &CopyInfo) -> Result<(), String> {
        let path = copies::path(&self.state.read().await.copies_dir(), copy);
        match fs::remove_file(path) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e.to_string()),
            _ => Ok(()),
        }
    }

    async fn download_copy(&self, source: CopySource) -> Result<(), String> {
        let copy = source.copy.clone().ok_or("Missing copy")?;
        let (dir, limit) = {
            let s = self.state.read().await;
            (s.copies_dir(), s.copy_limit)
        };
        let part = dir.join(format!("{}.shared.part", copy.app_id));
        let result = async {
            let mut stream = self.fetch(&source).await?;
            let bytes = copies::write(&part, &mut stream, limit).await?;
            // The node could have copied its own apps meanwhile
            let others = copies::list(&dir).into_iter();
            let others = others.filter(|c| key(c) != key(&copy)).map(|c| c.bytes);
            if others.sum::<u64>() + bytes > limit {
                return Err("The space for copies is used up".to_string());
            }
            // The copies could have been deleted during the download
            let known = self.leader_apps().await.map_err(message)?;
            let is_live = (known.apps.iter().filter_map(|s| s.app.as_ref()))
                .any(|a| (&a.id, a.created_ms) == (&copy.app_id, copy.created_ms));
            let mut others = known.copies.iter().filter_map(|s| s.copy.as_ref());
            if !is_live && !others.any(|c| key(c) == key(&copy)) {
                return Err("The copy was deleted".to_string());
            }
            copies::keep(&dir, &part, &copy).map_err(|e| e.to_string())
        };
        let result = result.await;
        let _ = fs::remove_file(part);
        tracing::info!(app = %copy.app_id, from = %source.hostname, ok = result.is_ok(), "Copy downloaded");
        result
    }

    async fn fetch(&self, source: &CopySource) -> Result<tonic::Streaming<VolumeData>, String> {
        let copy = source.copy.clone().ok_or("Missing copy")?;
        let mut client = self
            .client_pool
            .open(&source.address)
            .map_err(|e| e.to_string())?;
        let response = client.fetch_copy(copy).await;
        Ok(response.map_err(|e| e.message().to_string())?.into_inner())
    }

    /// Decide as the leader what a node does next
    pub(super) async fn decide_next_copy(
        &self,
        req: NextCopyRequest,
    ) -> Result<NextCopyResponse, Status> {
        let mut guard = self.state.write().await;
        let s = &mut *guard;
        if !matches!(s.raft.role, Role::Leader) {
            return Err(Status::unavailable("Leader changed, try again"));
        }
        if req.node_id != s.raft.node_id && !s.raft.is_peer_by_node_id(&req.node_id) {
            return Err(failed("This node is not in the cluster"));
        }
        // A node that was gone could have old data
        if let Some(copy) = &req.pending {
            let app = s.orchestrator.apps.get(&copy.app_id);
            if app.is_none_or(|a| a.created_ms != copy.created_ms || a.node_id != req.node_id) {
                return Err(failed("The app is not on this node anymore"));
            }
        }
        // Copies may have been deleted under another leader
        if s.copies.term != s.raft.term {
            s.copies.term = s.raft.term;
            s.copies.nodes.clear();
        }
        let copies = req.copies.unwrap_or_default();
        s.copies.nodes.insert(req.node_id.clone(), copies);
        let raft = &s.raft;
        s.copies
            .nodes
            .retain(|id, _| *id == raft.node_id || raft.is_peer_by_node_id(id));

        let live = s.orchestrator.apps.values();
        let live = live.map(|a| (a.id.clone(), a.created_ms)).collect();
        let mut order =
            copies::next_order(&req.node_id, &s.copies.nodes, &live, req.pending.as_ref());
        match &mut order {
            // Counts as gone from now on, or two nodes could delete the last two
            Some(Order::Delete(copy)) => {
                if let Some(node) = s.copies.nodes.get_mut(&req.node_id) {
                    node.copies.retain(|c| c != copy);
                }
            }
            Some(Order::Fetch(source)) => {
                let id = std::mem::take(&mut source.hostname);
                (source.hostname, source.address) = s
                    .hostname_and_addr(&id)
                    .ok_or_else(|| Status::unavailable("The node with the copy left"))?;
            }
            _ => {}
        }
        Ok(NextCopyResponse { order })
    }

    /// Bring back apps that were given to this node with a copy
    pub async fn run_restores(self) {
        let mut retries: HashMap<u64, Instant> = HashMap::new();
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            retries.retain(|_, at| at.elapsed() < RESTORE_RETRY_DELAY);
            let (waiting, dir) = {
                let s = self.state.read().await;
                let own = s.orchestrator.apps.values();
                let own = own.filter(|a| a.node_id == s.raft.node_id && a.restore.is_some());
                (own.cloned().collect::<Vec<_>>(), s.apps_dir())
            };
            for app in waiting {
                let restore = app.restore.unwrap_or_default();
                if !apps::needs_restore(&dir, &app) || retries.contains_key(&restore.id) {
                    continue;
                }
                let result = self.restore(&app).await;
                if let Err(e) = &result {
                    tracing::warn!(app = %app.id, "Could not bring back the data: {}", e);
                    retries.insert(restore.id, Instant::now());
                }
                let error = result.err();
                self.set_copy_error(
                    &app.id,
                    error.map(|e| format!("Could not bring back the data: {}", e)),
                )
                .await;
            }
        }
    }

    async fn restore(&self, app: &App) -> Result<(), String> {
        let _lock = self.lock_app(&app.id).await.map_err(message)?;
        // It may have changed while waiting for the lock
        let current = self.find_app(&app.id).await.map_err(message)?;
        if current.restore != app.restore || current.node_id != app.node_id {
            return Ok(());
        }
        let data = self.app_data(&app.id).await;
        // The wanted copy may have been replaced by a newer one
        let wanted_ms = app.restore.unwrap_or_default().taken_ms;
        let newest = self.newest_copy(app).await;
        let newest = newest.filter(|(c, _)| c.taken_ms >= wanted_ms);
        let newest_ms = newest.as_ref().map_or(wanted_ms, |(c, _)| c.taken_ms);
        if data.spare() == Some(app.created_ms)
            && data.spare_newer_than().is_some_and(|t| t >= newest_ms)
        {
            tracing::info!(app = %app.id, "Using the volumes from before the last move");
            data.mark_restored(app)?;
            return data.unmark_spare();
        }
        tracing::info!(app = %app.id, "Bringing back the data from a copy");
        match newest.ok_or("No online machine has the copy")? {
            (_, Some(source)) => {
                let mut stream = self.fetch(&source).await?;
                self.restore_from(&current, &data, &mut stream).await
            }
            (copy, None) => {
                let dir = self.state.read().await.copies_dir();
                let mut stream = copies::read(&copies::path(&dir, &copy))
                    .await
                    .map_err(|e| e.to_string())?;
                self.restore_from(&current, &data, &mut stream).await
            }
        }
    }

    /// Newest copy of an app, without a source if it is on this node
    pub(super) async fn newest_copy(&self, app: &App) -> Option<(CopyInfo, Option<CopySource>)> {
        let own = self.list_own_copies().await;
        let known = self.leader_apps().await.map_or(vec![], |k| k.copies);
        known
            .into_iter()
            .filter_map(|s| Some((s.copy.clone()?, Some(s))))
            .chain(own.into_iter().map(|c| (c, None)))
            .filter(|(c, _)| (&c.app_id, c.created_ms) == (&app.id, app.created_ms))
            // The last one wins if they are equal
            .max_by_key(|(c, _)| c.taken_ms)
    }

    async fn restore_from(
        &self,
        app: &App,
        data: &AppData,
        stream: &mut (impl Stream<Item = Result<VolumeData, Status>> + Unpin),
    ) -> Result<(), String> {
        // Spare volumes are better than a copy that cannot be reached
        let Part::App(_) = next_part(stream).await? else {
            return Err("The copy is damaged".to_string());
        };
        data.make_room().await?;
        // The volumes are worthless until all of them are complete
        data.mark_spare(app, None)?;
        let result = async {
            data.prepare(self.client_pool.token(), app).await?;
            fill_volumes(data, stream).await?;
            data.clear().await
        };
        if let Err(e) = result.await {
            let _ = data.remove_volumes().await;
            return Err(e);
        }
        data.mark_restored(app)?;
        data.unmark_spare()
    }

    /// Remove an app from this node after a last copy
    pub(super) async fn remove(&self, req: RemoveAppRequest) -> Result<(), Status> {
        // Nothing can change without a leader, so do not stop the app for it
        self.leader().await?;
        let _lock = self.lock_app(&req.app_id).await?;
        let (app, data) = self.app_here(&req.app_id).await?;
        let dir = self.state.read().await.apps_dir();
        // Its copy still exists
        let is_restoring = apps::needs_restore(&dir, &app);
        let is_incomplete = data.spare().is_some() && data.spare_newer_than().is_none();
        // They are from before the restore or from an older app
        let keep_volumes = req.keep_volumes
            || (is_restoring && !is_incomplete)
            || apps::needs_empty_check(&dir, &app);
        if !is_restoring && !keep_volumes {
            let copied = async {
                data.stop().await?;
                self.take_copy(&app, &data).await
            };
            if let Err(e) = copied.await {
                let _ = self.resume(&app, &data).await;
                return Err(failed(format!("Could not make a last copy: {}", e)));
            }
        }

        let request = ChangeAppRequest {
            app_id: app.id.clone(),
            action: AppAction::Remove as i32,
        };
        let removed = self.change_app(Request::new(request)).await;
        let error = match removed.map(Response::into_inner) {
            Ok(response) if response.accepted => None,
            Ok(response) => Some(response.error),
            Err(e) => Some(message(e)),
        };
        if let Some(e) = error {
            let _ = self.resume(&app, &data).await;
            return Err(failed(e));
        }
        self.state.write().await.app_reports.remove(&app.id);
        // Until this node knows, it would start the app again without its data
        let start = Instant::now();
        while (self.find_app(&app.id).await).is_ok_and(|a| a.created_ms == app.created_ms) {
            if start.elapsed() > REMOVE_TIMEOUT {
                if keep_volumes {
                    return Ok(());
                }
                return Err(failed(
                    "The app is removed, but its volumes are still there",
                ));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        if keep_volumes {
            // The app should not come back here, even right after this
            let _ = self.ask_for_order(None).await;
            return Ok(());
        }
        // After a crash it would do the same
        save(&self.state).await.map_err(save_failed)?;
        data.remove_volumes().await.map_err(|e| {
            failed(format!(
                "The app is removed, but its volumes are still there: {}",
                e
            ))
        })
    }

    pub async fn run_recoveries(self) {
        let mut gone = HashMap::new();
        loop {
            tokio::time::sleep(Duration::from_secs(5)).await;
            self.recover_lost_apps(&mut gone).await;
        }
    }

    /// Start apps on another node if theirs is `gone` for too long. A new leader starts to count
    /// again, so the old node had enough time to stop them
    pub async fn recover_lost_apps(&self, gone: &mut HashMap<String, Instant>) {
        let (lost, mut pair) = {
            let s = self.state.read().await;
            let is_leader = matches!(s.raft.role, Role::Leader);
            // Two nodes lose their leader if one is gone, so the other has to decide alone
            let pair = match &s.raft.peers[..] {
                [peer] if s.raft.leader_id.is_none() && s.is_small() => Some(peer.node_id.clone()),
                _ => None,
            };
            let apps = s.orchestrator.apps.values();
            let lost = apps.filter(|a| {
                a.running
                    && a.auto_recover_minutes.is_some()
                    && !a.node_id.is_empty()
                    && match &pair {
                        Some(peer) => a.node_id == *peer,
                        None => is_leader && s.hostname_and_addr(&a.node_id).is_none(),
                    }
            });
            (lost.cloned().collect::<Vec<App>>(), pair)
        };
        gone.retain(|id, _| lost.iter().any(|a| a.node_id == *id));

        let mut recoveries = HashMap::new();
        for app in lost {
            let since = gone.entry(app.node_id.clone()).or_insert_with(Instant::now);
            let minutes = u64::from(app.auto_recover_minutes.unwrap_or_default());
            let left = Duration::from_secs(60 * minutes).saturating_sub(since.elapsed());
            if !left.is_zero() {
                let minutes = left.as_secs().div_ceil(60);
                recoveries.insert(app.id, format!("starts on another node in {} min", minutes));
                continue;
            }
            match self.recover(&app, &mut pair).await {
                Ok(()) => {
                    tracing::warn!(app = %app.id, "Node is gone, app starts on another one");
                }
                Err(e) => {
                    recoveries.insert(app.id, format!("cannot start on another node: {}", e));
                }
            }
        }
        self.state.write().await.recoveries = recoveries;
    }

    async fn recover(&self, app: &App, pair: &mut Option<String>) -> Result<(), String> {
        if let Some(peer) = pair {
            self.app_data(&app.id).await.check_room().await?;
            self.leave_pair(peer, app).await?;
            *pair = None;
        }
        let request = RestoreAppRequest {
            app_id: app.id.clone(),
            ..Default::default()
        };
        let error = match self.bring_back(request).await {
            Ok(response) => response.into_inner().error,
            Err(e) => message(e),
        };
        if error.is_empty() { Ok(()) } else { Err(error) }
    }

    /// Remove the only other node and become the leader, if this one can run the app
    async fn leave_pair(&self, peer: &str, app: &App) -> Result<(), String> {
        if !self.state.read().await.was_awake() {
            return Err("This node was off or asleep and may not know the newest apps".to_string());
        }
        if self.newest_copy(app).await.is_none() {
            return Err("No online machine has a copy of this app".to_string());
        }
        let addr = {
            let s = self.state.read().await;
            if !s.has_room(&s.raft.node_id, app) {
                return Err(no_room(&s.hostname));
            }
            s.hostname_and_addr(peer).map(|(_, addr)| addr)
        };
        let request = ForgetNodeRequest {
            node: peer.to_string(),
        };
        let response = self.forget_node(Request::new(request)).await;
        let response = response.map_err(message)?.into_inner();
        if !response.success {
            return Err(response.error);
        }
        if let Some(addr) = addr {
            rejoin_removed(self.state.clone(), self.client_pool.clone(), addr);
        }
        let start = Instant::now();
        while !matches!(self.state.read().await.raft.role, Role::Leader) {
            if start.elapsed() > REMOVE_TIMEOUT {
                return Err("This node did not become the leader".to_string());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Ok(())
    }

    /// Start a removed app, or one whose node is gone, from its newest copy
    pub(super) async fn bring_back(
        &self,
        req: RestoreAppRequest,
    ) -> Result<Response<ChangeAppResponse>, Status> {
        let own_copies = self.list_own_copies().await;
        let (old, sources) = {
            let s = self.state.read().await;
            let old = s.orchestrator.apps.get(&req.app_id).cloned();
            match &old {
                Some(_) if req.created_ms != 0 => {
                    return Err(failed("The app exists already, remove it first"));
                }
                None if req.created_ms == 0 => {
                    return Err(failed(format!("Unknown app {}", req.app_id)));
                }
                Some(app) if s.hostname_and_addr(&app.node_id).is_some() => {
                    return Err(failed("The node of the app is online, use app move"));
                }
                _ => {}
            }
            if !s.knows_all_copies() {
                return Err(Status::unavailable(COPIES_UNKNOWN));
            }
            (old, s.copy_sources(own_copies))
        };
        let created_ms = old.as_ref().map_or(req.created_ms, |a| a.created_ms);
        let sources: Vec<(CopyInfo, CopySource)> = sources
            .into_iter()
            .filter_map(|s| Some((s.copy.clone()?, s)))
            .filter(|(c, _)| c.app_id == req.app_id && c.created_ms == created_ms)
            .collect();
        let Some((newest, source)) = sources.iter().max_by_key(|(c, _)| c.taken_ms) else {
            return Err(failed("No online machine has a copy of this app"));
        };

        let settings = match (&old, req.app) {
            (Some(app), _) => app.clone(),
            (None, Some(app)) => {
                let dir = self.state.read().await.apps_dir();
                let checked = apps::check(self.client_pool.token(), &dir, &app).await;
                checked.map_err(failed)?;
                app
            }
            (None, None) => {
                let mut stream = self.fetch(source).await.map_err(failed)?;
                match next_part(&mut stream).await.map_err(failed)? {
                    Part::App(app) => App {
                        running: true,
                        ..app
                    },
                    _ => return Err(failed("The copy is damaged")),
                }
            }
        };
        let mut app = App {
            id: req.app_id,
            created_ms,
            node_id: String::new(),
            failed_nodes: HashMap::new(),
            empty: false,
            restore: Some(Restore {
                id: now_ms(),
                taken_ms: newest.taken_ms,
            }),
            ..settings
        };
        app.running |= old.is_none();
        let own_room = self.app_data(&app.id).await.check_room().await;

        let (nodes, holders, refusing) = {
            let s = self.state.read().await;
            let target = req.node.as_deref().map(|n| s.find_node(n)).transpose();
            let target = target.map_err(failed)?;
            if target.as_ref().is_some_and(|id| !s.has_room(id, &app)) {
                return Err(failed(no_room(req.node.as_deref().unwrap_or_default())));
            }
            let holds = |id: &str| {
                let addr = s.hostname_and_addr(id).map(|(_, addr)| addr);
                sources.iter().any(|(c, s)| {
                    c.taken_ms == newest.taken_ms && Some(&s.address) == addr.as_ref()
                })
            };
            let mut nodes = s.free_resources();
            let mut refusing = vec![];
            nodes.retain(|n| {
                if let Some(id) = &target {
                    return *id == n.node_id;
                }
                // It could have been removed just now
                let Some((hostname, _)) = s.hostname_and_addr(&n.node_id) else {
                    return false;
                };
                let is_own = n.node_id == s.raft.node_id;
                let refuses = if is_own {
                    own_room.is_err()
                } else {
                    s.has_older_data(&n.node_id, &app.id)
                };
                if refuses {
                    refusing.push(hostname);
                }
                !refuses
            });
            let holders = nodes.iter().filter(|n| holds(&n.node_id)).cloned();
            let holders: Vec<_> = holders.collect();
            (nodes, holders, refusing)
        };
        let old_node = old.map(|a| a.node_id);
        // It is from before the app was removed
        self.state.write().await.app_reports.remove(&app.id);
        let change = self.change_apps(move |o| o.bring_back(app, old_node, [&holders, &nodes]));
        let mut response = change.await?;
        let error = &mut response.get_mut().error;
        if !error.is_empty() && !refusing.is_empty() {
            let nodes = refusing.join(", ");
            *error += &format!(
                ". Older data of this app is still on {}, or Docker does not work there",
                nodes
            );
        }
        Ok(response)
    }
}

fn message(status: Status) -> String {
    status.message().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_copies_are_not_repeated_all_the_time() {
        let app = App {
            bundle: vec![1; 24],
            running: true,
            ..Default::default()
        };
        let is_due = |minutes: u64, failures, app: &App| {
            let attempt = Attempt {
                at: Instant::now() - Duration::from_secs(minutes * 60),
                changed: false,
                failures,
                deployment: "01".repeat(24),
            };
            attempt.is_due(app, COPY_INTERVAL)
        };
        assert!(!is_due(14, 0, &app));
        assert!(is_due(15, 0, &app));
        assert!(is_due(15, 1, &app));
        assert!(!is_due(5 * 60, 2, &app));
        assert!(is_due(6 * 60, 2, &app));

        let stopped = App {
            running: false,
            ..app.clone()
        };
        assert!(!is_due(60, 0, &stopped));
        assert!(is_due(60, 1, &stopped));
        let pushed = Attempt {
            at: Instant::now() - COPY_INTERVAL,
            changed: true,
            failures: 0,
            deployment: String::new(),
        };
        assert!(pushed.is_due(&stopped, COPY_INTERVAL));

        let updated = App {
            bundle: vec![2; 24],
            ..app
        };
        assert!(is_due(1, 2, &updated));
        assert!(!is_due(1, 0, &updated));
    }
}
