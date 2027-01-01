use std::{convert::identity, time::Duration};

use mesh::{
    transfer::{next_part, send_part},
    undergrid::{
        App, AppStatus, AssignAppRequest, MoveAppRequest, PullVolumeRequest, ReceiveAppResponse,
        VolumeData, VolumeTarget, node_agent_server::NodeAgent, volume_data::Part,
    },
};
use tokio::sync::{
    OwnedMutexGuard,
    mpsc::{self, Sender},
};
use tokio_stream::{Stream, wrappers::ReceiverStream};
use tonic::{Code, Request, Status, Streaming};

use crate::{
    apps::{
        data::{self, AppData},
        deployment, needs_empty_check, needs_restore,
    },
    client::client_pool::Client,
    node::state::save,
    server::node_agent::NodeAgentService,
};

const LOCK_TIMEOUT: Duration = Duration::from_secs(60);
const ASSIGN_RETRY_DELAY: Duration = Duration::from_secs(2);
const SPARE_CHECK_INTERVAL: Duration = Duration::from_secs(60);

/// Keep the old volumes for a while in case the app breaks after a move
const SPARE_MIN_AGE: Duration = Duration::from_secs(600);

pub(super) fn failed(error: impl Into<String>) -> Status {
    Status::failed_precondition(error)
}

impl NodeAgentService {
    /// Nothing else changes the app on this node while the lock is held
    pub(super) async fn lock_app(&self, id: &str) -> Result<OwnedMutexGuard<()>, Status> {
        let lock = self.state.write().await.app_lock(id);
        tokio::time::timeout(LOCK_TIMEOUT, lock.lock_owned())
            .await
            .map_err(|_| Status::aborted("The app is busy, try again later"))
    }

    pub(super) async fn app_data(&self, id: &str) -> AppData {
        let s = self.state.read().await;
        AppData::new(&s.apps_dir(), s.port, id)
    }

    pub(super) async fn find_app(&self, id: &str) -> Result<App, Status> {
        let s = self.state.read().await;
        let app = s.orchestrator.apps.get(id).cloned();
        app.ok_or_else(|| Status::not_found(format!("Unknown app {}", id)))
    }

    /// An app that this node runs
    pub(super) async fn own_app(&self, id: &str) -> Result<(App, AppData), Status> {
        let (app, data) = self.placed_app(id).await?;
        // A stopped app that was moved never started here
        if app.running && !data.is_deployed(&app) {
            return Err(failed("The app has not started yet, check its status"));
        }
        Ok((app, data))
    }

    /// An app on this node that may never have started
    pub(super) async fn placed_app(&self, id: &str) -> Result<(App, AppData), Status> {
        let (app, data) = self.app_here(id).await?;
        let dir = self.state.read().await.apps_dir();
        if needs_restore(&dir, &app) {
            return Err(failed("The data of the app is still being brought back"));
        }
        if needs_empty_check(&dir, &app) {
            return Err(failed("The app has not started yet, check its status"));
        }
        Ok((app, data))
    }

    pub(super) async fn app_here(&self, id: &str) -> Result<(App, AppData), Status> {
        let app = self.find_app(id).await?;
        if app.node_id != self.state.read().await.raft.node_id {
            return Err(failed("The app is on another node, try again"));
        }
        let data = self.app_data(id).await;
        Ok((app, data))
    }

    /// Start an app again after its data was copied
    pub(super) async fn resume(&self, app: &App, data: &AppData) -> Result<(), String> {
        // It may run elsewhere by now
        let current = self.app_here(&app.id).await;
        let s = self.state.read().await;
        let may_run = current.is_ok_and(|(a, _)| a.running && !s.is_cut_off(&a));
        drop(s);
        if may_run { data.start().await } else { Ok(()) }
    }

    pub(super) async fn push(&self, mut stream: Streaming<VolumeData>) -> Result<(), Status> {
        let Part::Target(target) = next_part(&mut stream).await.map_err(failed)? else {
            return Err(Status::invalid_argument("Missing app and volume"));
        };
        let _lock = self.lock_app(&target.app_id).await?;
        let (app, data) = self.own_app(&target.app_id).await?;
        let volume = data.volume(&target.volume).await.map_err(failed)?;
        if !target.replace && !data::is_empty(&volume).await.map_err(failed)? {
            return Err(Status::already_exists(format!(
                "Volume {} already has files",
                target.volume
            )));
        }

        data::extract(&volume, &mut stream).await.map_err(failed)?;
        tracing::info!(app = %app.id, volume = %target.volume, "Replacing the files of a volume");
        let result = match data.stop().await {
            Ok(()) => data::swap(&volume, target.keep_owners).await,
            Err(e) => {
                data::discard(&volume).await;
                Err(e)
            }
        };
        self.state.write().await.changed_apps.insert(app.id.clone());
        let resumed = self.resume(&app, &data).await;
        result.map_err(failed)?;
        resumed.map_err(|e| {
            failed(format!(
                "The data is there, but the app did not start: {}",
                e
            ))
        })
    }

    pub(super) async fn pull(
        &self,
        req: PullVolumeRequest,
    ) -> Result<ReceiverStream<Result<VolumeData, Status>>, Status> {
        let lock = self.lock_app(&req.app_id).await?;
        let (app, data) = self.own_app(&req.app_id).await?;
        let volume = data.volume(&req.volume).await.map_err(failed)?;
        let (tx, rx) = mpsc::channel(4);
        let service = self.clone();
        tokio::spawn(async move {
            let _lock = lock;
            let result = match data.stop().await {
                Ok(()) => data::export(&volume, &tx, Ok).await,
                Err(e) => Err(e),
            };
            if let Err(e) = result {
                let _ = tx.try_send(Err(failed(e)));
            }
            drop(tx);
            if let Err(e) = service.resume(&app, &data).await {
                tracing::warn!(app = %app.id, "Could not start app after copying data: {}", e);
            }
        });
        Ok(ReceiverStream::new(rx))
    }

    pub(super) async fn move_app_away(&self, req: MoveAppRequest) -> Result<(), Status> {
        // Nothing can change without a leader, so do not stop the app for it
        self.leader().await?;
        let _lock = self.lock_app(&req.app_id).await?;
        let (app, data) = self.app_here(&req.app_id).await?;
        let dir = self.state.read().await.apps_dir();
        let is_restoring = needs_restore(&dir, &app);
        if !is_restoring {
            self.placed_app(&req.app_id).await?;
        }
        let is_failing = (self.state.read().await).is_failing(&app.id, &app.node_id);
        // These may never have started with the current settings
        if !is_failing && !app.needs_move && !is_restoring {
            self.own_app(&req.app_id).await?;
        }
        let (target_id, addr) = {
            let s = self.state.read().await;
            let target_id = s.find_node(&req.hostname).map_err(failed)?;
            if target_id == s.raft.node_id {
                return Err(failed("The app is already on this node"));
            }
            let target = s.hostname_and_addr(&target_id);
            let (_, addr) = target.ok_or_else(|| failed("The node is gone"))?;
            (target_id, addr)
        };
        let assign = AssignAppRequest {
            app_id: app.id.clone(),
            from_node_id: app.node_id.clone(),
            to_node_id: target_id,
            created_ms: app.created_ms,
            deployment: deployment(&app),
            restore: app.restore.filter(|_| is_restoring),
        };
        if is_restoring {
            // There is no data here yet, the other node uses the copy
            self.assign(assign).await?;
            self.wait_until_moved(&app).await;
            return Ok(());
        }
        if let Some(path) = data.unnamed_volume().await.map_err(failed)? {
            if !is_failing && !data.is_deployed(&app) {
                // The new version could have a name for it
                return Err(Status::aborted(
                    "The app is still starting, try again later",
                ));
            }
            return Err(failed(format!(
                "The data in {} would be lost, add a named volume for it in docker-compose.yml",
                path
            )));
        }

        let client = self
            .client_pool
            .open(&addr)
            .map_err(|e| failed(e.to_string()))?;
        tracing::info!(app = %app.id, to = %req.hostname, "Moving app");
        if let Err(e) = send_app(client, &app, &data).await {
            let _ = self.resume(&app, &data).await;
            return Err(e);
        }

        // From here on the volumes on this node are the copy
        let newest = self.newest_copy(&app).await.map_or(0, |(c, _)| c.taken_ms);
        let result = match data.mark_spare(&app, Some(newest)) {
            Ok(()) => self.assign(assign).await,
            Err(e) => Err(failed(e)),
        };
        if let Err(e) = result {
            let _ = data.unmark_spare();
            let _ = self.resume(&app, &data).await;
            return Err(e);
        }
        self.wait_until_moved(&app).await;
        Ok(())
    }

    /// Until this node knows about the move it would start the app again
    async fn wait_until_moved(&self, app: &App) {
        while (self.find_app(&app.id).await).is_ok_and(|a| a.node_id == app.node_id) {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Repeat until the answer is certain, or the app could run on both nodes
    async fn assign(&self, req: AssignAppRequest) -> Result<(), Status> {
        loop {
            match self.assign_app(Request::new(req.clone())).await {
                Ok(_) => return Ok(()),
                Err(e) if e.code() == Code::FailedPrecondition => return Err(e),
                Err(e) => tracing::warn!(app = %req.app_id, "Move is not confirmed yet: {}", e),
            }
            tokio::time::sleep(ASSIGN_RETRY_DELAY).await;
        }
    }

    pub(super) async fn receive(
        &self,
        mut stream: Streaming<VolumeData>,
        tx: Sender<Result<ReceiveAppResponse, Status>>,
    ) -> Result<(), Status> {
        let Part::App(app) = next_part(&mut stream).await.map_err(failed)? else {
            return Err(Status::invalid_argument("Missing app"));
        };
        let _lock = self.lock_app(&app.id).await?;
        {
            let s = self.state.read().await;
            let current = s.orchestrator.apps.get(&app.id);
            if current.is_none_or(|a| a.node_id == s.raft.node_id) {
                return Err(failed("The app is already on this node or unknown"));
            }
            if !s.has_room(&s.raft.node_id, &app) {
                // The free memory changes all the time
                return Err(Status::aborted(no_room(&s.hostname)));
            }
        }
        let data = self.app_data(&app.id).await;
        let spare = data.spare();
        // Keep a copy of this app until the new data has arrived
        let has_copy = spare == Some(app.created_ms);
        if spare.is_some() && !has_copy {
            data.remove_volumes().await.map_err(failed)?;
        }
        let volumes = data.volumes().await.map_err(failed)?;
        if let Some(volume) = volumes.into_values().next()
            && !has_copy
        {
            return Err(failed(data::older_data(&volume)));
        }

        data.mark_spare(&app, None).map_err(failed)?;
        let result = self.receive_volumes(&app, &data, &mut stream, &tx).await;
        let cleaned = match &result {
            Err(_) if !has_copy => data.remove_volumes().await,
            _ => data.clear().await,
        };
        result.and(cleaned).map_err(failed)?;
        let _ = tx.send(Ok(ReceiveAppResponse {})).await;
        Ok(())
    }

    async fn receive_volumes(
        &self,
        app: &App,
        data: &AppData,
        stream: &mut Streaming<VolumeData>,
        tx: &Sender<Result<ReceiveAppResponse, Status>>,
    ) -> Result<(), String> {
        data.prepare(self.client_pool.token(), app).await?;
        tx.send(Ok(ReceiveAppResponse {}))
            .await
            .map_err(|_| "The other node stopped the move")?;
        fill_volumes(data, stream).await
    }

    /// Delete old volumes once their app is healthy on its new node
    pub async fn remove_spares(&self, min_age: Duration) {
        let dir = self.state.read().await.apps_dir();
        let spares = data::spares(&dir, min_age);
        if spares.is_empty() {
            return;
        }
        let Ok(known) = self.leader_apps().await else {
            return;
        };
        let apps = known.apps;
        for id in spares {
            let Ok(_lock) = self.lock_app(&id).await else {
                continue;
            };
            let data = self.app_data(&id).await;
            let own_id = self.state.read().await.raft.node_id.clone();
            let is_safe = apps.iter().any(|status| {
                status.app.as_ref().is_some_and(|app| {
                    app.id == id && app.node_id != own_id && data.spare() == Some(app.created_ms)
                }) && is_healthy(status)
            });
            let is_own = self.find_app(&id).await.is_ok_and(|a| a.node_id == own_id);
            // After a crash this node could start the app again without its data
            if !is_safe || is_own || save(&self.state).await.is_err() {
                continue;
            }
            tracing::info!(app = %id, "App is healthy on its new node, deleting the old volumes");
            if let Err(e) = data.remove_volumes().await {
                tracing::warn!(app = %id, "Could not delete the old volumes: {}", e);
            }
        }
    }

    pub async fn run_spare_cleanup(self) {
        loop {
            tokio::time::sleep(SPARE_CHECK_INTERVAL).await;
            self.remove_spares(SPARE_MIN_AGE).await;
        }
    }
}

pub(super) fn no_room(hostname: &str) -> String {
    format!(
        "{} does not have enough free CPU, memory, disk or a GPU",
        hostname
    )
}

/// Replace the files of all volumes once everything has arrived
pub(super) async fn fill_volumes(
    data: &AppData,
    stream: &mut (impl Stream<Item = Result<VolumeData, Status>> + Unpin),
) -> Result<(), String> {
    let mut volumes = Vec::new();
    if let Err(e) = extract_volumes(data, stream, &mut volumes).await {
        for volume in &volumes {
            data::discard(volume).await;
        }
        return Err(e);
    }
    for volume in &volumes {
        data::swap(volume, true).await?;
    }
    Ok(())
}

/// Collects the volumes that arrived completely
async fn extract_volumes(
    data: &AppData,
    stream: &mut (impl Stream<Item = Result<VolumeData, Status>> + Unpin),
    volumes: &mut Vec<String>,
) -> Result<(), String> {
    loop {
        match next_part(stream).await? {
            Part::Target(target) => {
                let volume = data.volume_or_create(&target.volume).await?;
                data::extract(&volume, stream).await?;
                volumes.push(volume);
            }
            Part::Complete(true) => return Ok(()),
            _ => return Err("Unexpected message".to_string()),
        }
    }
}

/// Stop an app and copy its volumes to another node
async fn send_app(mut client: Client, app: &App, data: &AppData) -> Result<(), Status> {
    let (tx, rx) = mpsc::channel(4);
    send_part(Part::App(app.clone()), &tx, identity)
        .await
        .map_err(failed)?;
    let mut replies = client
        .receive_app(ReceiverStream::new(rx))
        .await?
        .into_inner();
    let incomplete = || failed("The other node stopped the move");
    replies.message().await?.ok_or_else(incomplete)?;

    data.stop().await.map_err(failed)?;
    if let Err(e) = send_volumes(app, data, &tx, identity).await {
        // Only the other node knows why it ended the transfer
        if !tx.is_closed() {
            return Err(failed(e));
        }
        return Err(match replies.message().await {
            Err(status) if status.code() == Code::FailedPrecondition => status,
            _ => failed(e),
        });
    }
    replies.message().await?.ok_or_else(incomplete)?;
    Ok(())
}

pub(super) async fn send_volumes<T>(
    app: &App,
    data: &AppData,
    tx: &Sender<T>,
    wrap: fn(VolumeData) -> T,
) -> Result<(), String> {
    for (name, volume) in data.volumes().await? {
        let target = VolumeTarget {
            app_id: app.id.clone(),
            volume: name,
            keep_owners: true,
            replace: true,
        };
        send_part(Part::Target(target), tx, wrap).await?;
        data::export(&volume, tx, wrap).await?;
    }
    send_part(Part::Complete(true), tx, wrap).await
}

fn is_healthy(status: &AppStatus) -> bool {
    let running = status.app.as_ref().is_some_and(|a| a.running);
    let Some(report) = &status.report else {
        return false;
    };
    running
        && status.online
        && report.error.is_empty()
        && !report.services.is_empty()
        && report.services.iter().all(|s| match s.state.as_str() {
            "running" => s.restarts == 0 && (s.health.is_empty() || s.health == "healthy"),
            "exited" => s.exit_code == 0,
            _ => false,
        })
}
