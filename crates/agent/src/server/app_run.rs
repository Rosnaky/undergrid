use mesh::undergrid::{RunInAppRequest, RunInAppResponse, run_in_app_request::Place};
use tonic::Status;

use crate::{
    apps::{data::HELPER_IMAGE, run},
    client::client_pool::Client,
    server::{app_data::failed, node_agent::NodeAgentService},
};

/// For SQLite, which Alpine does not have
const PYTHON_IMAGE: &str = "python:3-alpine";

impl NodeAgentService {
    /// Client for the node of an app, or None if it is this one
    pub(super) async fn node_of_app(&self, id: &str) -> Result<Option<Client>, Status> {
        let app = self.find_app(id).await?;
        let addr = {
            let s = self.state.read().await;
            if app.node_id == s.raft.node_id {
                return Ok(None);
            }
            s.raft
                .get_peer_addr(&app.node_id)
                .ok_or_else(|| Status::unavailable("The node of this app is offline"))?
        };
        let client = self.client_pool.open(&addr);
        client
            .map(Some)
            .map_err(|e| Status::internal(e.to_string()))
    }

    pub(super) async fn run(&self, req: RunInAppRequest) -> Result<RunInAppResponse, Status> {
        if req.command.is_empty() {
            return Err(Status::invalid_argument("Missing command"));
        }
        // The command could contain secrets
        tracing::info!(app = %req.app_id, place = ?req.place, "Running a command");
        match &req.place {
            Some(Place::Service(service)) => {
                // A copy would pause the command, and a move would stop it
                let _lock = self.lock_app(&req.app_id).await?;
                let (_, data) = self.app_here(&req.app_id).await?;
                run::run_in_service(data.exec(service, &req.command), &req.input).await
            }
            Some(Place::Volume(volume)) => {
                let image = if req.with_python {
                    PYTHON_IMAGE
                } else {
                    HELPER_IMAGE
                };
                // Can take long, and the app is not watched while it is locked
                run::pull_missing(image).await.map_err(failed)?;
                // Not in the middle of a copy or a move
                let _lock = self.lock_app(&req.app_id).await?;
                let (_, data) = self.placed_app(&req.app_id).await?;
                let volume = data.volume(volume).await.map_err(failed)?;
                let mut s = self.state.write().await;
                s.changed_apps.insert(req.app_id.clone());
                drop(s);
                run::run_in_volume(&volume, image, &req.command, &req.input).await
            }
            None => return Err(Status::invalid_argument("Missing service or volume")),
        }
        .map_err(failed)
    }
}
