use std::{
    convert::identity,
    path::{Component, Path},
    process::{Command, Stdio},
    time::Duration,
};

use clap::Subcommand;
use mesh::{
    auth::{AddToken, Token},
    secrets, transfer,
    undergrid::{
        App, AppAction, AppStatus, ChangeAppRequest, ChangeAppResponse, DeployAppRequest,
        GetAppLogsRequest, GetAppsRequest, MoveAppRequest, PullVolumeRequest, VolumeTarget,
        node_agent_client::NodeAgentClient, volume_data::Part,
    },
};
use serde::Deserialize;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{
    Code,
    service::interceptor::InterceptedService,
    transport::{Channel, Endpoint},
};

const COMPOSE_FILES: [&str; 4] = [
    "compose.yaml",
    "compose.yml",
    "docker-compose.yml",
    "docker-compose.yaml",
];

#[derive(Subcommand)]
pub enum AppCommands {
    /// Start an app or update it
    Deploy {
        /// Folder with undergrid.toml and docker-compose.yml
        dir: String,
    },
    /// Show all apps or one
    Status { app: Option<String> },
    /// Show the last lines of the logs
    Logs {
        app: String,
        /// All services if left out
        service: Option<String>,
    },
    /// Stop an app but keep it in place
    Stop { app: String },
    /// Start a stopped app
    Start { app: String },
    /// Remove an app, its volumes stay on the node
    Remove { app: String },
    /// Copy local files into a volume, the app stops for a moment
    Push {
        app: String,
        /// Name in docker-compose.yml
        volume: String,
        /// Folder, or a .tar file to keep the owners of the files
        path: String,
        /// Delete the files that are in the volume now
        #[arg(long)]
        replace: bool,
    },
    /// Copy a volume to this machine, the app stops for a moment
    Pull {
        app: String,
        /// Name in docker-compose.yml
        volume: String,
        /// New folder, or a .tar file to keep the owners of the files
        path: String,
    },
    /// Move an app and its volumes to another node
    Move {
        app: String,
        /// Hostname or node ID
        node: String,
    },
}

#[derive(Deserialize)]
struct AppFile {
    app: AppDef,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AppDef {
    id: String,
    cpu_cores: f64,
    memory_bytes: u64,
    disk_bytes: u64,
    #[serde(default)]
    gpu: bool,
    /// Files and folders that the containers mount
    #[serde(default)]
    files: Vec<String>,
}

type Client = NodeAgentClient<InterceptedService<Channel, AddToken>>;
type Error = Box<dyn std::error::Error>;

pub async fn run(command: AppCommands, client: &mut Client, token: &Token) -> Result<(), Error> {
    match command {
        AppCommands::Deploy { dir } => {
            let app = load(Path::new(&dir), token)?;
            let id = app.id.clone();
            let response = client
                .deploy_app(DeployAppRequest { app: Some(app) })
                .await
                .map_err(message)?
                .into_inner();
            finish(response, &format!("App '{}' deployed", id));
        }
        AppCommands::Status { app } => {
            let response = client
                .get_apps(GetAppsRequest {})
                .await
                .map_err(message)?
                .into_inner();
            let found: Vec<&AppStatus> = response
                .apps
                .iter()
                .filter(|s| app.is_none() || s.app.as_ref().map(|a| &a.id) == app.as_ref())
                .collect();
            if found.is_empty() {
                println!("No apps found");
            }
            for status in found {
                print!("{}", describe(status));
            }
        }
        AppCommands::Logs { app, service } => {
            let response = client
                .get_app_logs(GetAppLogsRequest {
                    app_id: app,
                    service: service.unwrap_or_default(),
                })
                .await
                .map_err(message)?
                .into_inner();
            print!("{}", response.logs);
        }
        AppCommands::Stop { app } => change(client, app, AppAction::Stop, "stopped").await?,
        AppCommands::Start { app } => change(client, app, AppAction::Start, "started").await?,
        AppCommands::Remove { app } => change(client, app, AppAction::Remove, "removed").await?,
        AppCommands::Push {
            app,
            volume,
            path,
            replace,
        } => {
            let mut node = node_of(client, &app, token).await?;
            let target = VolumeTarget {
                app_id: app,
                volume,
                keep_owners: is_tar(&path),
                replace,
            };
            push(&mut node, target, &path).await?;
            println!("Copied '{}'", path);
        }
        AppCommands::Pull { app, volume, path } => {
            let mut node = node_of(client, &app, token).await?;
            let request = PullVolumeRequest {
                app_id: app,
                volume,
            };
            pull(&mut node, request, &path).await?;
            println!("Saved to '{}'", path);
        }
        AppCommands::Move { app, node } => {
            println!("Moving '{}' to {}, this can take a while...", app, node);
            node_of(client, &app, token)
                .await?
                .move_app(MoveAppRequest {
                    app_id: app.clone(),
                    hostname: node.clone(),
                    failing: false,
                })
                .await
                .map_err(message)?;
            println!("App '{}' moved to {}", app, node);
        }
    }
    Ok(())
}

async fn change(
    client: &mut Client,
    app_id: String,
    action: AppAction,
    done: &str,
) -> Result<(), Error> {
    let response = client
        .change_app(ChangeAppRequest {
            app_id: app_id.clone(),
            action: action as i32,
        })
        .await
        .map_err(message)?
        .into_inner();
    finish(response, &format!("App '{}' {}", app_id, done));
    Ok(())
}

/// Data goes directly to the node that runs the app
async fn node_of(client: &mut Client, app: &str, token: &Token) -> Result<Client, Error> {
    let response = client
        .get_apps(GetAppsRequest {})
        .await
        .map_err(message)?
        .into_inner();
    let status = response
        .apps
        .into_iter()
        .find(|s| s.app.as_ref().is_some_and(|a| a.id == app))
        .ok_or_else(|| format!("Unknown app {}", app))?;
    if status.address.is_empty() {
        return Err(format!("The node of {} is offline", app).into());
    }
    let channel = Endpoint::from_shared(status.address)?
        .http2_keep_alive_interval(Duration::from_secs(10))
        .connect()
        .await?;
    Ok(NodeAgentClient::with_interceptor(
        channel,
        AddToken(token.clone()),
    ))
}

fn is_tar(path: &str) -> bool {
    path.ends_with(".tar")
}

async fn push(node: &mut Client, target: VolumeTarget, path: &str) -> Result<(), Error> {
    let is_file = std::fs::metadata(path)
        .map_err(|e| format!("Failed to read '{}': {}", path, e))?
        .is_file();
    if is_file != is_tar(path) {
        return Err(format!("'{}' is neither a folder nor a .tar file", path).into());
    }
    let mut cmd = tokio::process::Command::new(if is_file { "cat" } else { "tar" });
    if is_file {
        cmd.arg("--").arg(path);
    } else {
        cmd.args(["--create", "--file=-", "--directory", path, "."]);
    }
    let mut child = cmd.stdout(Stdio::piped()).kill_on_drop(true).spawn()?;
    let stdout = child.stdout.take().ok_or("No output")?;

    let (tx, rx) = mpsc::channel(4);
    // The response tells why the node stopped reading
    let send = async move {
        let sent = async {
            transfer::send_part(Part::Target(target), &tx, identity).await?;
            transfer::send(stdout, &tx, identity).await
        };
        let Ok(hash) = sent.await else {
            return true;
        };
        // Without the hash the node ignores what it got
        let is_complete = child.wait().await.is_ok_and(|status| status.success());
        if is_complete {
            let _ = transfer::send_part(Part::Sha256(hash), &tx, identity).await;
        }
        is_complete
    };
    let (is_complete, response) = tokio::join!(send, node.push_volume(ReceiverStream::new(rx)));
    match response {
        _ if !is_complete => Err("Could not read all files, nothing was changed".into()),
        Ok(_) => Ok(()),
        Err(e) if e.code() == Code::AlreadyExists => {
            Err(format!("{}, add --replace to delete them", e.message()).into())
        }
        Err(e) => Err(message(e).into()),
    }
}

async fn pull(node: &mut Client, request: PullVolumeRequest, path: &str) -> Result<(), Error> {
    if Path::new(path).exists() {
        return Err(format!("'{}' already exists", path).into());
    }
    let mut stream = node
        .pull_volume(request)
        .await
        .map_err(message)?
        .into_inner();
    let part = format!("{}.part", path.trim_end_matches('/'));
    let result = async {
        // Can contain secrets
        let mut file = tokio::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&part)
            .await?;
        transfer::receive(&mut stream, &mut file).await?;
        file.sync_all().await?;
        if is_tar(path) {
            std::fs::rename(&part, path)?;
            return Ok(());
        }
        std::fs::create_dir(path)?;
        let status = Command::new("tar")
            .args(["--extract", "--file", &part, "--directory", path])
            .status()?;
        if !status.success() {
            return Err(format!("Not all files could be written to '{}'", path).into());
        }
        Ok(())
    }
    .await;
    let _ = std::fs::remove_file(&part);
    result
}

fn finish(response: ChangeAppResponse, done: &str) {
    if response.accepted {
        println!("{}", done);
    } else {
        eprintln!("Not accepted: {}", response.error);
        std::process::exit(1);
    }
}

fn message(status: tonic::Status) -> String {
    status.message().to_string()
}

/// Read undergrid.toml and encrypt the files of the app
fn load(dir: &Path, token: &Token) -> Result<App, Error> {
    let path = dir.join("undergrid.toml");
    let contents = std::fs::read_to_string(&path)
        .map_err(|e| format!("Failed to read '{}': {}", path.display(), e))?;
    let def = toml::from_str::<AppFile>(&contents)
        .map_err(|e| format!("Invalid TOML: {}", e))?
        .app;

    let compose = COMPOSE_FILES
        .into_iter()
        .find(|f| dir.join(f).exists())
        .ok_or_else(|| format!("No docker-compose.yml in '{}'", dir.display()))?;
    let mut files = vec![compose.to_string()];
    if dir.join(".env").exists() {
        files.push(".env".to_string());
    }
    for file in def.files {
        let inside = Path::new(&file)
            .components()
            .all(|c| matches!(c, Component::Normal(_) | Component::CurDir));
        if !inside {
            return Err(format!("'{}' is not inside the folder of the app", file).into());
        }
        files.push(file);
    }

    let output = Command::new("tar")
        .args(["--create", "--gzip", "--dereference", "--file=-"])
        .arg("--directory")
        .arg(dir)
        .arg("--")
        .args(&files)
        .output()?;
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).trim().into());
    }

    Ok(App {
        bundle: secrets::seal(token, &def.id, &output.stdout)?,
        id: def.id,
        cpu_cores: def.cpu_cores,
        memory_bytes: def.memory_bytes,
        disk_bytes: def.disk_bytes,
        gpu: def.gpu,
        ..Default::default()
    })
}

fn describe(status: &AppStatus) -> String {
    let app = status.app.clone().unwrap_or_default();
    let place = if app.node_id.is_empty() {
        "waiting for a node with enough free CPU, memory, disk or a GPU".to_string()
    } else if !status.online {
        format!("node {} is offline", status.hostname)
    } else if app.running {
        format!("on {}", status.hostname)
    } else {
        format!("on {}, stopped", status.hostname)
    };
    let mut text = format!("{}: {}\n", app.id, place);

    let report = status.report.clone().unwrap_or_default();
    if report.services.is_empty() && report.error.is_empty() && status.online && app.running {
        text += "  starting\n";
    }
    for service in report.services {
        let detail = match (service.state.as_str(), service.health.as_str()) {
            ("exited", _) => format!(" with code {}", service.exit_code),
            (_, "") => String::new(),
            (_, health) => format!(", {}", health),
        };
        let restarts = match service.restarts {
            0 => String::new(),
            1 => ", restarted once".to_string(),
            n => format!(", restarted {} times", n),
        };
        text += &format!(
            "  {}: {}{}{}\n",
            service.name, service.state, detail, restarts
        );
    }
    if !app.failed_nodes.is_empty() {
        text += "  Moved here because it kept failing on another node\n";
    }
    if report.failing {
        text += "  Restarting does not help, it moves once another node has room\n";
    }
    if !report.error.is_empty() {
        text += &format!("  Problem: {}\n", report.error.replace('\n', "\n    "));
    }
    text
}
