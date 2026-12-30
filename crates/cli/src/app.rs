use std::{
    path::{Component, Path},
    process::Command,
};

use clap::Subcommand;
use mesh::{
    auth::{AddToken, Token},
    secrets,
    undergrid::{
        App, AppAction, AppStatus, ChangeAppRequest, ChangeAppResponse, DeployAppRequest,
        GetAppLogsRequest, GetAppsRequest, node_agent_client::NodeAgentClient,
    },
};
use serde::Deserialize;
use tonic::{service::interceptor::InterceptedService, transport::Channel};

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
        node_id: String::new(),
        running: true,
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
    if !report.error.is_empty() {
        text += &format!("  Problem: {}\n", report.error.replace('\n', "\n    "));
    }
    text
}
