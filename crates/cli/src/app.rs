use std::{
    cmp::Reverse,
    collections::HashSet,
    convert::identity,
    io::{IsTerminal, Write},
    path::{Component, Path},
    process::{Command, Stdio},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use clap::{Subcommand, ValueEnum};
use mesh::{
    auth::{AddToken, Token},
    secrets, transfer,
    undergrid::{
        App, AppAction, AppStatus, ChangeAppRequest, ChangeAppResponse, CopyInfo, CopySource,
        DeployAppRequest, ForgetAppRequest, GetAppLogsRequest, GetAppsRequest, GetAppsResponse,
        MoveAppRequest, PullVolumeRequest, RemoveAppRequest, RestoreAppRequest, VolumeTarget,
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
        /// Data for an app that was removed before
        #[arg(long)]
        data: Option<Data>,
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
    /// Start a stopped app, or a removed one from its last copy
    Start { app: String },
    /// Make a last copy of an app and remove it with its volumes
    Remove {
        app: String,
        /// Leave the volumes on the node instead of making a last copy
        #[arg(long)]
        keep_volumes: bool,
        /// Do not ask
        #[arg(long)]
        yes: bool,
    },
    /// Start an app whose node is gone from its newest copy
    Recover {
        app: String,
        /// Do not ask
        #[arg(long)]
        yes: bool,
    },
    /// Delete all copies of a removed app
    Forget {
        app: String,
        /// Do not ask
        #[arg(long)]
        yes: bool,
    },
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

#[derive(Clone, Copy, PartialEq, ValueEnum)]
pub enum Data {
    /// From the last copy
    Last,
    /// Start empty, the copy is kept
    Fresh,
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

pub type Client = NodeAgentClient<InterceptedService<Channel, AddToken>>;
pub type Error = Box<dyn std::error::Error>;

pub async fn run(command: AppCommands, client: &mut Client, token: &Token) -> Result<(), Error> {
    match command {
        AppCommands::Deploy { dir, data } => {
            let mut app = load(Path::new(&dir), token)?;
            let id = app.id.clone();
            let known = get_apps(client).await?;
            let is_live = live(&known, &id).is_some();
            if is_live && data.is_some() {
                return Err(format!("{} is not removed, an update keeps its data", id).into());
            }
            if !is_live && let Some(copy) = removed(&known, &id) {
                if data.map_or_else(|| ask_for_data(&copy), Ok)? == Data::Last {
                    return restore(client, id, copy.created_ms, Some(app)).await;
                }
                app.empty = true;
            } else if data == Some(Data::Last) {
                return Err(format!("There is no copy of {}", id).into());
            }
            app.empty |= data == Some(Data::Fresh);
            let response = client
                .deploy_app(DeployAppRequest {
                    app: Some(app),
                    ..Default::default()
                })
                .await
                .map_err(message)?
                .into_inner();
            finish(response, &format!("App '{}' deployed", id));
        }
        AppCommands::Status { app } => {
            let response = get_apps(client).await?;
            let found: Vec<&AppStatus> = response
                .apps
                .iter()
                .filter(|s| app.is_none() || s.app.as_ref().map(|a| &a.id) == app.as_ref())
                .collect();
            let removed: Vec<_> = (removed_apps(&response).into_iter())
                .filter(|(_, copy)| app.as_ref().is_none_or(|id| *id == copy.app_id))
                .collect();
            if found.is_empty() && removed.is_empty() {
                println!("No apps found");
            }
            for status in found {
                print!("{}{}", describe(status), describe_copies(status, &response));
            }
            for (name, copy) in removed {
                let places = holders(&response, &copy).join(", ");
                println!("{}: removed, {} on {}", name, describe_copy(&copy), places);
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
        AppCommands::Start { app } => {
            let known = get_apps(client).await?;
            match removed(&known, &app) {
                Some(copy) if live(&known, &app).is_none() => {
                    restore(client, copy.app_id, copy.created_ms, None).await?
                }
                _ => change(client, app, AppAction::Start, "started").await?,
            }
        }
        AppCommands::Remove {
            app,
            keep_volumes,
            yes,
        } => {
            let known = get_apps(client).await?;
            let status = live(&known, &app).ok_or_else(|| format!("Unknown app {}", app))?;
            let is_offline = status.address.is_empty();
            let effect = match (is_offline, keep_volumes) {
                (true, _) => "It is on no online machine, so no last copy is made.".to_string(),
                (_, true) => format!("It stops, and its volumes stay on {}.", status.hostname),
                _ => format!(
                    "It stops, and its volumes on {} are deleted after a last copy.",
                    status.hostname
                ),
            };
            println!("{}", effect);
            confirm(&format!("Remove '{}'?", app), yes)?;
            if is_offline {
                // Its node only removes the containers once it is back
                return change(client, app, AppAction::Remove, "removed").await;
            }
            if !keep_volumes {
                println!("Making a last copy of '{}', this can take a while...", app);
            }
            let request = RemoveAppRequest {
                app_id: app.clone(),
                keep_volumes,
            };
            let mut node = node_of(client, &app, token).await?;
            node.remove_app(request).await.map_err(message)?;
            println!("App '{}' removed", app);
        }
        AppCommands::Recover { app, yes } => {
            let known = get_apps(client).await?;
            let status = live(&known, &app).ok_or_else(|| format!("Unknown app {}", app))?;
            if status.online {
                return Err(format!("{} is online, use app move", status.hostname).into());
            }
            let created_ms = status.app.as_ref().map_or(0, |a| a.created_ms);
            let copy = newest_copies(&known)
                .into_iter()
                .find(|c| c.app_id == app && c.created_ms == created_ms)
                .ok_or("No online machine has a copy of this app")?;
            println!("Found a {}, newer data is lost.", describe_copy(&copy));
            println!("Make sure that its old machine is off, or the app runs twice.");
            confirm("Recover the app?", yes)?;
            restore(client, app, 0, None).await?;
        }
        AppCommands::Forget { app, yes } => {
            let known = get_apps(client).await?;
            let copy = removed(&known, &app).ok_or_else(|| format!("No removed app {}", app))?;
            let places = holders(&known, &copy).join(", ");
            println!("{} on {}", describe_copy(&copy), places);
            println!("Machines that are off keep their copy, run this again once they are on.");
            confirm("Delete it for good?", yes)?;
            let request = ForgetAppRequest {
                app_id: copy.app_id,
                created_ms: copy.created_ms,
            };
            let response = client.forget_app(request).await.map_err(message)?;
            finish(
                response.into_inner(),
                &format!("Copies of '{}' deleted", app),
            );
        }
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
                })
                .await
                .map_err(message)?;
            println!("App '{}' moved to {}", app, node);
        }
    }
    Ok(())
}

async fn get_apps(client: &mut Client) -> Result<GetAppsResponse, Error> {
    let response = client.get_apps(GetAppsRequest {}).await;
    Ok(response.map_err(message)?.into_inner())
}

fn live<'a>(known: &'a GetAppsResponse, id: &str) -> Option<&'a AppStatus> {
    let mut apps = known.apps.iter();
    apps.find(|s| s.app.as_ref().is_some_and(|a| a.id == id))
}

/// The newest copy of each app, newest first
fn newest_copies(known: &GetAppsResponse) -> Vec<CopyInfo> {
    let copies = known.copies.iter().filter_map(|s| s.copy.clone());
    let mut copies: Vec<CopyInfo> = copies.collect();
    copies.sort_by_key(|c| Reverse(c.taken_ms));
    let mut seen = HashSet::new();
    copies.retain(|c| seen.insert((c.app_id.clone(), c.created_ms)));
    copies
}

fn holders(known: &GetAppsResponse, copy: &CopyInfo) -> Vec<String> {
    let sources = known.copies.iter();
    let sources = sources.filter(|s| {
        (s.copy.as_ref())
            .is_some_and(|c| (&c.app_id, c.created_ms) == (&copy.app_id, copy.created_ms))
    });
    let describe = |s: &CopySource| match &s.copy {
        Some(c) if c.taken_ms < copy.taken_ms => format!("{} ({})", s.hostname, describe_copy(c)),
        _ => s.hostname.clone(),
    };
    sources.map(describe).collect()
}

/// Copies of removed apps, named after the app and the day it was created
fn removed_apps(known: &GetAppsResponse) -> Vec<(String, CopyInfo)> {
    let mut copies = newest_copies(known);
    copies.retain(|c| {
        let app = live(known, &c.app_id).and_then(|s| s.app.as_ref());
        app.is_none_or(|a| a.created_ms != c.created_ms)
    });
    let name = |c: &CopyInfo, format| format!("{}@{}", c.app_id, date(c.created_ms, format));
    let days: Vec<String> = copies.iter().map(|c| name(c, "+%F")).collect();
    let named = copies.into_iter().zip(&days).map(|(copy, day)| {
        let is_unique = days.iter().filter(|d| *d == day).count() == 1;
        let name = if is_unique {
            day.clone()
        } else {
            name(&copy, "+%FT%T")
        };
        (name, copy)
    });
    named.collect()
}

/// Find a removed app by its ID or by the name with the date
fn removed(known: &GetAppsResponse, app: &str) -> Option<CopyInfo> {
    let mut apps = removed_apps(known).into_iter();
    apps.find(|(name, copy)| name == app || copy.app_id == app)
        .map(|(_, copy)| copy)
}

fn date(ms: u64, format: &str) -> String {
    let output = Command::new("date")
        .arg("-d")
        .arg(format!("@{}", ms / 1000))
        .arg(format)
        .output();
    match output {
        Ok(o) if o.status.success() => String::from_utf8_lossy(&o.stdout).trim().to_string(),
        _ => ms.to_string(),
    }
}

fn describe_copy(copy: &CopyInfo) -> String {
    let mb = copy.bytes.div_ceil(1_000_000);
    format!("copy from {} ({} MB)", age(copy.taken_ms), mb)
}

fn age(ms: u64) -> String {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    let minutes = now.map_or(0, |t| t.as_millis() as u64).saturating_sub(ms) / 60_000;
    match minutes {
        0 => "just now".to_string(),
        1..120 => format!("{} min ago", minutes),
        120..2880 => format!("{} hours ago", minutes / 60),
        _ => format!("{} days ago", minutes / 1440),
    }
}

/// None if nobody can answer
fn ask(question: &str) -> Option<String> {
    if !std::io::stdin().is_terminal() {
        return None;
    }
    print!("{} ", question);
    let _ = std::io::stdout().flush();
    let mut answer = String::new();
    std::io::stdin().read_line(&mut answer).ok()?;
    Some(answer.trim().to_lowercase())
}

fn confirm(question: &str, yes: bool) -> Result<(), Error> {
    if yes {
        return Ok(());
    }
    match ask(&format!("{} [y/N]", question)).as_deref() {
        Some("y" | "yes") => Ok(()),
        Some(_) => Err("Nothing was changed".into()),
        None => Err("Add --yes to do this without asking".into()),
    }
}

fn ask_for_data(copy: &CopyInfo) -> Result<Data, Error> {
    println!(
        "{} was removed before, there is a {}.",
        copy.app_id,
        describe_copy(copy)
    );
    match ask("Start with this data or empty? [last/fresh]").as_deref() {
        Some("last") => Ok(Data::Last),
        Some("fresh") => Ok(Data::Fresh),
        Some(_) => Err("Nothing was changed".into()),
        None => Err("Add --data last to use it, or --data fresh to start empty".into()),
    }
}

async fn restore(
    client: &mut Client,
    app_id: String,
    created_ms: u64,
    app: Option<App>,
) -> Result<(), Error> {
    let done = format!("App '{}' starts from its last copy", app_id);
    let request = RestoreAppRequest {
        app_id,
        created_ms,
        app,
    };
    let response = client.restore_app(request).await.map_err(message)?;
    finish(response.into_inner(), &done);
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
    let known = get_apps(client).await?;
    let status = live(&known, app)
        .cloned()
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

fn describe_copies(status: &AppStatus, known: &GetAppsResponse) -> String {
    let app = status.app.clone().unwrap_or_default();
    let mut text = String::new();
    let newest = newest_copies(known);
    let copy = newest
        .iter()
        .find(|c| (&c.app_id, c.created_ms) == (&app.id, app.created_ms));
    if let Some(copy) = copy {
        let places = holders(known, copy);
        text += &format!("  {} on {}\n", describe_copy(copy), places.join(", "));
        if places == [status.hostname.clone()] {
            text += "  No other machine has a copy\n";
        }
    } else if !app.node_id.is_empty() {
        text += "  no copy yet\n";
    }
    if let Some(error) = known.copy_errors.get(&app.id) {
        text += &format!("  Copy problem: {}\n", error.replace('\n', "\n    "));
    }
    text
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
        text += "  It kept failing on another node before\n";
    }
    if report.failing {
        text += "  Restarting does not help, check the logs\n";
    }
    if !report.error.is_empty() {
        text += &format!("  Problem: {}\n", report.error.replace('\n', "\n    "));
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn older_copies_are_shown_as_older() {
        let source = |hostname: &str, taken_ms| CopySource {
            copy: Some(CopyInfo {
                app_id: "x".to_string(),
                taken_ms,
                ..Default::default()
            }),
            hostname: hostname.to_string(),
            ..Default::default()
        };
        let known = GetAppsResponse {
            copies: vec![source("a", 2), source("b", 1)],
            ..Default::default()
        };
        let places = holders(&known, &newest_copies(&known)[0]);
        assert_eq!(places[0], "a");
        assert!(places[1].starts_with("b (copy from"), "{}", places[1]);
    }
}
