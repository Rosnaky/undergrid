use std::{
    cmp::Reverse,
    collections::HashSet,
    convert::identity,
    path::Path,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use clap::ValueEnum;
use mesh::{
    auth::{AddToken, Token},
    secrets, transfer,
    undergrid::{
        App, AppAction, AppStatus, ChangeAppRequest, ChangeAppResponse, CopyInfo, CopySource,
        DeployAppRequest, ForgetAppRequest, GetAppFilesRequest, GetAppsRequest, GetAppsResponse,
        MoveAppRequest, NodeInfo, PullVolumeRequest, RemoveAppRequest, RestoreAppRequest,
        VolumeTarget, node_agent_client::NodeAgentClient, volume_data::Part,
    },
};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Code, transport::Endpoint};

use crate::{
    Client, Error,
    files::{self, BundledFile},
    message, nodes,
};

/// A node that is left alone has to become the leader first
const RESTORE_TIMEOUT: Duration = Duration::from_secs(15);

const APP_FILE: &str = "undergrid.toml";
const COMPOSE_FILES: [&str; 4] = [
    "compose.yaml",
    "compose.yml",
    "docker-compose.yml",
    "docker-compose.yaml",
];

#[derive(Clone, Copy, PartialEq, ValueEnum)]
pub enum Data {
    /// From the last copy
    Last,
    /// Start empty, the copy is kept
    Fresh,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct AppFile {
    app: AppDef,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct AppDef {
    id: String,
    cpu_cores: f64,
    memory_bytes: u64,
    disk_bytes: u64,
    #[serde(default)]
    gpu: bool,
    auto_recover_minutes: Option<u32>,
    /// Files and folders that the containers mount
    #[serde(default)]
    files: Vec<String>,
}

impl AppDef {
    fn parse(text: &str) -> Result<Self, Error> {
        let file = toml::from_str::<AppFile>(text);
        Ok(file
            .map_err(|e| format!("Invalid {}: {}", APP_FILE, e))?
            .app)
    }

    fn apply(self, app: App) -> App {
        App {
            id: self.id,
            cpu_cores: self.cpu_cores,
            memory_bytes: self.memory_bytes,
            disk_bytes: self.disk_bytes,
            gpu: self.gpu,
            auto_recover_minutes: self.auto_recover_minutes,
            ..app
        }
    }
}

fn find_def(files: &[BundledFile]) -> Result<AppDef, Error> {
    let file = files.iter().find(|f| f.path == APP_FILE);
    let file = file.ok_or_else(|| format!("{} is missing", APP_FILE))?;
    AppDef::parse(std::str::from_utf8(&file.data)?)
}

/// The undergrid.toml of an app that was deployed without sending it
fn write_def(app: App, bundled: &[BundledFile]) -> Result<BundledFile, Error> {
    let mut files: Vec<String> = vec![];
    for file in bundled {
        let is_known = COMPOSE_FILES.contains(&&*file.path) || file.path == ".env";
        // A folder comes before the files in it
        if !is_known && !files.iter().any(|f| Path::new(&file.path).starts_with(f)) {
            files.push(file.path.clone());
        }
    }
    let app = AppDef {
        id: app.id,
        cpu_cores: app.cpu_cores,
        memory_bytes: app.memory_bytes,
        disk_bytes: app.disk_bytes,
        gpu: app.gpu,
        auto_recover_minutes: app.auto_recover_minutes,
        files,
    };
    let text = toml::to_string(&AppFile { app })?;
    Ok(BundledFile::new(APP_FILE, text.as_bytes()))
}

/// Use the values of a changed undergrid.toml
fn apply_changes(app: App, old: &[BundledFile], new: &[BundledFile]) -> Result<App, Error> {
    let def = find_def(new)?;
    if def.id != app.id {
        return Err("The id of an app cannot be changed, deploy a new app instead".into());
    }
    if find_def(old).is_ok_and(|old| old.files != def.files) {
        return Err("To change which files an app has, deploy it from its folder".into());
    }
    Ok(def.apply(app))
}

pub async fn get_apps(client: &mut Client) -> Result<GetAppsResponse, Error> {
    let response = client.get_apps(GetAppsRequest {}).await;
    Ok(response.map_err(message)?.into_inner())
}

/// `data` is needed if the app was removed before
pub async fn deploy(
    client: &mut Client,
    known: &GetAppsResponse,
    mut app: App,
    data: Option<Data>,
) -> Result<String, Error> {
    let id = app.id.clone();
    let is_live = live(known, &id).is_some();
    if is_live && data.is_some() {
        return Err(format!("{} is not removed, an update keeps its data", id).into());
    }
    match (data, removed(known, &id)) {
        (Some(Data::Last), Some(copy)) => {
            let request = RestoreAppRequest {
                app_id: id,
                created_ms: copy.created_ms,
                app: Some(app),
                node: None,
            };
            return restore(client, request).await;
        }
        (Some(Data::Last), None) => return Err(format!("There is no copy of {}", id).into()),
        (None, Some(_)) if !is_live => {
            return Err(format!("{} was removed before, choose which data to use", id).into());
        }
        _ => {}
    }
    app.empty = data == Some(Data::Fresh);
    let request = DeployAppRequest {
        app: Some(app),
        ..Default::default()
    };
    let response = client.deploy_app(request).await.map_err(message)?;
    finish(response.into_inner(), format!("App '{}' deployed", id))
}

/// Files that an app was deployed with, and which deployment this is
pub async fn get_files(
    client: &mut Client,
    token: &Token,
    app: &str,
) -> Result<(Vec<BundledFile>, String), Error> {
    let request = GetAppFilesRequest {
        app_id: app.to_string(),
    };
    let response = client.get_app_files(request).await.map_err(message)?;
    let sealed = response.into_inner().bundle;
    let mut files = files::read_bundle(&secrets::open(token, app, &sealed)?)?;
    if !files.iter().any(|f| f.path == APP_FILE) {
        let known = get_apps(client).await?;
        files.push(write_def(live_app(&known, app)?, &files)?);
    }
    Ok((files, secrets::deployment(&sealed)))
}

fn live_app(known: &GetAppsResponse, app: &str) -> Result<App, Error> {
    let found = live(known, app).and_then(|s| s.app.clone());
    Ok(found.ok_or_else(|| format!("Unknown app {}", app))?)
}

/// Deploy changed files, unless another version than `replaces` runs by now
pub async fn replace_files(
    client: &mut Client,
    token: &Token,
    app: &str,
    old: &[BundledFile],
    new: &[BundledFile],
    replaces: String,
) -> Result<String, Error> {
    let known = get_apps(client).await?;
    let changed = apply_changes(live_app(&known, app)?, old, new)?;
    let request = DeployAppRequest {
        app: Some(App {
            bundle: secrets::seal(token, app, &files::write_bundle(new)?)?,
            failed_nodes: Default::default(),
            ..changed
        }),
        replaces,
    };
    let response = client.deploy_app(request).await.map_err(message)?;
    finish(response.into_inner(), format!("App '{}' deployed", app))
}

/// Start a stopped app, or a removed one from its last copy
pub async fn start(client: &mut Client, app: &str) -> Result<String, Error> {
    let known = get_apps(client).await?;
    match removed(&known, app) {
        Some(copy) if live(&known, app).is_none() => {
            let request = RestoreAppRequest {
                app_id: copy.app_id,
                created_ms: copy.created_ms,
                ..Default::default()
            };
            restore(client, request).await
        }
        _ => change(client, app, AppAction::Start, "started").await,
    }
}

pub async fn stop(client: &mut Client, app: &str) -> Result<String, Error> {
    change(client, app, AppAction::Stop, "stopped").await
}

pub fn describe_removal(status: &AppStatus, keep_volumes: bool) -> String {
    let node = &status.hostname;
    match (status.address.is_empty(), keep_volumes) {
        (true, _) => "It is on no online machine, so no last copy is made.".to_string(),
        (_, true) => format!("It stops, and its volumes stay on {}.", node),
        _ => format!(
            "It stops, and its volumes on {} are deleted after a last copy.",
            node
        ),
    }
}

/// Without a last copy. Its node only removes the containers once it is back
pub async fn remove_offline(client: &mut Client, app: &str) -> Result<String, Error> {
    change(client, app, AppAction::Remove, "removed").await
}

/// Makes a last copy unless the volumes are kept. Fails if the node is offline
pub async fn remove(
    client: &mut Client,
    token: &Token,
    app: &str,
    keep_volumes: bool,
) -> Result<String, Error> {
    let request = RemoveAppRequest {
        app_id: app.to_string(),
        keep_volumes,
    };
    let mut node = node_of(client, app, token).await?;
    node.remove_app(request).await.map_err(message)?;
    Ok(format!("App '{}' removed", app))
}

/// The newest copy of an app whose node is gone
pub fn recoverable(known: &GetAppsResponse, app: &str) -> Result<CopyInfo, Error> {
    let status = live(known, app).ok_or_else(|| format!("Unknown app {}", app))?;
    if status.online {
        return Err(format!("{} is online, use app move", status.hostname).into());
    }
    let created_ms = status.app.as_ref().map_or(0, |a| a.created_ms);
    newest_copies(known)
        .into_iter()
        .find(|c| c.app_id == app && c.created_ms == created_ms)
        .ok_or_else(|| "No online machine has a copy of this app".into())
}

/// With 2 nodes nothing can change until the one that is gone is removed
pub fn blocked_by<'a>(
    members: &[&'a NodeInfo],
    leader_id: Option<&str>,
    status: &AppStatus,
) -> Option<&'a NodeInfo> {
    if leader_id.is_some() || members.len() != 2 || status.online {
        return None;
    }
    let node_id = &status.app.as_ref()?.node_id;
    members.iter().find(|n| n.node_id == *node_id).copied()
}

pub fn describe_recovery(copy: &CopyInfo, old: &str, is_blocked: bool) -> String {
    let mut text = format!(
        "{} is offline, so the app starts from its {}. Newer data is lost. \
         Make sure that {} is off, or the app runs twice.",
        old,
        describe_copy(copy),
        old
    );
    if is_blocked {
        text += &format!(
            " {} is also removed from the cluster, since nothing can change without it. \
             It joins again when it is back.",
            old
        );
    }
    text
}

/// Start an app whose node is gone from its newest copy. `blocked_by` is removed first
pub async fn recover(
    client: &mut Client,
    app: &str,
    node: Option<String>,
    blocked_by: Option<&NodeInfo>,
) -> Result<String, Error> {
    if let Some(old) = blocked_by {
        nodes::remove(client, &old.node_id).await?;
    }
    let request = RestoreAppRequest {
        app_id: app.to_string(),
        node,
        ..Default::default()
    };
    restore(client, request).await
}

/// Delete the copies of a removed app
pub async fn forget(client: &mut Client, copy: CopyInfo) -> Result<String, Error> {
    let done = format!("Copies of '{}' deleted", copy.app_id);
    let request = ForgetAppRequest {
        app_id: copy.app_id,
        created_ms: copy.created_ms,
    };
    let response = client.forget_app(request).await.map_err(message)?;
    finish(response.into_inner(), done)
}

pub async fn move_to(
    client: &mut Client,
    token: &Token,
    app: &str,
    node: &str,
) -> Result<String, Error> {
    let request = MoveAppRequest {
        app_id: app.to_string(),
        hostname: node.to_string(),
    };
    let mut old = node_of(client, app, token).await?;
    old.move_app(request).await.map_err(message)?;
    Ok(format!("App '{}' moved to {}", app, node))
}

pub fn live<'a>(known: &'a GetAppsResponse, id: &str) -> Option<&'a AppStatus> {
    let mut apps = known.apps.iter();
    apps.find(|s| s.app.as_ref().is_some_and(|a| a.id == id))
}

/// The newest copy of each app, newest first
pub fn newest_copies(known: &GetAppsResponse) -> Vec<CopyInfo> {
    let copies = known.copies.iter().filter_map(|s| s.copy.clone());
    let mut copies: Vec<CopyInfo> = copies.collect();
    copies.sort_by_key(|c| Reverse(c.taken_ms));
    let mut seen = HashSet::new();
    copies.retain(|c| seen.insert((c.app_id.clone(), c.created_ms)));
    copies
}

pub fn holders(known: &GetAppsResponse, copy: &CopyInfo) -> Vec<String> {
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
pub fn removed_apps(known: &GetAppsResponse) -> Vec<(String, CopyInfo)> {
    let mut copies = newest_copies(known);
    copies.retain(|c| {
        let app = live(known, &c.app_id).and_then(|s| s.app.as_ref());
        app.is_none_or(|a| a.created_ms != c.created_ms)
    });
    let name = |c: &CopyInfo, with_time| format!("{}@{}", c.app_id, date(c.created_ms, with_time));
    let days: Vec<String> = copies.iter().map(|c| name(c, false)).collect();
    let named = copies.into_iter().zip(&days).map(|(copy, day)| {
        let is_unique = days.iter().filter(|d| *d == day).count() == 1;
        let name = if is_unique {
            day.clone()
        } else {
            name(&copy, true)
        };
        (name, copy)
    });
    named.collect()
}

/// Find a removed app by its ID or by the name with the date
pub fn removed(known: &GetAppsResponse, app: &str) -> Option<CopyInfo> {
    let mut apps = removed_apps(known).into_iter();
    apps.find(|(name, copy)| name == app || copy.app_id == app)
        .map(|(_, copy)| copy)
}

/// Date in UTC, optionally with the time
fn date(ms: u64, with_time: bool) -> String {
    let secs = ms / 1000;
    // Years start in March so that leap days come last
    let days = secs / 86400 + 719_468;
    let era_day = days % 146_097;
    let era_year = (era_day - era_day / 1460 + era_day / 36_524 - era_day / 146_096) / 365;
    let year_day = era_day - (365 * era_year + era_year / 4 - era_year / 100);
    let month = (5 * year_day + 2) / 153;
    let day = year_day - (153 * month + 2) / 5 + 1;
    let month = if month < 10 { month + 3 } else { month - 9 };
    let year = days / 146_097 * 400 + era_year + (month <= 2) as u64;
    let date = format!("{:04}-{:02}-{:02}", year, month, day);
    if !with_time {
        return date;
    }
    let (hours, minutes) = (secs / 3600 % 24, secs / 60 % 60);
    format!("{}T{:02}:{:02}:{:02}", date, hours, minutes, secs % 60)
}

pub fn describe_copy(copy: &CopyInfo) -> String {
    let mb = copy.bytes.div_ceil(1_000_000);
    format!("copy from {} ({} MB)", age(copy.taken_ms), mb)
}

pub fn age(ms: u64) -> String {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    let minutes = now.map_or(0, |t| t.as_millis() as u64).saturating_sub(ms) / 60_000;
    match minutes {
        0 => "just now".to_string(),
        1..120 => format!("{} min ago", minutes),
        120..2880 => format!("{} hours ago", minutes / 60),
        _ => format!("{} days ago", minutes / 1440),
    }
}

async fn restore(client: &mut Client, request: RestoreAppRequest) -> Result<String, Error> {
    let done = format!("App '{}' starts from its last copy", request.app_id);
    let start = Instant::now();
    loop {
        match client.restore_app(request.clone()).await {
            Err(e) if e.code() == Code::Unavailable && start.elapsed() < RESTORE_TIMEOUT => {
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            response => return finish(response.map_err(message)?.into_inner(), done),
        }
    }
}

async fn change(
    client: &mut Client,
    app_id: &str,
    action: AppAction,
    done: &str,
) -> Result<String, Error> {
    let response = client
        .change_app(ChangeAppRequest {
            app_id: app_id.to_string(),
            action: action as i32,
        })
        .await
        .map_err(message)?
        .into_inner();
    finish(response, format!("App '{}' {}", app_id, done))
}

/// Data goes directly to the node that runs the app
pub async fn node_of(client: &mut Client, app: &str, token: &Token) -> Result<Client, Error> {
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

/// Copy a folder or a .tar file into a volume
pub async fn push(
    node: &mut Client,
    app: &str,
    volume: &str,
    path: &str,
    replace: bool,
) -> Result<String, Error> {
    let is_file = std::fs::metadata(path)
        .map_err(|e| format!("Failed to read '{}': {}", path, e))?
        .is_file();
    if is_file != is_tar(path) {
        return Err(format!("'{}' is neither a folder nor a .tar file", path).into());
    }
    let target = VolumeTarget {
        app_id: app.to_string(),
        volume: volume.to_string(),
        keep_owners: is_file,
        replace,
    };
    let (mut reader, read) = files::read_as_tar(path, is_file).await?;

    let (tx, rx) = mpsc::channel(4);
    // The response tells why the node stopped reading
    let send = async move {
        let sent = async {
            transfer::send_part(Part::Target(target), &tx, identity).await?;
            transfer::send(&mut reader, &tx, identity).await
        };
        let Ok(hash) = sent.await else {
            return Ok(());
        };
        // Without the hash the node ignores what it got
        read.await??;
        let _ = transfer::send_part(Part::Sha256(hash), &tx, identity).await;
        Ok::<_, Error>(())
    };
    let (sent, response) = tokio::join!(send, node.push_volume(ReceiverStream::new(rx)));
    if let Err(e) = sent {
        return Err(format!("Nothing was changed, could not read {}", e).into());
    }
    match response {
        Ok(_) => Ok(format!("Copied '{}'", path)),
        Err(e) if e.code() == Code::AlreadyExists => {
            Err(format!("{}, use replace to delete them", e.message()).into())
        }
        Err(e) => Err(message(e)),
    }
}

/// Copy a volume to a new folder or .tar file
pub async fn pull(node: &mut Client, app: &str, volume: &str, path: &str) -> Result<String, Error> {
    if Path::new(path).exists() {
        return Err(format!("'{}' already exists", path).into());
    }
    let request = PullVolumeRequest {
        app_id: app.to_string(),
        volume: volume.to_string(),
    };
    let part = format!("{}.part", path.trim_end_matches(['/', '\\']));
    let mut file = files::create_private(&part).await.map_err(|e| {
        if e.kind() != std::io::ErrorKind::AlreadyExists {
            return format!("Failed to create '{}': {}", part, e);
        }
        format!(
            "'{}' exists, delete it if nothing is being saved there",
            part
        )
    })?;
    let result = async {
        let response = node.pull_volume(request).await.map_err(message)?;
        let mut stream = response.into_inner();
        transfer::receive(&mut stream, &mut file).await?;
        file.sync_all().await?;
        if is_tar(path) {
            std::fs::rename(&part, path)?;
            return Ok(());
        }
        files::unpack(&part, path).await
    };
    let result: Result<(), Error> = result.await;
    let _ = std::fs::remove_file(&part);
    result.map(|()| format!("Saved to '{}'", path))
}

fn finish(response: ChangeAppResponse, done: String) -> Result<String, Error> {
    if response.accepted {
        Ok(done)
    } else {
        Err(format!("Not accepted: {}", response.error).into())
    }
}

/// Read undergrid.toml and encrypt the files of the app
pub fn load(dir: &Path, token: &Token) -> Result<App, Error> {
    let path = dir.join(APP_FILE);
    let contents = std::fs::read_to_string(&path)
        .map_err(|e| format!("Failed to read '{}': {}", path.display(), e))?;
    let def = AppDef::parse(&contents)?;

    let compose = COMPOSE_FILES
        .into_iter()
        .find(|f| dir.join(f).exists())
        .ok_or_else(|| format!("No docker-compose.yml in '{}'", dir.display()))?;
    let mut paths = vec![APP_FILE.to_string(), compose.to_string()];
    if dir.join(".env").exists() {
        paths.push(".env".to_string());
    }
    paths.extend(def.files.iter().cloned());

    let bundle = secrets::seal(token, &def.id, &files::bundle(dir, &paths)?)?;
    Ok(def.apply(App {
        bundle,
        ..Default::default()
    }))
}

pub fn describe_copies(status: &AppStatus, known: &GetAppsResponse) -> String {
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

pub fn describe(status: &AppStatus) -> String {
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
    if !status.recovery.is_empty() {
        text += &format!("  {}\n", status.recovery);
    }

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

    #[test]
    fn undergrid_toml_can_be_changed() {
        let file = |path: &str, text: &str| BundledFile::new(path, text.as_bytes());
        let app = App {
            id: "x".to_string(),
            cpu_cores: 1.0,
            memory_bytes: 5,
            node_id: "node".to_string(),
            auto_recover_minutes: Some(10),
            ..Default::default()
        };
        let bundled = ["docker-compose.yml", ".env", "a", "a/b", "ab", "c/d"];
        let bundled = bundled.map(|path| file(path, ""));
        // Without the file in the bundle it is made from what runs
        let old = [write_def(app.clone(), &bundled).unwrap()];
        let text = String::from_utf8(old[0].data.clone()).unwrap();
        assert!(text.contains(r#"files = ["a", "ab", "c/d"]"#), "{}", text);
        assert_eq!(apply_changes(app.clone(), &old, &old).unwrap(), app);

        let change = |from: &str, to: &str| {
            assert!(text.contains(from));
            let new = [file(APP_FILE, &text.replace(from, to))];
            apply_changes(app.clone(), &old, &new).map_err(|e| e.to_string())
        };
        let changed = change("auto_recover_minutes = 10", "").unwrap();
        assert_eq!(changed.auto_recover_minutes, None);
        assert_eq!(changed.node_id, "node");
        let changed = change("cpu_cores = 1.0", "cpu_cores = 2.5").unwrap();
        assert_eq!(changed.cpu_cores, 2.5);
        // Deployed by a version that did not check it
        let broken = [file(APP_FILE, &format!("{}[old]\n", text))];
        assert!(apply_changes(app.clone(), &broken, &old).is_ok());
        for (from, to, error) in [
            (r#""x""#, r#""y""#, "id of an app"),
            (r#""ab""#, r#""new""#, "from its folder"),
            ("gpu", "gpus", "unknown field"),
            ("[app]", "gpu = true\n[app]", "unknown field"),
        ] {
            assert!(change(from, to).unwrap_err().contains(error));
        }
    }

    #[test]
    fn dates_are_right() {
        for (secs, expected) in [
            (0, "1970-01-01T00:00:00"),
            (951_782_399, "2000-02-28T23:59:59"),
            (951_782_400, "2000-02-29T00:00:00"),
            (1_735_689_599, "2024-12-31T23:59:59"),
            (1_798_615_076, "2026-12-30T07:17:56"),
        ] {
            assert_eq!(date(secs * 1000, true), expected);
            assert_eq!(date(secs * 1000, false), expected[..10]);
        }
    }

    #[test]
    fn only_a_pair_is_blocked_by_its_lost_node() {
        let node = |id: &str| NodeInfo {
            node_id: id.to_string(),
            ..Default::default()
        };
        let nodes = ["a", "b", "c"].map(node);
        let all: Vec<_> = nodes.iter().collect();
        let status = |online| AppStatus {
            app: Some(App {
                node_id: "b".to_string(),
                ..Default::default()
            }),
            online,
            ..Default::default()
        };
        let offline = status(false);
        assert_eq!(blocked_by(&all[..2], None, &offline), Some(&nodes[1]));
        assert_eq!(blocked_by(&all[..2], Some("a"), &offline), None);
        assert_eq!(blocked_by(&all[..2], None, &status(true)), None);
        assert_eq!(blocked_by(&all, None, &offline), None);
    }
}
