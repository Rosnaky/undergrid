use std::{
    collections::BTreeMap,
    fs, io,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};

use mesh::{
    auth::Token,
    secrets, transfer,
    undergrid::{App, VolumeData, volume_data::Part},
};
use tokio::{process::Command, sync::mpsc::Sender};
use tokio_stream::Stream;
use tonic::Status;

use crate::apps::{
    compose::{Compose, START_TIMEOUT, docker, output, volume_projects},
    deployment, marker, restored_marker,
};

/// Reads and writes volumes, since their files belong to the users of the containers
pub const HELPER_IMAGE: &str = "alpine:3";

/// Its files would be missing in every copy
const CHECK: &str = r#"
if [ -e /volume/.undergrid-old ]; then
    echo "Replacing the files of a volume was interrupted, the old ones are in .undergrid-old" >&2
    exit 1
fi
"#;

const EXPORT: &str = "tar -C /volume --exclude './.undergrid-*' -cf - .";

/// The old files stay in place until everything has arrived
const EXTRACT: &str = "cd /volume && rm -rf .undergrid-new .undergrid-trash \
    && mkdir .undergrid-new \
    && tar -C .undergrid-new --numeric-owner -xpf - && cat > /dev/null";

const DISCARD: &str = "rm -rf /volume/.undergrid-new";

/// The first argument is the owner of the files, the ones they had if empty
const SWAP: &str = r#"
set -e
cd /volume
move() (
    cd "$1"
    for f in .[!.]* ..?* *; do
        case "$f" in .undergrid-*) continue ;; esac
        if [ -e "$f" ] || [ -L "$f" ]; then mv -- "$f" "$2"; fi
    done
)
if [ -n "$1" ]; then
    chown -Rh "$(stat -c %u:%g .)" .undergrid-new
else
    chown "$(stat -c %u:%g .undergrid-new)" .
    chmod "$(stat -c %a .undergrid-new)" .
fi
mkdir .undergrid-old
move /volume /volume/.undergrid-old
move /volume/.undergrid-new /volume
mv .undergrid-old .undergrid-trash
sync
rm -rf .undergrid-new .undergrid-trash
"#;

/// Volumes and files of an app on this node
pub struct AppData {
    compose: Compose,
    root: PathBuf,
    id: String,
}

impl AppData {
    pub fn new(root: &Path, port: u16, id: &str) -> Self {
        Self {
            compose: super::compose(root, port, id),
            root: root.to_path_buf(),
            id: id.to_string(),
        }
    }

    pub fn is_deployed(&self, app: &App) -> bool {
        fs::read_to_string(marker(&self.root, &self.id)).is_ok_and(|d| d == deployment(app))
    }

    /// Docker's name of each volume in the compose file
    pub async fn volumes(&self) -> Result<BTreeMap<String, String>, String> {
        self.compose.volumes().await
    }

    pub async fn volume(&self, name: &str) -> Result<String, String> {
        let volumes = self.volumes().await?;
        volumes.get(name).cloned().ok_or_else(|| {
            let names: Vec<&str> = volumes.keys().map(String::as_str).collect();
            format!("Unknown volume {}, the app has: {}", name, names.join(", "))
        })
    }

    /// Docker keeps volumes that were taken out of the compose file, so copies contain them too
    pub async fn volume_or_create(&self, name: &str) -> Result<String, String> {
        match self.volumes().await?.remove(name) {
            Some(volume) => Ok(volume),
            None => self.compose.create_volume(name).await,
        }
    }

    /// Data that would be left behind, since it is not in a named volume
    pub async fn unnamed_volume(&self) -> Result<Option<String>, String> {
        let volumes = self.volumes().await?;
        let mounts = self.compose.volume_mounts().await?;
        Ok(mounts
            .into_iter()
            .find(|(name, _)| !volumes.values().any(|v| v == name))
            .map(|(_, path)| path))
    }

    pub fn exec(&self, service: &str, command: &[String]) -> Command {
        self.compose.exec(service, command)
    }

    pub async fn stop(&self) -> Result<(), String> {
        self.compose.stop().await
    }

    pub async fn start(&self) -> Result<(), String> {
        let config = self.compose.config().await?;
        self.compose.up(&config, false).await
    }

    /// Containers can run on for minutes after `app stop`
    pub async fn is_running(&self) -> Result<bool, String> {
        Ok(super::is_running(&self.compose.services().await?))
    }

    pub async fn pause(&self) -> Result<(), String> {
        self.compose.pause().await
    }

    pub async fn unpause(&self) -> Result<(), String> {
        self.compose.unpause().await
    }

    /// Create the containers and volumes without starting anything
    pub async fn prepare(&self, token: &Token, app: &App) -> Result<(), String> {
        let bundle = secrets::open(token, &self.id, &app.bundle)?;
        self.compose.unpack(&bundle).await?;
        let config = self.compose.config().await?;
        self.compose.pull(&config).await?;
        self.compose.create(&config).await
    }

    /// Remove everything but the volumes
    pub async fn clear(&self) -> Result<(), String> {
        self.compose.down().await?;
        let _ = fs::remove_dir_all(self.root.join(&self.id));
        ignore_missing(fs::remove_file(restored_marker(&self.root, &self.id)))?;
        ignore_missing(fs::remove_file(marker(&self.root, &self.id)))
    }

    pub async fn remove_volumes(&self) -> Result<(), String> {
        self.clear().await?;
        for volume in self.volumes().await?.into_values() {
            let mut cmd = docker();
            cmd.args(["volume", "rm", &volume]);
            output(cmd, None, super::compose::TIMEOUT).await?;
        }
        self.unmark_spare()
    }

    /// Creation time of the app if its volumes here are only a spare copy
    pub fn spare(&self) -> Option<u64> {
        let marker = fs::read_to_string(self.spare_marker()).ok()?;
        marker.split_whitespace().next()?.parse().ok()
    }

    /// The spare volumes are newer than copies up to this time, None if they may be incomplete
    pub fn spare_newer_than(&self) -> Option<u64> {
        let marker = fs::read_to_string(self.spare_marker()).ok()?;
        marker.split_whitespace().nth(1)?.parse().ok()
    }

    pub fn mark_spare(&self, app: &App, newer_than: Option<u64>) -> Result<(), String> {
        fs::create_dir_all(&self.root).map_err(|e| e.to_string())?;
        let newer_than = newer_than.map_or(String::new(), |t| format!(" {}", t));
        let marker = format!("{}{}", app.created_ms, newer_than);
        fs::write(self.spare_marker(), marker).map_err(|e| e.to_string())
    }

    pub fn unmark_spare(&self) -> Result<(), String> {
        ignore_missing(fs::remove_file(self.spare_marker()))
    }

    /// Delete spare volumes, and refuse if there are others
    pub async fn make_room(&self) -> Result<(), String> {
        if self.spare().is_some() {
            self.remove_volumes().await?;
        }
        self.check_room().await
    }

    /// Whether `make_room` would refuse
    pub async fn check_room(&self) -> Result<(), String> {
        if self.spare().is_some() {
            return Ok(());
        }
        match self.volumes().await?.into_values().next() {
            Some(volume) => Err(older_data(&volume)),
            None => Ok(()),
        }
    }

    pub fn mark_restored(&self, app: &App) -> Result<(), String> {
        let id = app.restore.unwrap_or_default().id;
        fs::write(restored_marker(&self.root, &self.id), id.to_string()).map_err(|e| e.to_string())
    }

    /// The app runs here now, so its volumes are not a spare copy anymore
    pub async fn claim_spare(&self, app: &App) -> Result<(), String> {
        match self.spare() {
            // Left over from an older app with the same name
            Some(created) if created != app.created_ms => self.remove_volumes().await,
            Some(_) => self.unmark_spare(),
            None => Ok(()),
        }
    }

    fn spare_marker(&self) -> PathBuf {
        self.root.join(format!("{}.spare", self.id))
    }
}

pub fn older_data(volume: &str) -> String {
    format!(
        "The node still has older data of this app. \
         If you do not need it, remove it there with: docker volume rm {}",
        volume
    )
}

/// Apps with volumes on this node for which `make_room` would refuse
pub async fn with_older_data(root: &Path, port: u16) -> Result<Vec<String>, String> {
    let prefix = super::compose(root, port, "");
    let projects = volume_projects().await?;
    let ids = projects
        .iter()
        .filter_map(|p| p.strip_prefix(prefix.project()))
        .filter(|id| AppData::new(root, port, id).spare().is_none());
    Ok(ids.map(str::to_string).collect())
}

/// Apps with a spare copy that is at least this old
pub fn spares(root: &Path, min_age: Duration) -> Vec<String> {
    fs::read_dir(root)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|e| {
            let modified = e.metadata().and_then(|m| m.modified());
            modified.is_ok_and(|m| m.elapsed().is_ok_and(|age| age >= min_age))
        })
        .filter_map(|e| {
            let name = e.file_name().into_string().ok()?;
            name.strip_suffix(".spare").map(String::from)
        })
        .collect()
}

fn ignore_missing(result: io::Result<()>) -> Result<(), String> {
    match result {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e.to_string()),
        _ => Ok(()),
    }
}

fn helper(volume: &str, script: &str) -> Command {
    let mut cmd = docker();
    cmd.args(["run", "--rm", "-i", "--network", "none", "-v"])
        .arg(format!("{}:/volume", volume))
        .args([HELPER_IMAGE, "sh", "-c"])
        .arg(format!("{}{}", CHECK, script))
        .arg("sh");
    cmd
}

pub async fn is_empty(volume: &str) -> Result<bool, String> {
    let files = output(helper(volume, "ls -A /volume"), None, START_TIMEOUT).await?;
    Ok(files.is_empty())
}

/// Send a volume as a tar file
pub async fn export<T>(
    volume: &str,
    tx: &Sender<T>,
    wrap: fn(VolumeData) -> T,
) -> Result<(), String> {
    let mut child = helper(volume, EXPORT)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|e| format!("Could not run docker: {}", e))?;
    let stdout = child.stdout.take().ok_or("No output")?;
    let (hash, output) = tokio::join!(transfer::send(stdout, tx, wrap), child.wait_with_output());
    let hash = hash?;
    let output = output.map_err(|e| e.to_string())?;
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).trim().to_string());
    }
    transfer::send_part(Part::Sha256(hash), tx, wrap).await
}

/// Write a tar file next to the current files of a volume
pub async fn extract(
    volume: &str,
    stream: &mut (impl Stream<Item = Result<VolumeData, Status>> + Unpin),
) -> Result<(), String> {
    let mut child = helper(volume, EXTRACT)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|e| format!("Could not run docker: {}", e))?;
    let mut stdin = child.stdin.take().ok_or("No input")?;
    let receive = async {
        let result = transfer::receive(stream, &mut stdin).await;
        drop(stdin);
        result
    };
    let (received, output) = tokio::join!(receive, child.wait_with_output());
    let output = output.map_err(|e| e.to_string())?;
    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
    let result = match received {
        Err(e) => Err(format!("{} {}", e, stderr).trim().to_string()),
        Ok(()) if !output.status.success() => Err(stderr),
        Ok(()) => Ok(()),
    };
    if result.is_err() {
        discard(volume).await;
    }
    result
}

pub async fn discard(volume: &str) {
    if let Err(e) = output(helper(volume, DISCARD), None, START_TIMEOUT).await {
        tracing::warn!(volume, "Could not remove unfinished data: {}", e);
    }
}

/// Replace the files of a volume with the extracted ones
pub async fn swap(volume: &str, keep_owners: bool) -> Result<(), String> {
    let mut cmd = helper(volume, SWAP);
    cmd.arg(if keep_owners { "" } else { "volume" });
    output(cmd, None, START_TIMEOUT).await.map(|_| ())
}
