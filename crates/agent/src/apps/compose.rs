use std::{
    collections::{BTreeMap, HashSet},
    fs,
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};

use mesh::undergrid::ServiceReport;
use serde_json::Value;
use tokio::{io::AsyncWriteExt, process::Command};

pub const TIMEOUT: Duration = Duration::from_secs(60);
/// Pulling images and waiting for health checks takes a while
pub const START_TIMEOUT: Duration = Duration::from_secs(30 * 60);

/// A compose project in its own folder
pub struct Compose {
    project: String,
    dir: PathBuf,
}

/// Compose file with all variables filled in
#[derive(Debug)]
pub struct Config {
    json: Vec<u8>,
    /// Services that should always run, unlike e.g. migrations
    pub always_running: Vec<String>,
}

impl Compose {
    pub fn new(project: String, dir: PathBuf) -> Self {
        Self { project, dir }
    }

    pub fn project(&self) -> &str {
        &self.project
    }

    /// Replace the folder with the files of a bundle
    pub async fn unpack(&self, bundle: &[u8]) -> Result<(), String> {
        if self.dir.exists() {
            fs::remove_dir_all(&self.dir)
                .map_err(|e| format!("Could not replace {}: {}", self.dir.display(), e))?;
        }
        // Contains secrets
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&self.dir)
            .map_err(|e| format!("Could not create {}: {}", self.dir.display(), e))?;
        let mut tar = Command::new("tar");
        tar.arg("-xzf").arg("-").arg("-C").arg(&self.dir);
        output(tar, Some(bundle), TIMEOUT).await.map(|_| ())
    }

    pub async fn config(&self) -> Result<Config, String> {
        let mut cmd = self.command(&self.dir);
        cmd.args(["config", "--format", "json"]);
        parse_config(&output(cmd, None, TIMEOUT).await?, &self.dir)
    }

    pub async fn pull(&self, config: &Config) -> Result<(), String> {
        // Images may only exist on this machine
        self.with_config(config, &["pull", "--quiet", "--ignore-pull-failures"])
            .await
    }

    pub async fn up(&self, config: &Config, recreate: bool) -> Result<(), String> {
        let mut args = vec!["up", "--detach", "--remove-orphans", "--quiet-pull"];
        if recreate {
            // Otherwise changed files are not noticed
            args.push("--force-recreate");
        }
        self.with_config(config, &args).await
    }

    /// Create the containers and volumes but start nothing
    pub async fn create(&self, config: &Config) -> Result<(), String> {
        self.with_config(config, &["up", "--no-start", "--quiet-pull"])
            .await
    }

    pub async fn restart(&self, service: &str) -> Result<(), String> {
        self.without_config(&["restart", "--", service])
            .await
            .map(|_| ())
    }

    pub async fn stop(&self) -> Result<(), String> {
        self.without_config(&["stop"]).await.map(|_| ())
    }

    /// Does not wait for services that take long to stop
    pub async fn stop_quickly(&self) -> Result<(), String> {
        self.without_config(&["stop", "-t", "10"]).await.map(|_| ())
    }

    pub async fn pause(&self) -> Result<(), String> {
        self.without_config(&["pause"]).await.map(|_| ())
    }

    pub async fn unpause(&self) -> Result<(), String> {
        self.without_config(&["unpause"]).await.map(|_| ())
    }

    /// Remove the containers but keep the volumes
    pub async fn down(&self) -> Result<(), String> {
        self.without_config(&["down", "--remove-orphans"])
            .await
            .map(|_| ())
    }

    /// Names in the compose file and in Docker
    pub async fn volumes(&self) -> Result<BTreeMap<String, String>, String> {
        let mut cmd = docker();
        cmd.args(["volume", "ls", "--filter"])
            .arg(format!("label=com.docker.compose.project={}", self.project))
            .args([
                "--format",
                "{{.Label \"com.docker.compose.volume\"}} {{.Name}}",
            ]);
        Ok(pairs(&output(cmd, None, TIMEOUT).await?).collect())
    }

    /// Create a volume that is not in the compose file
    pub async fn create_volume(&self, name: &str) -> Result<String, String> {
        let volume = format!("{}_{}", self.project, name);
        let mut cmd = docker();
        cmd.args(["volume", "create", "--label"])
            .arg(format!("com.docker.compose.project={}", self.project))
            .arg("--label")
            .arg(format!("com.docker.compose.volume={}", name))
            .arg(&volume);
        output(cmd, None, TIMEOUT).await?;
        Ok(volume)
    }

    /// Docker's name and the path of each mounted volume
    pub async fn volume_mounts(&self) -> Result<Vec<(String, String)>, String> {
        let ids = self.without_config(&["ps", "--all", "--quiet"]).await?;
        let ids = String::from_utf8_lossy(&ids).to_string();
        if ids.trim().is_empty() {
            return Ok(vec![]);
        }
        let mut cmd = docker();
        cmd.args(["inspect", "--format"])
            .arg(r#"{{range .Mounts}}{{if eq .Type "volume"}}{{println .Name .Destination}}{{end}}{{end}}"#)
            .args(ids.split_whitespace());
        Ok(pairs(&output(cmd, None, TIMEOUT).await?).collect())
    }

    pub async fn services(&self) -> Result<Vec<ServiceReport>, String> {
        parse_services(
            &self
                .without_config(&["ps", "--all", "--format", "json"])
                .await?,
        )
    }

    pub fn exec(&self, service: &str, command: &[String]) -> Command {
        let mut cmd = self.command(Path::new("/"));
        // It goes on without its client, so it needs a limit in the container.
        // `timeout` of Alpine would only stop the first process
        let limited = format!(
            "(sleep {}; kill -KILL -$$) < /dev/null > /dev/null 2>&1 & exec \"$@\"",
            TIMEOUT.as_secs()
        );
        cmd.args(["exec", "-T", "--", service, "sh", "-c", &limited, "sh"])
            .args(command);
        cmd
    }

    pub async fn logs(&self, service: &str) -> Result<String, String> {
        let mut args = vec!["logs", "--no-color", "--tail", "200", "--"];
        if !service.is_empty() {
            args.push(service);
        }
        let logs = self.without_config(&args).await?;
        let start = logs.len().saturating_sub(1024 * 1024);
        Ok(String::from_utf8_lossy(&logs[start..]).to_string())
    }

    async fn with_config(&self, config: &Config, args: &[&str]) -> Result<(), String> {
        let mut cmd = self.command(&self.dir);
        cmd.arg("--project-directory").arg(&self.dir);
        cmd.args(["-f", "-"]).args(args);
        output(cmd, Some(&config.json), START_TIMEOUT)
            .await
            .map(|_| ())
    }

    async fn without_config(&self, args: &[&str]) -> Result<Vec<u8>, String> {
        let mut cmd = self.command(Path::new("/"));
        cmd.args(args);
        output(cmd, None, TIMEOUT).await
    }

    fn command(&self, dir: &Path) -> Command {
        let mut cmd = docker();
        cmd.args(["compose", "-p", &self.project]).current_dir(dir);
        cmd
    }
}

pub fn docker() -> Command {
    let mut cmd = Command::new("docker");
    // Variables of the agent would override those of the app
    cmd.env_clear().envs(std::env::vars_os().filter(|(k, _)| {
        let k = k.to_string_lossy();
        k == "PATH" || k == "HOME" || k == "XDG_RUNTIME_DIR" || k.starts_with("DOCKER_")
    }));
    cmd
}

fn pairs(text: &[u8]) -> impl Iterator<Item = (String, String)> {
    String::from_utf8_lossy(text)
        .lines()
        .filter_map(|line| line.split_once(' '))
        .map(|(a, b)| (a.to_string(), b.to_string()))
        .collect::<Vec<_>>()
        .into_iter()
}

/// Projects that have volumes in Docker
pub async fn volume_projects() -> Result<HashSet<String>, String> {
    let mut cmd = docker();
    cmd.args(["volume", "ls", "--filter"])
        .arg("label=com.docker.compose.project")
        .args(["--format", "{{.Label \"com.docker.compose.project\"}}"]);
    let projects = output(cmd, None, TIMEOUT).await?;
    let projects = String::from_utf8_lossy(&projects);
    Ok(projects.lines().map(str::to_string).collect())
}

pub async fn output(
    mut cmd: Command,
    stdin: Option<&[u8]>,
    timeout: Duration,
) -> Result<Vec<u8>, String> {
    let run = async {
        let mut child = cmd
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let mut pipe = child.stdin.take();
        let write = async {
            if let (Some(pipe), Some(stdin)) = (&mut pipe, stdin) {
                // The exit code tells more than a closed pipe
                let _ = pipe.write_all(stdin).await;
            }
            drop(pipe);
        };
        tokio::join!(write, child.wait_with_output()).1
    };
    let output = tokio::time::timeout(timeout, run)
        .await
        .map_err(|_| "Docker did not answer in time".to_string())?
        .map_err(|e| format!("Could not run {:?}: {}", cmd.as_std().get_program(), e))?;

    if output.status.success() {
        return Ok(output.stdout);
    }
    let stderr = String::from_utf8_lossy(&output.stderr);
    let stderr = stderr.trim();
    let skip = stderr.chars().count().saturating_sub(500);
    Err(stderr.chars().skip(skip).collect())
}

fn parse_config(json: &[u8], dir: &Path) -> Result<Config, String> {
    let mut config: Value = serde_json::from_slice(json).map_err(|e| e.to_string())?;
    let dir = dir.canonicalize().map_err(|e| e.to_string())?;
    let was_sent = |path: &str| {
        Path::new(path)
            .canonicalize()
            .is_ok_and(|p| p.starts_with(&dir))
    };

    for kind in ["configs", "secrets"] {
        for (name, entry) in config[kind].as_object().into_iter().flatten() {
            if entry["file"].as_str().is_some_and(|f| !was_sent(f)) {
                return Err(format!(
                    "The file of {} is not in 'files' in undergrid.toml",
                    name
                ));
            }
        }
    }
    for (name, volume) in config["volumes"].as_object().into_iter().flatten() {
        if volume["external"] == true {
            return Err(format!("Volume {} cannot be external", name));
        }
    }

    let mut always_running = Vec::new();
    let services = config["services"]
        .as_object_mut()
        .ok_or("The compose file has no services")?;
    for (name, service) in services {
        if service["image"].as_str().is_none() {
            return Err(format!(
                "Service {} needs an image, nodes do not build them",
                name
            ));
        }
        for mount in service["volumes"].as_array().into_iter().flatten() {
            let source = mount["source"].as_str().unwrap_or_default();
            if mount["type"] == "bind" && !was_sent(source) {
                return Err(format!(
                    "Service {} mounts {}, which is not in 'files' in undergrid.toml. \
                     Use a named volume for data",
                    name,
                    Path::new(source)
                        .strip_prefix(&dir)
                        .unwrap_or(Path::new(source))
                        .display()
                ));
            }
        }
        if service["restart"] == "always" || service["restart"] == "unless-stopped" {
            // Docker must not start apps at boot that moved to another node
            service["restart"] = "on-failure".into();
            always_running.push(name.clone());
        }
    }

    Ok(Config {
        json: serde_json::to_vec(&config).map_err(|e| e.to_string())?,
        always_running,
    })
}

/// Older versions of compose print one list, newer ones an object per line
fn parse_services(json: &[u8]) -> Result<Vec<ServiceReport>, String> {
    let mut services = Vec::new();
    for value in serde_json::Deserializer::from_slice(json).into_iter::<Value>() {
        let value = value.map_err(|e| e.to_string())?;
        let entries = match value {
            Value::Array(entries) => entries,
            entry => vec![entry],
        };
        for entry in entries {
            let text = |key: &str| entry[key].as_str().unwrap_or_default().to_string();
            services.push(ServiceReport {
                name: text("Service"),
                state: text("State"),
                health: text("Health"),
                exit_code: entry["ExitCode"].as_i64().unwrap_or_default() as i32,
                restarts: 0,
            });
        }
    }
    services.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(services)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn check(service: Value) -> Result<Config, String> {
        let config = json!({ "services": { "a": service } });
        parse_config(&serde_json::to_vec(&config).unwrap(), Path::new("/usr"))
    }

    #[test]
    fn only_sent_files_can_be_mounted() {
        let mount = |kind: &str, source: &str| {
            check(json!({"image": "x", "volumes": [{"type": kind, "source": source}]}))
        };
        assert!(mount("bind", "/usr/bin").is_ok());
        assert!(mount("volume", "data").is_ok());
        assert!(mount("bind", "/etc").is_err());
        assert!(mount("bind", "/usr/../etc").is_err());
        let error = mount("bind", "/usr/missing").unwrap_err();
        assert!(error.contains("mounts missing,"), "{}", error);
        assert!(check(json!({"build": "."})).is_err());
    }

    #[test]
    fn docker_does_not_start_apps_at_boot() {
        for (policy, always) in [("always", true), ("unless-stopped", true), ("no", false)] {
            let config = check(json!({"image": "x", "restart": policy})).unwrap();
            assert_eq!(config.always_running.len(), always as usize);
            let json: Value = serde_json::from_slice(&config.json).unwrap();
            let expected = if always { "on-failure" } else { "no" };
            assert_eq!(json["services"]["a"]["restart"], expected);
        }
    }

    #[test]
    fn services_of_old_and_new_compose_versions_are_read() {
        let a = r#"{"Service":"a","State":"running","Health":"healthy","ExitCode":0}"#;
        let b = r#"{"Service":"b","State":"exited","Health":"","ExitCode":3}"#;
        let new = parse_services(format!("{}\n{}\n", b, a).as_bytes()).unwrap();
        let old = parse_services(format!("[{},{}]", b, a).as_bytes()).unwrap();
        assert_eq!(new, old);
        assert_eq!(new[0].name, "a");
        assert_eq!(new[1].exit_code, 3);
        assert!(parse_services(b"").unwrap().is_empty());
    }
}
