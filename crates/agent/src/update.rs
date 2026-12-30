use std::{
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};

use tokio::{fs, process::Command};

use crate::client::{client_pool::ClientPool, ping};

pub const VERSION: &str = match option_env!("UNDERGRID_VERSION") {
    Some(version) => version,
    None => "dev",
};
const RELEASES: &str = "https://github.com/Rosnaky/undergrid/releases";
const COMMITS: &str = "https://api.github.com/repos/Rosnaky/undergrid/commits";
/// Length of the commit in the name of a release
const COMMIT_LEN: usize = 12;
const TRIAL: Duration = Duration::from_secs(20);

/// Folder with the versions, set by bootloader.sh
pub fn bin_dir() -> Option<PathBuf> {
    std::env::var_os("UNDERGRID_BIN").map(PathBuf::from)
}

pub fn releases() -> String {
    std::env::var("UNDERGRID_RELEASES").unwrap_or_else(|_| RELEASES.to_string())
}

/// Folder of the release of a commit, or of the latest one
async fn release_path(commit: Option<&str>) -> Result<String, String> {
    let Some(commit) = commit else {
        return Ok("latest/download".to_string());
    };
    if !(7..=40).contains(&commit.len()) || !commit.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err("a commit has 7 to 40 characters, 0-9 and a-f".to_string());
    }
    let mut commit = commit.to_lowercase();
    if commit.len() < COMMIT_LEN {
        let mut curl = Command::new("curl");
        curl.args(["-fsSL", "--max-time", "20"])
            .args(["-H", "Accept: application/vnd.github.sha"])
            .arg(format!("{}/{}", COMMITS, commit));
        commit = run(&mut curl)
            .await
            .map_err(|e| format!("commit {} not found, {}", commit, e))?;
    }
    let commit = commit.get(..COMMIT_LEN).ok_or("GitHub sent no commit")?;
    Ok(format!("download/build-{}", commit))
}

/// Download the version of a commit, or the latest one. Returns None if it is already running
pub async fn download(
    bin: &Path,
    releases: &str,
    commit: Option<&str>,
) -> Result<Option<String>, String> {
    if bin.join("trial").exists() {
        // Another one would replace the last version that is known to work
        return Err("it is still testing the last update".to_string());
    }
    let release = release_path(commit).await?;
    let dir = bin.join("download");
    let _ = fs::remove_dir_all(&dir).await;
    fs::create_dir_all(&dir).await.map_err(|e| e.to_string())?;

    let archive = dir.join("undergrid.tar.gz");
    let arch = std::env::consts::ARCH;
    let url = format!("{}/{}/undergrid-{}.tar.gz", releases, release, arch);
    let mut curl = Command::new("curl");
    curl.args([
        "-fsSL",
        "--connect-timeout",
        "10",
        "--max-time",
        "600",
        "-o",
    ]);
    run(curl.arg(&archive).arg(&url)).await.map_err(|e| {
        let Some(commit) = commit else {
            return e;
        };
        format!(
            "no release of commit {}, only merges to main have one: {}",
            commit, e
        )
    })?;
    run(Command::new("tar")
        .arg("-xzf")
        .arg(&archive)
        .arg("-C")
        .arg(&dir))
    .await?;
    fs::remove_file(&archive).await.map_err(|e| e.to_string())?;

    // Also shows that both run on this machine
    let version = version_of(&dir.join("agent")).await?;
    if version_of(&dir.join("cli")).await? != version {
        return Err("The release has an agent and a CLI of different versions".to_string());
    }
    if version == VERSION {
        let _ = fs::remove_dir_all(&dir).await;
        return Ok(None);
    }
    Ok(Some(version))
}

/// Let the bootloader use the downloaded version at the next start
pub async fn install(bin: &Path) -> Result<(), String> {
    let next = bin.join("next");
    let _ = fs::remove_dir_all(&next).await;
    fs::rename(bin.join("download"), next)
        .await
        .map_err(|e| e.to_string())
}

/// Keep a new version if it still answers after a while, otherwise the bootloader goes back
pub async fn finish_trial(bin: &Path, pool: &ClientPool, addr: &str) {
    let trial = bin.join("trial");
    if !trial.exists() {
        return;
    }
    tokio::time::sleep(TRIAL).await;
    if let Err(e) = ping(pool, addr).await {
        tracing::error!("The new version does not answer: {}", e);
        std::process::exit(1);
    }
    match fs::remove_file(&trial).await {
        Ok(()) => tracing::info!(version = VERSION, "Update finished"),
        Err(e) => tracing::error!("Failed to finish the update: {}", e),
    }
}

async fn version_of(binary: &Path) -> Result<String, String> {
    let output = run(Command::new(binary).arg("--version")).await?;
    // "agent <version>"
    output
        .split_whitespace()
        .nth(1)
        .map(String::from)
        .ok_or_else(|| format!("{} has no version", binary.display()))
}

async fn run(command: &mut Command) -> Result<String, String> {
    let name = command.as_std().get_program().to_string_lossy().to_string();
    let output = command
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .output()
        .await
        .map_err(|e| format!("Could not run {}: {}", name, e))?;
    if !output.status.success() {
        let error = String::from_utf8_lossy(&output.stderr);
        return Err(format!("{} failed: {}", name, error.trim()));
    }
    Ok(String::from_utf8_lossy(&output.stdout).to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, os::unix::fs::PermissionsExt, process::Command};

    fn script(path: &Path, text: &str) {
        fs::write(path, format!("#!/bin/sh\n{}\n", text)).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
    }

    fn release(dir: &Path, agent: &str, cli: &str) -> String {
        let releases = format!("file://{}", dir.display());
        let dir = &dir.join("latest/download");
        fs::create_dir_all(dir).unwrap();
        script(&dir.join("agent"), agent);
        script(&dir.join("cli"), cli);
        let archive = format!("undergrid-{}.tar.gz", std::env::consts::ARCH);
        let status = Command::new("tar")
            .args(["-czf", &archive, "agent", "cli"])
            .current_dir(dir)
            .status();
        assert!(status.unwrap().success());
        releases
    }

    #[tokio::test]
    async fn only_working_new_versions_are_installed() {
        let root = std::env::temp_dir().join(format!("undergrid-{}", uuid::Uuid::new_v4()));
        let bin = root.join("bin");
        let (new, same) = ("echo agent v2", format!("echo agent {}", VERSION));

        let url = release(&root.join("same"), &same, &same);
        assert_eq!(download(&bin, &url, None).await, Ok(None));
        let url = release(&root.join("broken"), "exit 1", new);
        assert!(download(&bin, &url, None).await.is_err());
        let url = release(&root.join("mixed"), new, &same);
        assert!(download(&bin, &url, None).await.is_err());
        assert!(download(&bin, "file:///missing", None).await.is_err());
        assert!(!bin.join("next").exists());

        let url = release(&root.join("new"), new, new);
        assert_eq!(download(&bin, &url, None).await, Ok(Some("v2".to_string())));
        install(&bin).await.unwrap();
        assert!(bin.join("next/agent").exists());

        fs::write(bin.join("trial"), "").unwrap();
        assert!(download(&bin, &url, None).await.is_err());
        fs::remove_file(bin.join("trial")).unwrap();

        let commit = "0123456789abcdef";
        assert!(download(&bin, &url, Some(commit)).await.is_err());
        fs::create_dir_all(root.join("new/download")).unwrap();
        fs::rename(
            root.join("new/latest/download"),
            root.join("new/download/build-0123456789ab"),
        )
        .unwrap();
        let found = download(&bin, &url, Some(commit)).await;
        assert_eq!(found, Ok(Some("v2".to_string())));
        for invalid in ["", "abc", "../../../../other", "main-branch"] {
            assert!(release_path(Some(invalid)).await.is_err());
        }
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn bootloader_goes_back_if_the_new_version_fails() {
        let home = std::env::temp_dir().join(format!("undergrid-{}", uuid::Uuid::new_v4()));
        let bin = home.join(".undergrid/bin");
        let add = |dir: &str, version: &str| {
            fs::create_dir_all(bin.join(dir)).unwrap();
            script(
                &bin.join(dir).join("agent"),
                &format!("echo {} $1", version),
            );
        };
        let start = || {
            let bootloader = concat!(env!("CARGO_MANIFEST_DIR"), "/../../bootloader.sh");
            let output = Command::new(bootloader)
                .arg("x")
                .env("HOME", &home)
                .env("PATH", format!("{}:/usr/bin:/bin", home.display()))
                .output();
            String::from_utf8(output.unwrap().stdout).unwrap()
        };

        add("current", "v1");
        assert_eq!(start(), "v1 x\n");
        add("next", "v2");
        assert_eq!(start(), "v2 x\n");
        // Stopped before the trial was over
        assert_eq!(start(), "v1 x\n");
        assert_eq!(start(), "v1 x\n");

        add("next", "v3");
        assert_eq!(start(), "v3 x\n");
        fs::remove_file(bin.join("trial")).unwrap();
        assert_eq!(start(), "v3 x\n");

        // Power cut in the middle of a switch
        add("next", "v4");
        fs::remove_dir_all(bin.join("previous")).unwrap();
        fs::rename(bin.join("current"), bin.join("previous")).unwrap();
        assert_eq!(start(), "v4 x\n");
        assert_eq!(start(), "v3 x\n");

        // Hangs until the bootloader stops it, which takes a second here
        script(&home.join("sleep"), "exec /bin/sleep 1");
        add("next", "v5");
        let hang = "while :; do /bin/sleep 0.1; done";
        script(&bin.join("next/agent"), hang);
        assert_eq!(start(), "");
        assert_eq!(start(), "v3 x\n");
        fs::remove_dir_all(home).unwrap();
    }
}
