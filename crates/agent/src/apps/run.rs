use std::{io::ErrorKind, process::Stdio, time::Duration};

use mesh::undergrid::RunInAppResponse;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    process::Command,
};

use crate::apps::compose::{START_TIMEOUT, TIMEOUT, docker, output};

const MAX_OUTPUT: u64 = 3 * 1024 * 1024;
const MAX_ERRORS: u64 = 64 * 1024;

/// Download an image if it is missing
pub async fn pull_missing(image: &str) -> Result<(), String> {
    let mut inspect = docker();
    inspect.args(["image", "inspect", image]);
    if output(inspect, None, TIMEOUT).await.is_err() {
        let mut pull = docker();
        pull.args(["pull", "--quiet", image]);
        output(pull, None, START_TIMEOUT).await?;
    }
    Ok(())
}

/// Run a command in a new container that only has the volume
pub async fn run_in_volume(
    volume: &str,
    image: &str,
    command: &[String],
    input: &[u8],
) -> Result<RunInAppResponse, String> {
    let name = format!("undergrid-run-{}", uuid::Uuid::new_v4());
    let mut cmd = docker();
    cmd.args(["run", "--rm", "-i", "--init", "--network", "none"])
        .args(["--name", &name, "-w", "/volume", "-v"])
        .arg(format!("{}:/volume", volume))
        .arg(image)
        // The container goes on if the agent stops
        .args(["timeout", "-s", "KILL", &TIMEOUT.as_secs().to_string()])
        .args(command);
    let result = run(cmd, input, TIMEOUT, MAX_OUTPUT).await;
    if result.as_ref().map_or(true, |r| r.truncated) {
        // Goes on without its client
        let mut kill = docker();
        kill.args(["rm", "--force", &name]);
        let _ = output(kill, None, TIMEOUT).await;
    }
    result
}

/// Run a command in a container of the app
pub async fn run_in_service(cmd: Command, input: &[u8]) -> Result<RunInAppResponse, String> {
    run(cmd, input, TIMEOUT, MAX_OUTPUT).await
}

async fn run(
    mut cmd: Command,
    input: &[u8],
    timeout: Duration,
    max_output: u64,
) -> Result<RunInAppResponse, String> {
    let run = async {
        let mut child = cmd
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let mut stdin = child.stdin.take();
        let write = async {
            if let Some(pipe) = &mut stdin {
                // The exit code tells more than a closed pipe
                let _ = pipe.write_all(input).await;
            }
            drop(stdin);
            std::future::pending::<()>().await;
        };
        let (mut stdout, mut stderr) = (Vec::new(), Vec::new());
        let read = async {
            let result = tokio::try_join!(
                read_start(child.stdout.take(), &mut stdout, max_output),
                read_start(child.stderr.take(), &mut stderr, MAX_ERRORS)
            );
            // Docker Compose has a second process, so the other pipe can stay open
            let truncated = match result {
                Err(e) if e.kind() == ErrorKind::FileTooLarge => true,
                result => result.map(|_| false)?,
            };
            if truncated {
                child.start_kill()?;
            }
            Ok::<_, std::io::Error>((truncated, child.wait().await?))
        };
        // A command can end without reading its input
        let (truncated, status) = tokio::select! {
            result = read => result?,
            _ = write => unreachable!(),
        };
        Ok(RunInAppResponse {
            stdout,
            stderr,
            exit_code: status.code().unwrap_or(-1),
            truncated,
        })
    };
    tokio::time::timeout(timeout, run)
        .await
        .map_err(|_| format!("The command took longer than {} seconds", timeout.as_secs()))?
        .map_err(|e: std::io::Error| format!("Could not run docker: {}", e))
}

/// Fails if there is more
async fn read_start(
    pipe: Option<impl AsyncRead + Unpin>,
    data: &mut Vec<u8>,
    limit: u64,
) -> std::io::Result<()> {
    if let Some(pipe) = pipe {
        pipe.take(limit + 1).read_to_end(data).await?;
    }
    if data.len() as u64 > limit {
        data.truncate(limit as usize);
        return Err(ErrorKind::FileTooLarge.into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn sh(script: &str, input: &[u8]) -> Result<RunInAppResponse, String> {
        let mut cmd = Command::new("sh");
        cmd.args(["-c", script]);
        run(cmd, input, Duration::from_secs(2), 1000).await
    }

    #[tokio::test]
    async fn output_and_time_are_limited() {
        let result = sh("cat; echo no >&2; exit 3", b"yes").await.unwrap();
        assert_eq!(result.stdout, b"yes");
        assert_eq!(result.stderr, b"no\n");
        assert_eq!((result.exit_code, result.truncated), (3, false));

        let result = sh("head -c 1000 /dev/zero", b"").await.unwrap();
        assert_eq!((result.stdout.len(), result.truncated), (1000, false));
        let result = sh("yes", b"").await.unwrap();
        assert_eq!((result.stdout.len(), result.truncated), (1000, true));
        let result = sh("yes >&2", b"").await.unwrap();
        assert!(result.truncated);
        let result = sh("sleep 10 & yes", b"").await.unwrap();
        assert!(result.truncated);

        // Input that is never read does not block
        let result = sh("exit 0", &[0; 1_000_000]).await.unwrap();
        assert_eq!(result.exit_code, 0);
        assert!(sh("sleep 10", b"").await.unwrap_err().contains("2 seconds"));
    }
}
