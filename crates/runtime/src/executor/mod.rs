pub mod executor_error;

use std::{
    process::Stdio,
    time::{SystemTime, UNIX_EPOCH},
};

use tokio::process::Command;

use crate::{
    executor::executor_error::ExecutorError,
    task::{Protocol, RestartPolicy, TaskKind, TaskOutput, TaskSpec},
};

/// stdout and stderr must fit in one gRPC message (4 MiB)
const MAX_OUTPUT_BYTES: usize = 1024 * 1024;

/// Keep the end of the output
fn tail(mut output: Vec<u8>) -> Vec<u8> {
    output.drain(..output.len().saturating_sub(MAX_OUTPUT_BYTES));
    output
}

pub struct Executor;

impl Default for Executor {
    fn default() -> Self {
        Self::new()
    }
}

impl Executor {
    pub fn new() -> Self {
        Self
    }

    pub async fn execute(&self, spec: &TaskSpec) -> Result<TaskOutput, ExecutorError> {
        self.pull_image(&spec.image).await?;

        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_micros();

        let container_name = format!("undergrid-{}-{}", spec.id, timestamp);
        let mut cmd = Command::new("docker");
        cmd.arg("run")
            .arg("--cpus")
            .arg(spec.resources.cpu_cores.to_string())
            .arg("--memory")
            .arg(format!("{}b", spec.resources.memory_bytes))
            .arg("--name")
            .arg(&container_name);

        // Mode-specific flags
        match &spec.kind {
            TaskKind::Batch { .. } => {
                cmd.arg("--rm");
            }
            TaskKind::Service {
                restart_policy,
                port,
            } => {
                cmd.arg("-d").arg("--restart").arg(match restart_policy {
                    RestartPolicy::Always => "always".to_string(),
                    // Docker retries forever on 0
                    RestartPolicy::None | RestartPolicy::Retries { max_retries: 0 } => {
                        "no".to_string()
                    }
                    RestartPolicy::Retries { max_retries } => format!("on-failure:{}", max_retries),
                });
                for mapping in port {
                    let protocol = match mapping.protocol {
                        Protocol::UDP => "udp",
                        Protocol::TCP => "tcp",
                    };
                    cmd.arg("-p").arg(format!(
                        "{}:{}/{}",
                        mapping.container_port, mapping.container_port, protocol
                    ));
                }
            }
        }

        for (key, value) in &spec.env {
            cmd.arg("--env");
            cmd.arg(format!("{}={}", key, value));
        }

        // Image and command
        cmd.arg(&spec.image);
        for c in &spec.command {
            cmd.arg(c);
        }

        cmd.stdout(Stdio::piped()).stderr(Stdio::piped());

        match &spec.kind {
            TaskKind::Batch { timeout_s: timeout } => {
                match tokio::time::timeout(*timeout, cmd.output()).await {
                    Ok(result) => {
                        let output =
                            result.map_err(|e| ExecutorError::ExecutionFailed(e.to_string()))?;
                        Ok(TaskOutput {
                            stdout: tail(output.stdout),
                            stderr: tail(output.stderr),
                            exit_code: output.status.code().unwrap_or(-1),
                        })
                    }
                    Err(_) => {
                        let _ = Command::new("docker")
                            .arg("kill")
                            .arg(&container_name)
                            .output()
                            .await;
                        Err(ExecutorError::Timeout)
                    }
                }
            }
            TaskKind::Service { .. } => {
                let output = cmd
                    .output()
                    .await
                    .map_err(|e| ExecutorError::ExecutionFailed(e.to_string()))?;

                if !output.status.success() {
                    return Err(ExecutorError::ExecutionFailed(
                        String::from_utf8_lossy(&output.stderr).to_string(),
                    ));
                }

                Ok(TaskOutput {
                    stdout: container_name.into_bytes(),
                    stderr: vec![],
                    exit_code: 0,
                })
            }
        }
    }

    pub async fn pull_image(&self, image: &str) -> Result<(), ExecutorError> {
        let output = Command::new("docker")
            .arg("pull")
            .arg(image)
            .output()
            .await
            .map_err(|e| ExecutorError::ExecutionFailed(e.to_string()))?;

        if !output.status.success() {
            return Err(ExecutorError::ImagePullFailed(
                String::from_utf8_lossy(&output.stderr).to_string(),
            ));
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tail_keeps_the_end_of_long_output() {
        let mut long = vec![b'x'; MAX_OUTPUT_BYTES];
        long.extend_from_slice(b"end");
        let kept = tail(long);
        assert_eq!(kept.len(), MAX_OUTPUT_BYTES);
        assert!(kept.ends_with(b"end"));
        assert_eq!(tail(b"short".to_vec()), b"short");
    }
}
