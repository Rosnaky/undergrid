use mesh::undergrid::*;
use serde::Deserialize;
use std::collections::HashMap;

use crate::{Client, Error, message};

#[derive(Deserialize)]
pub struct JobFile {
    pub job: JobMeta,
    pub tasks: HashMap<String, TaskDef>,
}

#[derive(Deserialize)]
pub struct JobMeta {
    pub id: String,
}

#[derive(Deserialize)]
pub struct TaskDef {
    pub image: String,
    #[serde(default)]
    pub command: Vec<String>,
    #[serde(default)]
    pub env: HashMap<String, String>,
    pub cpu_cores: f64,
    pub memory_bytes: u64,
    pub disk_bytes: u64,
    #[serde(default)]
    pub gpu: bool,
    #[serde(default)]
    pub depends_on: Vec<String>,
    #[serde(default = "default_timeout")]
    pub timeout_s: u64,
}

fn default_timeout() -> u64 {
    60
}

impl TaskDef {
    pub fn to_proto(&self, id: &str) -> TaskSpec {
        TaskSpec {
            id: id.to_string(),
            image: self.image.clone(),
            command: self.command.clone(),
            env: self.env.clone(),
            cpu_cores: self.cpu_cores,
            memory_bytes: self.memory_bytes,
            disk_bytes: self.disk_bytes,
            gpu: self.gpu,
            depends_on: self.depends_on.clone(),
            kind: Some(task_spec::Kind::Batch(Batch {
                timeout_s: self.timeout_s,
            })),
        }
    }
}

/// Submit a job file
pub async fn submit(client: &mut Client, file: &str) -> Result<String, Error> {
    let contents =
        std::fs::read_to_string(file).map_err(|e| format!("Failed to read '{}': {}", file, e))?;
    let job_file: JobFile =
        toml::from_str(&contents).map_err(|e| format!("Invalid TOML: {}", e))?;
    let tasks = job_file.tasks.iter();
    let request = SubmitJobRequest {
        job_id: job_file.job.id.clone(),
        tasks: tasks.map(|(id, def)| def.to_proto(id)).collect(),
    };
    let response = client.submit_job(request).await.map_err(message)?;
    let response = response.into_inner();
    if !response.accepted {
        return Err(format!("Job rejected: {}", response.error).into());
    }
    Ok(format!("Job '{}' submitted successfully", job_file.job.id))
}
