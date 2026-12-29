use std::time::{Duration, Instant};

use crate::undergrid::{
    DataVersion, GetJobStatusResponse, JobSnapshot, JobStatus, TaskSnapshot, TaskSpec,
};
use runtime::{
    job::{Job, JobSpec, JobState},
    task::{Task, TaskOutput, TaskState},
};

impl From<raft::DataVersion> for DataVersion {
    fn from(v: raft::DataVersion) -> Self {
        DataVersion {
            term: v.term,
            index: v.index,
        }
    }
}

impl From<DataVersion> for raft::DataVersion {
    fn from(v: DataVersion) -> Self {
        raft::DataVersion {
            term: v.term,
            index: v.index,
        }
    }
}

/// Instants cannot be sent to other machines
fn started(elapsed_ms: u64) -> Instant {
    let now = Instant::now();
    now.checked_sub(Duration::from_millis(elapsed_ms))
        .unwrap_or(now)
}

impl From<&Task> for TaskSnapshot {
    /// Output is left out to keep updates small
    fn from(task: &Task) -> Self {
        let (status, node_id, elapsed, error) = match &task.state {
            TaskState::Pending => (JobStatus::Pending, "", Duration::ZERO, ""),
            TaskState::Running {
                node_id,
                started_at,
            } => (
                JobStatus::Running,
                node_id.as_str(),
                started_at.elapsed(),
                "",
            ),
            TaskState::Completed { duration, .. } => (JobStatus::Completed, "", *duration, ""),
            TaskState::Failed { error, duration } => {
                (JobStatus::Failed, "", *duration, error.as_str())
            }
        };
        TaskSnapshot {
            spec: Some(TaskSpec::from(task.spec.clone())),
            status: status as i32,
            node_id: node_id.to_string(),
            elapsed_ms: elapsed.as_millis() as u64,
            error: error.to_string(),
        }
    }
}

impl TryFrom<TaskSnapshot> for Task {
    type Error = String;

    fn try_from(t: TaskSnapshot) -> Result<Self, Self::Error> {
        let duration = Duration::from_millis(t.elapsed_ms);
        let state = match t.status() {
            JobStatus::Pending => TaskState::Pending,
            JobStatus::Running => TaskState::Running {
                node_id: t.node_id,
                started_at: started(t.elapsed_ms),
            },
            JobStatus::Completed => TaskState::Completed {
                output: TaskOutput::default(),
                duration,
            },
            JobStatus::Failed => TaskState::Failed {
                error: t.error,
                duration,
            },
        };
        Ok(Task {
            spec: t.spec.ok_or("Missing task spec")?.try_into()?,
            state,
        })
    }
}

impl From<&Job> for JobSnapshot {
    fn from(job: &Job) -> Self {
        let status = GetJobStatusResponse::from(Some(job.state.clone()));
        JobSnapshot {
            job_id: job.spec.id.clone(),
            status: status.status,
            elapsed_ms: status.elapsed_ms,
            error: status.error,
            tasks: job.spec.tasks.values().map(TaskSnapshot::from).collect(),
        }
    }
}

impl TryFrom<JobSnapshot> for Job {
    type Error = String;

    fn try_from(j: JobSnapshot) -> Result<Self, Self::Error> {
        let duration = Duration::from_millis(j.elapsed_ms);
        let state = match j.status() {
            JobStatus::Pending => JobState::Pending,
            JobStatus::Running => JobState::Running {
                started_at: started(j.elapsed_ms),
            },
            JobStatus::Completed => JobState::Completed { duration },
            JobStatus::Failed => JobState::Failed {
                error: j.error,
                duration,
            },
        };
        let tasks = j
            .tasks
            .into_iter()
            .map(|t| Task::try_from(t).map(|t| (t.spec.id.clone(), t)))
            .collect::<Result<_, _>>()?;
        Ok(Job {
            spec: JobSpec {
                id: j.job_id,
                tasks,
            },
            state,
        })
    }
}
