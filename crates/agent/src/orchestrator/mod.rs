pub mod orchestrator_error;

use std::{collections::HashMap, time::Instant};

use runtime::{
    job::{Job, JobId, JobSpec, JobState},
    task::{TaskId, TaskOutput, TaskSpec, TaskState},
};
use scheduler::{NodeResources, Scheduler};

use crate::orchestrator::orchestrator_error::OrchestratorError;

pub struct Orchestrator {
    pub jobs: HashMap<JobId, Job>,
    scheduler: Box<dyn Scheduler + Send + Sync>,
}

impl Orchestrator {
    pub fn new<S: Scheduler + Send + Sync + 'static>(scheduler: S) -> Self {
        Self {
            jobs: HashMap::new(),
            scheduler: Box::new(scheduler),
        }
    }

    pub fn submit_job(&mut self, job_spec: JobSpec) -> Result<(), OrchestratorError> {
        job_spec
            .validate()
            .map_err(|e| OrchestratorError::ValidationError(e.to_string()))?;

        let job_id = job_spec.id.clone();
        if let Some(job) = self.jobs.get(&job_id)
            && matches!(job.state, JobState::Pending | JobState::Running { .. })
        {
            return Err(OrchestratorError::ValidationError(format!(
                "Job {} has not finished yet",
                job_id
            )));
        }

        self.jobs.insert(
            job_id,
            Job {
                spec: job_spec,
                state: JobState::Pending,
            },
        );
        Ok(())
    }

    pub fn schedule_ready_tasks(
        &mut self,
        job_id: &str,
        nodes: &[NodeResources],
    ) -> Vec<(TaskSpec, String)> {
        let job = match self.jobs.get(job_id) {
            Some(j) => j,
            None => return vec![],
        };

        let ready_ids = job.get_ready_tasks();
        if ready_ids.is_empty() {
            return vec![];
        }

        let ready_task_specs: Vec<&TaskSpec> = ready_ids
            .iter()
            .filter_map(|id| job.spec.tasks.get(*id).map(|t| &t.spec))
            .collect();

        let (assignments, _errors) = self
            .scheduler
            .schedule(&ready_task_specs, nodes)
            .unwrap_or_default();

        if assignments.is_empty() {
            return vec![];
        }

        let job = self.jobs.get_mut(job_id).unwrap();
        let mut to_dispatch = Vec::new();

        for assignment in assignments {
            if let Some(task) = job.spec.tasks.get_mut(&assignment.task_id) {
                task.state = TaskState::Running {
                    node_id: assignment.node_id.clone(),
                    started_at: Instant::now(),
                };
                to_dispatch.push((task.spec.clone(), assignment.node_id));
            }
        }

        if matches!(job.state, JobState::Pending) {
            job.state = JobState::Running {
                started_at: Instant::now(),
            };
        }

        to_dispatch
    }

    pub fn handle_task_result(
        &mut self,
        job_id: &JobId,
        task_id: &TaskId,
        success: bool,
        output: TaskOutput,
    ) -> Result<(), OrchestratorError> {
        let job = match self.jobs.get_mut(job_id) {
            Some(j) => j,
            None => {
                return Err(OrchestratorError::ValidationError(format!(
                    "No job exists with job_id: {}",
                    job_id
                )));
            }
        };

        if let Some(task) = job.spec.tasks.get_mut(task_id) {
            // Only the first result counts
            let TaskState::Running { started_at, .. } = &task.state else {
                return Ok(());
            };
            let duration = started_at.elapsed();

            task.state = if success {
                TaskState::Completed { output, duration }
            } else {
                TaskState::Failed {
                    error: format!(
                        "exit code {}: {}",
                        output.exit_code,
                        String::from_utf8_lossy(&output.stderr).trim()
                    ),
                    duration,
                }
            }
        }

        Ok(())
    }

    /// Set a task that failed to dispatch back to pending
    pub fn requeue_task(&mut self, job_id: &str, task_id: &str) {
        if let Some(task) = self
            .jobs
            .get_mut(job_id)
            .and_then(|job| job.spec.tasks.get_mut(task_id))
            && matches!(task.state, TaskState::Running { .. })
        {
            task.state = TaskState::Pending;
        }
    }

    /// Requeue tasks of nodes that left. A task may run more than once
    pub fn requeue_lost_tasks(&mut self, is_alive: impl Fn(&str) -> bool) {
        for task in self
            .jobs
            .values_mut()
            .flat_map(|j| j.spec.tasks.values_mut())
        {
            if let TaskState::Running { node_id, .. } = &task.state
                && !is_alive(node_id)
            {
                tracing::warn!(task_id = %task.spec.id, node = %node_id, "Node lost, requeueing task");
                task.state = TaskState::Pending;
            }
        }
    }

    /*
    @return bool: true if the job is marked as fully completed
    */
    pub fn complete_job(&mut self, job_id: &JobId) -> bool {
        let job = match self.jobs.get_mut(job_id) {
            Some(job) => job,
            None => return false,
        };

        // Tasks blocked by a failed dependency never run
        let running = job
            .spec
            .tasks
            .values()
            .any(|task| matches!(task.state, TaskState::Running { .. }));
        if running || !job.get_ready_tasks().is_empty() {
            return false;
        }

        let started_at = match &job.state {
            JobState::Running { started_at } => *started_at,
            _ => return false,
        };

        let failures: Vec<String> = job
            .spec
            .tasks
            .iter()
            .filter_map(|(id, task)| match &task.state {
                TaskState::Failed { error, .. } => Some(format!(
                    "{}: {}",
                    id,
                    error.chars().take(500).collect::<String>()
                )),
                _ => None,
            })
            .collect();

        let duration = started_at.elapsed();

        job.state = if failures.is_empty() {
            JobState::Completed { duration }
        } else {
            JobState::Failed {
                error: failures.join("; "),
                duration,
            }
        };

        true
    }

    pub fn get_job_status(&self, job_id: &str) -> Option<JobState> {
        self.jobs.get(job_id).map(|job| job.state.clone())
    }
}
