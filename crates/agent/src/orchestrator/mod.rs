pub mod orchestrator_error;

use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use mesh::undergrid::{App, AppAction, AssignAppRequest};
use runtime::{
    job::{Job, JobId, JobSpec, JobState},
    task::{ResourceRequirements, TaskId, TaskKind, TaskOutput, TaskSpec, TaskState},
};
use scheduler::{NodeResources, Scheduler};

use crate::{apps::deployment, orchestrator::orchestrator_error::OrchestratorError};

/// Finished jobs to keep in memory
const MAX_FINISHED_JOBS: usize = 100;

/// Time for a dispatched task to show up in heartbeats
const MISSING_TASK_GRACE: Duration = Duration::from_secs(10);

/// Every node keeps all bundles in memory
const MAX_BUNDLE_BYTES: usize = 1024 * 1024;

/// The ID is used in paths and Docker names
pub fn is_valid_app_id(id: &str) -> bool {
    (1..=40).contains(&id.len())
        && !id.starts_with('-')
        && id
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}

pub fn task_key(job_id: &str, task_id: &str) -> String {
    format!("{}/{}", job_id, task_id)
}

/// Try a node again after this time
const FAILED_NODE_MS: u64 = 24 * 60 * 60 * 1000;

pub fn now_ms() -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.unwrap_or_default().as_millis() as u64
}

fn app_spec(app: &App) -> TaskSpec {
    TaskSpec {
        id: app.id.clone(),
        image: String::new(),
        command: vec![],
        env: HashMap::new(),
        resources: ResourceRequirements {
            memory_bytes: app.memory_bytes,
            disk_bytes: app.disk_bytes,
            cpu_cores: app.cpu_cores,
            gpu: app.gpu,
        },
        depends_on: vec![],
        kind: TaskKind::Batch {
            timeout_s: Duration::ZERO,
        },
    }
}

pub struct Orchestrator {
    pub jobs: HashMap<JobId, Job>,
    pub apps: BTreeMap<String, App>,
    /// Oldest first
    finished: VecDeque<JobId>,
    /// Why the ready tasks of a job are not running
    waiting: HashMap<JobId, String>,
    scheduler: Box<dyn Scheduler + Send + Sync>,
}

fn check_app(app: &App) -> Result<(), OrchestratorError> {
    let error = if !is_valid_app_id(&app.id) {
        "The app ID can only have lowercase letters, digits and dashes"
    } else if app.cpu_cores.is_nan() || app.cpu_cores <= 0.0 || app.memory_bytes == 0 {
        "cpu_cores and memory_bytes must be above 0"
    } else if app.auto_recover_minutes.is_some_and(|m| m < 3) {
        "auto_recover_minutes must be at least 3"
    } else if app.bundle.len() > MAX_BUNDLE_BYTES {
        "The files of an app must be smaller than 1 MiB"
    } else {
        return Ok(());
    };
    Err(OrchestratorError::ValidationError(error.to_string()))
}

impl Orchestrator {
    pub fn new<S: Scheduler + Send + Sync + 'static>(scheduler: S) -> Self {
        Self {
            jobs: HashMap::new(),
            apps: BTreeMap::new(),
            finished: VecDeque::new(),
            waiting: HashMap::new(),
            scheduler: Box::new(scheduler),
        }
    }

    pub fn submit_job(&mut self, job_spec: JobSpec) -> Result<(), OrchestratorError> {
        job_spec
            .validate()
            .map_err(|e| OrchestratorError::ValidationError(e.to_string()))?;

        for task in job_spec.tasks.values() {
            let resources = &task.spec.resources;
            let error = if resources.gpu {
                "GPUs are not supported yet"
            } else if resources.cpu_cores.is_nan()
                || resources.cpu_cores <= 0.0
                || resources.memory_bytes == 0
            {
                "cpu_cores and memory_bytes must be above 0"
            } else {
                continue;
            };
            return Err(OrchestratorError::ValidationError(format!(
                "Task {}: {}",
                task.spec.id, error
            )));
        }

        let job_id = job_spec.id.clone();
        if let Some(job) = self.jobs.get(&job_id)
            && matches!(job.state, JobState::Pending | JobState::Running { .. })
        {
            return Err(OrchestratorError::ValidationError(format!(
                "Job {} has not finished yet",
                job_id
            )));
        }

        self.finished.retain(|id| *id != job_id);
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
            self.waiting.remove(job_id);
            return vec![];
        }

        let ready_task_specs: Vec<&TaskSpec> = ready_ids
            .iter()
            .filter_map(|id| job.spec.tasks.get(*id).map(|t| &t.spec))
            .collect();

        let (assignments, errors) = self
            .scheduler
            .schedule(&ready_task_specs, nodes)
            .unwrap_or_default();

        if errors.is_empty() {
            self.waiting.remove(job_id);
        } else {
            let mut reasons: Vec<String> = errors.iter().map(|e| e.to_string()).collect();
            reasons.sort();
            let reason = reasons.join("; ");
            // Runs every tick, only log changes
            if self.waiting.get(job_id) != Some(&reason) {
                tracing::warn!(job_id, "Tasks are waiting: {}", reason);
                self.waiting.insert(job_id.to_string(), reason);
            }
        }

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
                let error = format!(
                    "exit code {}: {}",
                    output.exit_code,
                    String::from_utf8_lossy(&output.stderr).trim()
                );
                TaskState::Failed {
                    // All jobs must fit in one message
                    error: error.chars().take(500).collect(),
                    duration,
                }
            }
        }

        Ok(())
    }

    /// Update an app unless another version was deployed meanwhile
    pub fn replace_app(&mut self, app: App, replaces: &str) -> Result<(), OrchestratorError> {
        if self.apps.get(&app.id).map(deployment).as_deref() != Some(replaces) {
            return Err(OrchestratorError::ValidationError(
                "The app was changed meanwhile, load it again".to_string(),
            ));
        }
        self.deploy_app(app)
    }

    /// Add an app, or update it on the node it already runs on
    pub fn deploy_app(&mut self, app: App) -> Result<(), OrchestratorError> {
        check_app(&app)?;
        let (node_id, created_ms, restore, empty) = match self.apps.get(&app.id) {
            Some(old) => (old.node_id.clone(), old.created_ms, old.restore, old.empty),
            None => (String::new(), now_ms(), None, app.empty),
        };
        self.apps.insert(
            app.id.clone(),
            App {
                node_id,
                created_ms,
                restore,
                empty,
                running: true,
                ..app
            },
        );
        Ok(())
    }

    pub fn change_app(&mut self, id: &str, action: AppAction) -> Result<(), OrchestratorError> {
        let Some(app) = self.apps.get_mut(id) else {
            return Err(OrchestratorError::ValidationError(format!(
                "Unknown app {}",
                id
            )));
        };
        match action {
            AppAction::Start => app.running = true,
            AppAction::Stop => app.running = false,
            AppAction::Remove => {
                self.apps.remove(id);
            }
        }
        Ok(())
    }

    /// Give an app to the node that received its data
    pub fn assign_app(&mut self, req: &AssignAppRequest) -> Result<(), OrchestratorError> {
        let app = self.apps.get_mut(&req.app_id).filter(|app| {
            app.created_ms == req.created_ms
                && (app.node_id == req.to_node_id
                    || app.node_id == req.from_node_id && deployment(app) == req.deployment)
        });
        let Some(app) = app else {
            return Err(OrchestratorError::ValidationError(
                "The app changed during the move".to_string(),
            ));
        };
        app.failed_nodes.remove(&req.to_node_id);
        app.needs_move &= app.node_id == req.to_node_id;
        app.node_id = req.to_node_id.clone();
        app.restore = req.restore;
        app.empty = false;
        Ok(())
    }

    /// Give an app to a node that brings back its data from a copy.
    /// `old_node` is the node it is lost on, and earlier `choices` are preferred
    pub fn bring_back(
        &mut self,
        mut app: App,
        old_node: Option<String>,
        choices: [&[NodeResources]; 2],
    ) -> Result<(), OrchestratorError> {
        check_app(&app)?;
        let current = self.apps.get(&app.id).map(|a| a.node_id.clone());
        if current != old_node {
            return Err(OrchestratorError::ValidationError(
                "The app changed meanwhile, try again".to_string(),
            ));
        }
        let find = |nodes: &[NodeResources]| {
            let (assignments, _) = self.scheduler.schedule(&[&app_spec(&app)], nodes).ok()?;
            assignments.into_iter().next().map(|a| a.node_id)
        };
        app.node_id = choices.into_iter().find_map(find).ok_or_else(|| {
            OrchestratorError::ValidationError(
                "No online node has enough free CPU, memory, disk or a GPU".to_string(),
            )
        })?;
        app.needs_move = false;
        self.apps.insert(app.id.clone(), app);
        Ok(())
    }

    pub fn mark_failed(&mut self, app_id: &str, node_id: &str) {
        if let Some(app) = self.apps.get_mut(app_id) {
            app.failed_nodes.insert(node_id.to_string(), now_ms());
        }
    }

    /// Give new apps a node. They stay there, since their data is there
    pub fn place_apps(&mut self, nodes: &[NodeResources]) -> bool {
        let specs: Vec<TaskSpec> = self
            .apps
            .values()
            .filter(|app| app.node_id.is_empty())
            .map(app_spec)
            .collect();
        if specs.is_empty() {
            return false;
        }

        let (assignments, _) = self
            .scheduler
            .schedule(&specs.iter().collect::<Vec<_>>(), nodes)
            .unwrap_or_default();
        for assignment in &assignments {
            if let Some(app) = self.apps.get_mut(&assignment.task_id) {
                tracing::info!(app = %app.id, node = %assignment.node_id, "App placed");
                app.node_id = assignment.node_id.clone();
            }
        }
        !assignments.is_empty()
    }

    /// Another node for an app that cannot stay on its current one
    pub fn find_other_node(&self, app: &App, nodes: &[NodeResources]) -> Option<String> {
        let failed_lately = |id: &str| {
            let at = app.failed_nodes.get(id);
            at.is_some_and(|at| now_ms().saturating_sub(*at) < FAILED_NODE_MS)
        };
        let nodes: Vec<NodeResources> = nodes
            .iter()
            .filter(|n| n.node_id != app.node_id && !failed_lately(&n.node_id))
            .cloned()
            .collect();
        let (assignments, _) = self.scheduler.schedule(&[&app_spec(app)], &nodes).ok()?;
        assignments.into_iter().next().map(|a| a.node_id)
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

    pub fn is_running_on(&self, job_id: &str, task_id: &str, node: &str) -> bool {
        let task = (self.jobs.get(job_id)).and_then(|job| job.spec.tasks.get(task_id));
        task.is_some_and(
            |t| matches!(&t.state, TaskState::Running { node_id, .. } if node_id == node),
        )
    }

    /// Replace jobs and apps with the leader's copy
    pub fn restore(&mut self, jobs: Vec<Job>, apps: Vec<App>) {
        self.apps = apps.into_iter().map(|a| (a.id.clone(), a)).collect();
        self.finished = jobs
            .iter()
            .filter(|j| {
                matches!(
                    j.state,
                    JobState::Completed { .. } | JobState::Failed { .. }
                )
            })
            .map(|j| j.spec.id.clone())
            .collect();
        self.waiting.clear();
        self.jobs = jobs.into_iter().map(|j| (j.spec.id.clone(), j)).collect();
    }

    /// CPU, memory and disk used by running tasks per node
    /// shortcut: running services are not counted, fix when the CLI can submit them
    /// `without` is an app that does not count
    pub fn reserved_resources(&self, without: Option<&str>) -> HashMap<&str, (f64, u64, u64)> {
        let mut reserved: HashMap<&str, (f64, u64, u64)> = HashMap::new();
        for task in self.jobs.values().flat_map(|j| j.spec.tasks.values()) {
            if let TaskState::Running { node_id, .. } = &task.state {
                let node = reserved.entry(node_id).or_default();
                node.0 += task.spec.resources.cpu_cores;
                node.1 = node.1.saturating_add(task.spec.resources.memory_bytes);
                node.2 = node.2.saturating_add(task.spec.resources.disk_bytes);
            }
        }
        // Stopped apps can start at any time
        let apps = self.apps.values();
        for app in apps.filter(|a| Some(a.id.as_str()) != without) {
            let node = reserved.entry(&app.node_id).or_default();
            node.0 += app.cpu_cores;
            node.1 = node.1.saturating_add(app.memory_bytes);
            node.2 = node.2.saturating_add(app.disk_bytes);
        }
        reserved
    }

    /// Requeue tasks that the node no longer knows, e.g. after a restart
    pub fn requeue_missing_tasks(&mut self, node: &str, known: &[String]) -> bool {
        let known: HashSet<&str> = known.iter().map(String::as_str).collect();
        let mut changed = false;
        for (job_id, job) in &mut self.jobs {
            for (task_id, task) in &mut job.spec.tasks {
                if let TaskState::Running {
                    node_id,
                    started_at,
                } = &task.state
                    && node_id == node
                    && started_at.elapsed() > MISSING_TASK_GRACE
                    && !known.contains(task_key(job_id, task_id).as_str())
                {
                    tracing::warn!(%job_id, %task_id, node, "Node does not know this task, requeueing");
                    task.state = TaskState::Pending;
                    changed = true;
                }
            }
        }
        changed
    }

    /// Requeue tasks of nodes that left. A task may run more than once
    pub fn requeue_lost_tasks(&mut self, is_alive: impl Fn(&str) -> bool) -> bool {
        let mut changed = false;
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
                changed = true;
            }
        }
        changed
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
                TaskState::Failed { error, .. } => Some(format!("{}: {}", id, error)),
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

        self.waiting.remove(job_id);
        self.finished.push_back(job_id.clone());
        if self.finished.len() > MAX_FINISHED_JOBS
            && let Some(oldest) = self.finished.pop_front()
        {
            self.jobs.remove(&oldest);
        }

        true
    }

    pub fn get_waiting_reason(&self, job_id: &str) -> Option<&String> {
        self.waiting.get(job_id)
    }

    pub fn get_job_status(&self, job_id: &str) -> Option<JobState> {
        self.jobs.get(job_id).map(|job| job.state.clone())
    }
}
