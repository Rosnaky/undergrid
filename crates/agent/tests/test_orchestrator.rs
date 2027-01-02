use std::collections::HashMap;
use std::time::Duration;

use agent::orchestrator::Orchestrator;
use runtime::job::{JobSpec, JobState};
use runtime::task::*;
use scheduler::NodeResources;
use scheduler::drf::DrfScheduler;

fn make_task(id: &str, deps: Vec<&str>) -> (TaskId, Task) {
    make_task_with_resources(id, deps, 1.0, 512, 1000)
}

fn make_task_with_resources(
    id: &str,
    deps: Vec<&str>,
    cpu: f64,
    mem: u64,
    disk: u64,
) -> (TaskId, Task) {
    (
        id.to_string(),
        Task::new(TaskSpec {
            id: id.to_string(),
            image: "alpine:latest".to_string(),
            command: vec!["echo".to_string(), "hello".to_string()],
            env: HashMap::new(),
            resources: ResourceRequirements {
                cpu_cores: cpu,
                memory_bytes: mem,
                disk_bytes: disk,
                gpu: false,
            },
            depends_on: deps.into_iter().map(String::from).collect(),
            kind: TaskKind::Batch {
                timeout_s: Duration::from_secs(60),
            },
        }),
    )
}

fn make_job_spec(id: &str, tasks: Vec<(TaskId, Task)>) -> JobSpec {
    JobSpec {
        id: id.to_string(),
        tasks: tasks.into_iter().collect(),
    }
}

fn make_nodes(count: usize) -> Vec<NodeResources> {
    (0..count)
        .map(|i| NodeResources {
            node_id: format!("node-{}", i),
            available_cpu: 4.0,
            available_memory_bytes: 4096,
            available_disk_bytes: 100000,
            available_gpu: 0,
        })
        .collect()
}

fn make_output(exit_code: i32) -> TaskOutput {
    TaskOutput {
        stdout: vec![],
        stderr: vec![],
        exit_code,
    }
}

// ═══════════════════════════════════════════════════════════
// SUBMIT JOB
// ═══════════════════════════════════════════════════════════

#[test]
fn submit_valid_job() {
    let mut orch = Orchestrator::new(DrfScheduler);
    let spec = make_job_spec(
        "job-1",
        vec![make_task("a", vec![]), make_task("b", vec!["a"])],
    );

    assert!(orch.submit_job(spec).is_ok());
    assert!(orch.jobs.contains_key("job-1"));
    assert!(matches!(orch.jobs["job-1"].state, JobState::Pending));
}

#[test]
fn submit_job_with_cycle_fails() {
    let mut orch = Orchestrator::new(DrfScheduler);
    let spec = make_job_spec(
        "job-1",
        vec![make_task("a", vec!["b"]), make_task("b", vec!["a"])],
    );

    assert!(orch.submit_job(spec).is_err());
    assert!(!orch.jobs.contains_key("job-1"));
}

#[test]
fn submit_job_with_missing_dep_fails() {
    let mut orch = Orchestrator::new(DrfScheduler);
    let spec = make_job_spec("job-1", vec![make_task("a", vec!["nonexistent"])]);

    assert!(orch.submit_job(spec).is_err());
}

#[test]
fn submit_duplicate_job_id_rejected_until_finished() {
    let mut orch = Orchestrator::new(DrfScheduler);
    let submit = |orch: &mut Orchestrator| {
        orch.submit_job(make_job_spec("job-1", vec![make_task("a", vec![])]))
    };

    submit(&mut orch).unwrap();
    assert!(submit(&mut orch).is_err(), "pending");
    orch.schedule_ready_tasks("job-1", &make_nodes(1));
    assert!(submit(&mut orch).is_err(), "running");

    orch.handle_task_result(&"job-1".to_string(), &"a".to_string(), true, make_output(0))
        .unwrap();
    assert!(orch.complete_job(&"job-1".to_string()));
    assert!(submit(&mut orch).is_ok(), "finished");
}

// ═══════════════════════════════════════════════════════════
// GET READY TASKS
// ═══════════════════════════════════════════════════════════

#[test]
fn ready_tasks_returns_roots() {
    let mut orch = Orchestrator::new(DrfScheduler);
    orch.submit_job(make_job_spec(
        "job-1",
        vec![make_task("a", vec![]), make_task("b", vec!["a"])],
    ))
    .unwrap();

    let ready = orch.jobs["job-1"].get_ready_tasks();
    assert_eq!(ready.len(), 1);
    assert_eq!(ready[0], "a");
}

#[test]
fn ready_tasks_all_independent() {
    let mut orch = Orchestrator::new(DrfScheduler);
    orch.submit_job(make_job_spec(
        "job-1",
        vec![
            make_task("a", vec![]),
            make_task("b", vec![]),
            make_task("c", vec![]),
        ],
    ))
    .unwrap();

    let ready = orch.jobs["job-1"].get_ready_tasks();
    assert_eq!(ready.len(), 3);
}

// ═══════════════════════════════════════════════════════════
// SCHEDULE READY TASKS
// ═══════════════════════════════════════════════════════════

#[test]
fn schedule_assigns_root_tasks() {
    let mut orch = Orchestrator::new(DrfScheduler);
    orch.submit_job(make_job_spec(
        "job-1",
        vec![make_task("a", vec![]), make_task("b", vec!["a"])],
    ))
    .unwrap();

    let nodes = make_nodes(2);
    let dispatches = orch.schedule_ready_tasks("job-1", &nodes);

    assert_eq!(dispatches.len(), 1);
    assert_eq!(dispatches[0].0.id, "a");

    // Task a should now be Running
    let job = &orch.jobs["job-1"];
    assert!(matches!(
        job.spec.tasks["a"].state,
        TaskState::Running { .. }
    ));

    // Job should transition to Running
    assert!(matches!(job.state, JobState::Running { .. }));
}

#[test]
fn schedule_does_not_dispatch_blocked_tasks() {
    let mut orch = Orchestrator::new(DrfScheduler);
    orch.submit_job(make_job_spec(
        "job-1",
        vec![make_task("a", vec![]), make_task("b", vec!["a"])],
    ))
    .unwrap();

    let nodes = make_nodes(2);
    let dispatches = orch.schedule_ready_tasks("job-1", &nodes);

    // Only a should be dispatched, b is blocked
    assert_eq!(dispatches.len(), 1);
    assert_eq!(dispatches[0].0.id, "a");
    assert!(matches!(
        orch.jobs["job-1"].spec.tasks["b"].state,
        TaskState::Pending
    ));
}

#[test]
fn schedule_parallel_independent_tasks() {
    let mut orch = Orchestrator::new(DrfScheduler);
    orch.submit_job(make_job_spec(
        "job-1",
        vec![
            make_task("a", vec![]),
            make_task("b", vec![]),
            make_task("c", vec!["a", "b"]),
        ],
    ))
    .unwrap();

    let nodes = make_nodes(2);
    let dispatches = orch.schedule_ready_tasks("job-1", &nodes);

    assert_eq!(dispatches.len(), 2);
    let ids: Vec<&str> = dispatches.iter().map(|(s, _)| s.id.as_str()).collect();
    assert!(ids.contains(&"a"));
    assert!(ids.contains(&"b"));
}

#[test]
fn schedule_no_nodes_returns_empty() {
    let mut orch = Orchestrator::new(DrfScheduler);
    orch.submit_job(make_job_spec("job-1", vec![make_task("a", vec![])]))
        .unwrap();

    let dispatches = orch.schedule_ready_tasks("job-1", &[]);
    assert!(dispatches.is_empty());
}

#[test]
fn schedule_already_running_not_rescheduled() {
    let mut orch = Orchestrator::new(DrfScheduler);
    orch.submit_job(make_job_spec("job-1", vec![make_task("a", vec![])]))
        .unwrap();

    let nodes = make_nodes(1);

    // First schedule
    let dispatches1 = orch.schedule_ready_tasks("job-1", &nodes);
    assert_eq!(dispatches1.len(), 1);

    // Second schedule — a is Running, nothing new to dispatch
    let dispatches2 = orch.schedule_ready_tasks("job-1", &nodes);
    assert!(dispatches2.is_empty());
}

// ═══════════════════════════════════════════════════════════
// HANDLE TASK RESULT
// ═══════════════════════════════════════════════════════════

#[test]
fn handle_task_result_success() {
    let mut orch = Orchestrator::new(DrfScheduler);
    orch.submit_job(make_job_spec("job-1", vec![make_task("a", vec![])]))
        .unwrap();

    // Schedule first to set Running
    let nodes = make_nodes(1);
    orch.schedule_ready_tasks("job-1", &nodes);

    let result =
        orch.handle_task_result(&"job-1".to_string(), &"a".to_string(), true, make_output(0));

    assert!(result.is_ok());
    assert!(matches!(
        orch.jobs["job-1"].spec.tasks["a"].state,
        TaskState::Completed { .. }
    ));
}

#[test]
fn handle_task_result_failure() {
    let mut orch = Orchestrator::new(DrfScheduler);
    orch.submit_job(make_job_spec("job-1", vec![make_task("a", vec![])]))
        .unwrap();

    let nodes = make_nodes(1);
    orch.schedule_ready_tasks("job-1", &nodes);

    let result = orch.handle_task_result(
        &"job-1".to_string(),
        &"a".to_string(),
        false,
        TaskOutput {
            stderr: vec![b'x'; 1_000_000],
            ..make_output(1)
        },
    );

    assert!(result.is_ok());
    let TaskState::Failed { error, .. } = &orch.jobs["job-1"].spec.tasks["a"].state else {
        panic!("The task did not fail");
    };
    assert!(error.starts_with("exit code 1: xxx"));
    assert_eq!(error.len(), 500);
}

#[test]
fn handle_task_result_unknown_job() {
    let mut orch = Orchestrator::new(DrfScheduler);
    let result = orch.handle_task_result(
        &"nonexistent".to_string(),
        &"a".to_string(),
        true,
        make_output(0),
    );
    assert!(result.is_err());
}

// ═══════════════════════════════════════════════════════════
// COMPLETE JOB
// ═══════════════════════════════════════════════════════════

#[test]
fn complete_job_all_tasks_succeeded() {
    let mut orch = Orchestrator::new(DrfScheduler);
    orch.submit_job(make_job_spec(
        "job-1",
        vec![make_task("a", vec![]), make_task("b", vec![])],
    ))
    .unwrap();

    let nodes = make_nodes(2);
    orch.schedule_ready_tasks("job-1", &nodes);

    orch.handle_task_result(&"job-1".to_string(), &"a".to_string(), true, make_output(0))
        .unwrap();
    orch.handle_task_result(&"job-1".to_string(), &"b".to_string(), true, make_output(0))
        .unwrap();

    assert!(orch.complete_job(&"job-1".to_string()));
    assert!(matches!(
        orch.jobs["job-1"].state,
        JobState::Completed { .. }
    ));
}

#[test]
fn complete_job_with_failed_task() {
    let mut orch = Orchestrator::new(DrfScheduler);
    orch.submit_job(make_job_spec(
        "job-1",
        vec![make_task("a", vec![]), make_task("b", vec![])],
    ))
    .unwrap();

    let nodes = make_nodes(2);
    orch.schedule_ready_tasks("job-1", &nodes);

    orch.handle_task_result(&"job-1".to_string(), &"a".to_string(), true, make_output(0))
        .unwrap();
    orch.handle_task_result(
        &"job-1".to_string(),
        &"b".to_string(),
        false,
        make_output(1),
    )
    .unwrap();

    assert!(orch.complete_job(&"job-1".to_string()));
    assert!(matches!(orch.jobs["job-1"].state, JobState::Failed { .. }));
}

#[test]
fn complete_job_not_all_done_returns_false() {
    let mut orch = Orchestrator::new(DrfScheduler);
    orch.submit_job(make_job_spec(
        "job-1",
        vec![make_task("a", vec![]), make_task("b", vec!["a"])],
    ))
    .unwrap();

    let nodes = make_nodes(1);
    orch.schedule_ready_tasks("job-1", &nodes);
    orch.handle_task_result(&"job-1".to_string(), &"a".to_string(), true, make_output(0))
        .unwrap();

    // b is still Pending, job not complete
    assert!(!orch.complete_job(&"job-1".to_string()));
}

// ═══════════════════════════════════════════════════════════
// FULL DAG FLOW
// ═══════════════════════════════════════════════════════════

#[test]
fn full_linear_dag_flow() {
    // A → B → C
    let mut orch = Orchestrator::new(DrfScheduler);
    orch.submit_job(make_job_spec(
        "job-1",
        vec![
            make_task("a", vec![]),
            make_task("b", vec!["a"]),
            make_task("c", vec!["b"]),
        ],
    ))
    .unwrap();

    let nodes = make_nodes(2);

    // Wave 1: only A is ready
    let d1 = orch.schedule_ready_tasks("job-1", &nodes);
    assert_eq!(d1.len(), 1);
    assert_eq!(d1[0].0.id, "a");

    // Complete A → B becomes ready
    orch.handle_task_result(&"job-1".to_string(), &"a".to_string(), true, make_output(0))
        .unwrap();

    let d2 = orch.schedule_ready_tasks("job-1", &nodes);
    assert_eq!(d2.len(), 1);
    assert_eq!(d2[0].0.id, "b");

    // Complete B → C becomes ready
    orch.handle_task_result(&"job-1".to_string(), &"b".to_string(), true, make_output(0))
        .unwrap();

    let d3 = orch.schedule_ready_tasks("job-1", &nodes);
    assert_eq!(d3.len(), 1);
    assert_eq!(d3[0].0.id, "c");

    // Complete C → job done
    orch.handle_task_result(&"job-1".to_string(), &"c".to_string(), true, make_output(0))
        .unwrap();
    assert!(orch.complete_job(&"job-1".to_string()));
    assert!(matches!(
        orch.jobs["job-1"].state,
        JobState::Completed { .. }
    ));
}

#[test]
fn full_diamond_dag_flow() {
    //     A
    //    / \
    //   B   C
    //    \ /
    //     D
    let mut orch = Orchestrator::new(DrfScheduler);
    orch.submit_job(make_job_spec(
        "job-1",
        vec![
            make_task("a", vec![]),
            make_task("b", vec!["a"]),
            make_task("c", vec!["a"]),
            make_task("d", vec!["b", "c"]),
        ],
    ))
    .unwrap();

    let nodes = make_nodes(3);

    // Wave 1: A
    let d1 = orch.schedule_ready_tasks("job-1", &nodes);
    assert_eq!(d1.len(), 1);
    assert_eq!(d1[0].0.id, "a");

    orch.handle_task_result(&"job-1".to_string(), &"a".to_string(), true, make_output(0))
        .unwrap();

    // Wave 2: B and C in parallel
    let d2 = orch.schedule_ready_tasks("job-1", &nodes);
    assert_eq!(d2.len(), 2);
    let ids: Vec<&str> = d2.iter().map(|(s, _)| s.id.as_str()).collect();
    assert!(ids.contains(&"b"));
    assert!(ids.contains(&"c"));

    // Complete B only — D still blocked
    orch.handle_task_result(&"job-1".to_string(), &"b".to_string(), true, make_output(0))
        .unwrap();
    let d3 = orch.schedule_ready_tasks("job-1", &nodes);
    assert!(d3.is_empty(), "D should still be blocked waiting on C");

    // Complete C → D ready
    orch.handle_task_result(&"job-1".to_string(), &"c".to_string(), true, make_output(0))
        .unwrap();
    let d4 = orch.schedule_ready_tasks("job-1", &nodes);
    assert_eq!(d4.len(), 1);
    assert_eq!(d4[0].0.id, "d");

    orch.handle_task_result(&"job-1".to_string(), &"d".to_string(), true, make_output(0))
        .unwrap();
    assert!(orch.complete_job(&"job-1".to_string()));
}

#[test]
fn dag_stops_on_failed_task() {
    // A → B → C, if B fails, C never runs
    let mut orch = Orchestrator::new(DrfScheduler);
    orch.submit_job(make_job_spec(
        "job-1",
        vec![
            make_task("a", vec![]),
            make_task("b", vec!["a"]),
            make_task("c", vec!["b"]),
        ],
    ))
    .unwrap();

    let nodes = make_nodes(1);

    orch.schedule_ready_tasks("job-1", &nodes);
    orch.handle_task_result(&"job-1".to_string(), &"a".to_string(), true, make_output(0))
        .unwrap();

    orch.schedule_ready_tasks("job-1", &nodes);
    orch.handle_task_result(
        &"job-1".to_string(),
        &"b".to_string(),
        false,
        make_output(1),
    )
    .unwrap();

    // C should never become ready — its dep B failed, not completed
    let d = orch.schedule_ready_tasks("job-1", &nodes);
    assert!(d.is_empty());

    // C is still Pending but can never run, so the job is over
    assert!(orch.complete_job(&"job-1".to_string()));
    assert!(matches!(orch.jobs["job-1"].state, JobState::Failed { .. }));
}

#[test]
fn multiple_jobs_independent() {
    let mut orch = Orchestrator::new(DrfScheduler);
    orch.submit_job(make_job_spec("job-1", vec![make_task("a", vec![])]))
        .unwrap();
    orch.submit_job(make_job_spec("job-2", vec![make_task("x", vec![])]))
        .unwrap();

    let nodes = make_nodes(2);

    let d1 = orch.schedule_ready_tasks("job-1", &nodes);
    let d2 = orch.schedule_ready_tasks("job-2", &nodes);

    assert_eq!(d1.len(), 1);
    assert_eq!(d2.len(), 1);
    assert_eq!(d1[0].0.id, "a");
    assert_eq!(d2[0].0.id, "x");
}

#[test]
fn job_fails_when_rest_is_blocked_by_failed_task() {
    let mut orch = Orchestrator::new(DrfScheduler);
    let job = "job-1".to_string();
    orch.submit_job(make_job_spec(
        "job-1",
        vec![make_task("a", vec![]), make_task("b", vec!["a"])],
    ))
    .unwrap();
    orch.schedule_ready_tasks("job-1", &make_nodes(1));
    orch.handle_task_result(&job, &"a".to_string(), false, make_output(1))
        .unwrap();

    assert!(orch.complete_job(&job));
    match orch.get_job_status("job-1") {
        Some(JobState::Failed { error, .. }) => assert!(error.contains("a: exit code 1")),
        _ => panic!("job should be failed"),
    }
}

#[test]
fn lost_tasks_run_again_and_first_result_counts() {
    let mut orch = Orchestrator::new(DrfScheduler);
    let (job, task) = ("job-1".to_string(), "a".to_string());
    orch.submit_job(make_job_spec("job-1", vec![make_task("a", vec![])]))
        .unwrap();
    orch.schedule_ready_tasks("job-1", &make_nodes(1));

    orch.requeue_lost_tasks(|id| id == "node-0");
    assert!(matches!(
        orch.jobs["job-1"].spec.tasks["a"].state,
        TaskState::Running { .. }
    ));

    orch.requeue_lost_tasks(|_| false);
    assert_eq!(orch.schedule_ready_tasks("job-1", &make_nodes(1)).len(), 1);

    orch.handle_task_result(&job, &task, true, make_output(0))
        .unwrap();
    orch.handle_task_result(&job, &task, false, make_output(1))
        .unwrap();
    assert!(matches!(
        orch.jobs["job-1"].spec.tasks["a"].state,
        TaskState::Completed { .. }
    ));
}

#[test]
fn task_unknown_to_its_node_runs_again_after_a_grace_period() {
    let mut orch = Orchestrator::new(DrfScheduler);
    orch.submit_job(make_job_spec("job-1", vec![make_task("a", vec![])]))
        .unwrap();
    orch.schedule_ready_tasks("job-1", &make_nodes(1));
    assert!(!orch.requeue_missing_tasks("node-0", &[]), "just started");

    let long_ago = std::time::Instant::now() - Duration::from_secs(60);
    if let Some(job) = orch.jobs.get_mut("job-1") {
        job.spec.tasks.get_mut("a").unwrap().state = TaskState::Running {
            node_id: "node-0".to_string(),
            started_at: long_ago,
        };
    }
    assert!(!orch.requeue_missing_tasks("node-0", &["job-1/a".to_string()]));
    assert!(!orch.requeue_missing_tasks("node-1", &[]), "other node");
    assert!(orch.requeue_missing_tasks("node-0", &[]));
}

#[test]
fn old_finished_jobs_are_forgotten() {
    let mut orch = Orchestrator::new(DrfScheduler);
    for i in 0..101 {
        let id = format!("job-{i}");
        orch.submit_job(make_job_spec(&id, vec![make_task("a", vec![])]))
            .unwrap();
        orch.schedule_ready_tasks(&id, &make_nodes(1));
        orch.handle_task_result(&id, &"a".to_string(), true, make_output(0))
            .unwrap();
        assert!(orch.complete_job(&id));
    }
    assert_eq!(orch.jobs.len(), 100);
    assert!(!orch.jobs.contains_key("job-0"));
}

#[test]
fn submit_job_with_impossible_resources_fails() {
    let mut orch = Orchestrator::new(DrfScheduler);
    for (cpu, mem) in [(0.0, 512), (-1.0, 512), (f64::NAN, 512), (1.0, 0)] {
        let task = make_task_with_resources("a", vec![], cpu, mem, 0);
        assert!(orch.submit_job(make_job_spec("job-1", vec![task])).is_err());
    }

    let (id, mut task) = make_task("a", vec![]);
    task.spec.resources.gpu = true;
    assert!(
        orch.submit_job(make_job_spec("job-1", vec![(id, task)]))
            .is_err()
    );
}

#[test]
fn waiting_reason_is_kept_until_the_task_fits() {
    let mut orch = Orchestrator::new(DrfScheduler);
    let big = make_task_with_resources("big", vec![], 3.0, 512, 0);
    orch.submit_job(make_job_spec("job-1", vec![big])).unwrap();

    let mut nodes = make_nodes(1);
    nodes[0].available_cpu = 2.0;
    orch.schedule_ready_tasks("job-1", &nodes);
    assert!(orch.get_waiting_reason("job-1").unwrap().contains("big"));

    assert_eq!(orch.schedule_ready_tasks("job-1", &make_nodes(1)).len(), 1);
    assert!(orch.get_waiting_reason("job-1").is_none());
}

fn app(id: &str, gpu: bool) -> mesh::undergrid::App {
    mesh::undergrid::App {
        id: id.to_string(),
        cpu_cores: 1.0,
        memory_bytes: 1000,
        disk_bytes: 1000,
        gpu,
        bundle: vec![1],
        ..Default::default()
    }
}

fn app_node(id: &str, gpu: u32) -> NodeResources {
    NodeResources {
        node_id: id.to_string(),
        available_cpu: 4.0,
        available_memory_bytes: 10_000,
        available_disk_bytes: 10_000,
        available_gpu: gpu,
    }
}

#[test]
fn apps_stay_on_their_node() {
    let mut o = Orchestrator::new(DrfScheduler);
    o.deploy_app(app("web", false)).unwrap();
    assert!(o.place_apps(&[app_node("A", 0)]));
    assert_eq!(o.reserved_resources(None)["A"], (1.0, 1000, 1000));

    // The data is still on A
    o.requeue_lost_tasks(|_| false);
    assert!(!o.place_apps(&[app_node("B", 0)]));
    o.change_app("web", mesh::undergrid::AppAction::Stop)
        .unwrap();
    let mut update = app("web", false);
    update.bundle = vec![2];
    o.deploy_app(update).unwrap();
    let web = &o.apps["web"];
    assert_eq!((web.node_id.as_str(), web.running), ("A", true));
    assert_eq!(web.bundle, vec![2]);

    o.change_app("web", mesh::undergrid::AppAction::Remove)
        .unwrap();
    assert!(o.apps.is_empty());
    assert!(
        o.change_app("web", mesh::undergrid::AppAction::Start)
            .is_err()
    );
}

#[test]
fn gpu_apps_wait_for_a_node_with_a_gpu() {
    let mut o = Orchestrator::new(DrfScheduler);
    o.deploy_app(app("cubert", true)).unwrap();
    assert!(!o.place_apps(&[app_node("A", 0)]));
    assert!(o.place_apps(&[app_node("A", 0), app_node("B", 1)]));
    assert_eq!(o.apps["cubert"].node_id, "B");
}

#[test]
fn invalid_apps_are_rejected() {
    let mut o = Orchestrator::new(DrfScheduler);
    for id in ["", "../etc", "Web", "-a", "a b"] {
        assert!(o.deploy_app(app(id, false)).is_err(), "{}", id);
    }
    let mut large = app("web", false);
    large.bundle = vec![0; 2 * 1024 * 1024];
    assert!(o.deploy_app(large).is_err());
    let mut no_cpu = app("web", false);
    no_cpu.cpu_cores = 0.0;
    assert!(o.deploy_app(no_cpu).is_err());
}

#[test]
fn app_is_only_assigned_if_it_did_not_change_during_the_move() {
    let mut o = Orchestrator::new(DrfScheduler);
    o.deploy_app(app("a", false)).unwrap();
    assert!(o.place_apps(&[app_node("A", 0)]));
    let request = mesh::undergrid::AssignAppRequest {
        app_id: "a".to_string(),
        from_node_id: "A".to_string(),
        to_node_id: "B".to_string(),
        created_ms: o.apps["a"].created_ms,
        deployment: agent::apps::deployment(&o.apps["a"]),
        restore: None,
    };

    let update = mesh::undergrid::App {
        bundle: vec![2],
        ..app("a", false)
    };
    o.deploy_app(update).unwrap();
    assert!(o.assign_app(&request).is_err());
    assert_eq!(o.apps["a"].node_id, "A");

    o.deploy_app(app("a", false)).unwrap();
    // The answer can get lost, so the node may ask twice
    assert!(o.assign_app(&request).is_ok());
    assert!(o.assign_app(&request).is_ok());
    assert_eq!(o.apps["a"].node_id, "B");

    let older = mesh::undergrid::AssignAppRequest {
        created_ms: 1,
        ..request
    };
    assert!(o.assign_app(&older).is_err());
}

#[test]
fn failing_app_does_not_return_to_a_node_it_failed_on() {
    let mut o = Orchestrator::new(DrfScheduler);
    o.deploy_app(app("a", false)).unwrap();
    assert!(o.place_apps(&[app_node("A", 0)]));
    let nodes = [app_node("A", 0), app_node("B", 0)];
    assert_eq!(o.find_other_node(&o.apps["a"], &nodes[..1]), None);
    let found = o.find_other_node(&o.apps["a"], &nodes);
    assert_eq!(found, Some("B".to_string()));

    let request = mesh::undergrid::AssignAppRequest {
        app_id: "a".to_string(),
        from_node_id: "A".to_string(),
        to_node_id: "B".to_string(),
        created_ms: o.apps["a"].created_ms,
        deployment: agent::apps::deployment(&o.apps["a"]),
        restore: None,
    };
    // A move that is taken back is still needed
    o.apps.get_mut("a").unwrap().needs_move = true;
    let back = mesh::undergrid::AssignAppRequest {
        from_node_id: "B".to_string(),
        to_node_id: "A".to_string(),
        ..request.clone()
    };
    o.assign_app(&back).unwrap();
    assert!(o.apps["a"].needs_move);
    o.assign_app(&request).unwrap();
    assert!(!o.apps["a"].needs_move);
    o.mark_failed("a", "A");
    assert_eq!(o.find_other_node(&o.apps["a"], &nodes), None);

    // It can try again the next day, or once it was updated
    let mut later = o.apps["a"].clone();
    *later.failed_nodes.get_mut("A").unwrap() -= 25 * 60 * 60 * 1000;
    assert_eq!(o.find_other_node(&later, &nodes), found.map(|_| "A".into()));
    o.deploy_app(app("a", false)).unwrap();
    assert!(o.apps["a"].failed_nodes.is_empty());
}
