use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use mesh::undergrid::{App, AppendEntriesRequest, MoveAppRequest};
use raft::{RaftMessage, Role};
use runtime::task::TaskSpec;
use tokio::sync::RwLock;
use tonic::{Code, Status};

use crate::{
    apps::deployment,
    client::{
        client_pool::ClientPool, dispatch_task, remove_peer, replicate_jobs, send_append_entries,
        send_vote_request,
    },
    defines::{OFFLINE_TIMEOUT_MS, QUORUM_TIMEOUT_MS},
    node::state::{NodeState, save},
};

/// Wait before asking a node again that could not take an app, since each try can stop it
const REFUSED_MOVE_DELAY: Duration = Duration::from_secs(6 * 60 * 60);

/// Wait before asking a busy or restarting node again. Longer than its check of the apps, which needs the same lock
const BUSY_MOVE_DELAY: Duration = Duration::from_secs(15);

const REPLICATE_RETRY_DELAY: Duration = Duration::from_millis(500);

pub async fn handle_raft_tick(state: &Arc<RwLock<NodeState>>, pool: &ClientPool) {
    let role = {
        let s = state.read().await;
        s.raft.role.clone()
    };

    if matches!(role, Role::Follower) || matches!(role, Role::Candidate) {
        let election_msgs = {
            let mut s = state.write().await;
            // Its growing term would push out the leader
            if s.is_disk_broken() || !s.raft.should_start_election() {
                return;
            }
            tracing::info!(term = s.raft.term, "Starting election");
            s.raft.start_election()
        };
        // Never vote twice in a term, even after a restart
        if let Err(e) = save(state).await {
            tracing::error!("Could not save state, not asking for votes: {}", e);
            return;
        }

        let mut vote_futures = vec![];
        for msg in election_msgs {
            if let RaftMessage::VoteRequest {
                to,
                candidate_id,
                term,
            } = msg
            {
                let pool = pool.clone();
                let (data_version, peer_node_id) = {
                    let s = state.read().await;
                    let id = s
                        .raft
                        .peers
                        .iter()
                        .find(|p| p.addr() == to)
                        .map(|p| p.node_id.clone())
                        .unwrap_or(to.clone());
                    (s.raft.data_version, id)
                };
                vote_futures.push(tokio::spawn(async move {
                    (
                        peer_node_id,
                        send_vote_request(&pool, &to, candidate_id, term, data_version).await,
                    )
                }));
            }
        }

        for handle in vote_futures {
            match handle.await {
                Ok((from, Ok(resp))) => {
                    let mut s = state.write().await;
                    // The next tick sends the heartbeats
                    s.raft.handle_vote_response(from, resp.term, resp.granted);
                }
                Ok((from, Err(e))) => {
                    tracing::warn!(peer = %from, "Vote request failed: {}", e);
                }
                Err(e) => {
                    tracing::warn!("Vote task panicked: {}", e);
                }
            }
        }
    }
    // matches!(role, Role::Follower) || matches!(role, Role::Candidate)
    else if matches!(role, Role::Leader) {
        // Check for offline nodes
        let remove_peer_msgs = {
            let mut s = state.write().await;
            let now = Instant::now();
            // Step down before removing peers
            if s.raft.step_down_without_quorum(now, QUORUM_TIMEOUT_MS) {
                tracing::warn!("Lost contact with the majority, stepping down");
                return;
            }
            if s.is_disk_broken() && s.raft.is_replaceable(now, QUORUM_TIMEOUT_MS) {
                tracing::error!("Could not save state for a while, stepping down");
                s.raft.step_down();
                return;
            }
            s.record_contact();
            s.raft.handle_offline_timeout(now, OFFLINE_TIMEOUT_MS)
        };

        let mut remove_peer_futures = vec![];
        for msg in remove_peer_msgs {
            if let RaftMessage::RemovePeerRequest { to, peer_node_id } = msg {
                let pool = pool.clone();
                remove_peer_futures.push(tokio::spawn(async move {
                    (
                        to.clone(),
                        remove_peer(&pool, &to, peer_node_id.clone()).await,
                    )
                }));
            }
        }

        for handle in remove_peer_futures {
            match handle.await {
                Ok((_, Ok(resp))) => {
                    let mut s = state.write().await;
                    s.raft.handle_remove_peer_response(resp.success);
                }
                Ok((to, Err(e))) => {
                    tracing::warn!(peer = %to, "RemovePeer failed: {}", e);
                }
                Err(e) => {
                    tracing::warn!("RemovePeer task panicked: {}", e);
                }
            }
        }

        // Send heartbeat requests
        let (addrs, request) = {
            let s = state.read().await;
            // A new term may have started since the check
            if !matches!(s.raft.role, Role::Leader) {
                return;
            }
            let addrs: Vec<String> = s.raft.peers.iter().map(|peer| peer.addr()).collect();
            let request = AppendEntriesRequest {
                term: s.raft.term,
                leader_id: s.raft.node_id.clone(),
                data_version: Some(s.raft.data_version.into()),
                members: s.members(),
            };
            (addrs, request)
        };

        let mut heartbeat_futures = vec![];
        for addr in addrs {
            let (pool, request) = (pool.clone(), request.clone());
            heartbeat_futures.push(tokio::spawn(async move {
                let result = send_append_entries(&pool, &addr, request).await;
                (addr, result)
            }));
        }

        for handle in heartbeat_futures {
            match handle.await {
                Ok((_, Ok(resp))) => {
                    let mut s = state.write().await;
                    if let Some(version) = resp.data_version {
                        s.replicated.insert(resp.node_id.clone(), version.into());
                    }
                    s.raft
                        .handle_append_entries_response(resp.node_id, resp.term, resp.success);
                }
                Ok((to, Err(e))) => {
                    tracing::warn!(peer = %to, "AppendEntries failed: {}", e);
                }
                Err(e) => {
                    tracing::warn!("AppendEntries task panicked: {}", e);
                }
            }
        }

        send_jobs_to_followers(state, pool).await;
    }
}

/// Send jobs to followers that are behind, without blocking heartbeats
async fn send_jobs_to_followers(state: &Arc<RwLock<NodeState>>, pool: &ClientPool) {
    let mut guard = state.write().await;
    let s = &mut *guard;
    let version = s.raft.data_version;
    if !matches!(s.raft.role, Role::Leader) || version.index == 0 {
        return;
    }

    let behind: Vec<(String, String)> = s
        .raft
        .peers
        .iter()
        .filter(|p| s.replicated.get(&p.node_id).is_none_or(|v| *v < version))
        .filter(|p| !s.replicating.contains(&p.node_id))
        .map(|p| (p.node_id.clone(), p.addr()))
        .collect();
    if behind.is_empty() {
        return;
    }

    let request = s.jobs_request();
    for (node_id, addr) in behind {
        s.replicating.insert(node_id.clone());
        let (state, pool, request) = (state.clone(), pool.clone(), request.clone());
        tokio::spawn(async move {
            let result = replicate_jobs(&pool, &addr, request).await;
            if result.is_err() {
                // Its disk could be full
                tokio::time::sleep(REPLICATE_RETRY_DELAY).await;
            }
            let mut s = state.write().await;
            s.replicating.remove(&node_id);
            match result {
                Ok(resp) => {
                    if let Some(version) = resp.data_version {
                        s.replicated.insert(node_id.clone(), version.into());
                    }
                    s.raft
                        .handle_append_entries_response(node_id, resp.term, true);
                }
                Err(e) => tracing::warn!(peer = %node_id, "Replicating jobs failed: {}", e),
            }
        });
    }
}

/// Move apps that do not recover or have no room to another node, together with their data
fn reschedule_apps(state: &Arc<RwLock<NodeState>>, s: &mut NodeState, pool: &ClientPool) {
    s.refused_moves
        .retain(|_, (at, _)| at.elapsed() < REFUSED_MOVE_DELAY);
    let to_move: Vec<App> = s
        .orchestrator
        .apps
        .values()
        .filter(|app| {
            app.running
                && !s.moving_apps.contains_key(&app.id)
                && s.is_current(&app.node_id)
                && (app.needs_move || s.is_failing(&app.id, &app.node_id))
        })
        .cloned()
        .collect();
    for app in to_move {
        let addr = if app.node_id == s.raft.node_id {
            Some(format!("http://{}:{}", s.bind_address, s.port))
        } else {
            s.raft.get_peer_addr(&app.node_id)
        };
        let (Some(addr), Some(target)) = (addr, s.other_node(&app)) else {
            continue;
        };
        tracing::warn!(app = %app.id, from = %app.node_id, to = %target, "App cannot stay on its node, moving it");
        s.moving_apps.insert(app.id.clone(), target.clone());
        let (state, pool) = (Arc::clone(state), pool.clone());
        tokio::spawn(async move {
            let request = MoveAppRequest {
                app_id: app.id.clone(),
                hostname: target.clone(),
            };
            let result = match pool.open(&addr) {
                Ok(mut node) => node.move_app(request).await,
                Err(e) => Err(Status::unavailable(e.to_string())),
            };
            let is_busy = (result.as_ref())
                .is_err_and(|e| matches!(e.code(), Code::Aborted | Code::Unavailable));
            if is_busy {
                tokio::time::sleep(BUSY_MOVE_DELAY).await;
            }
            let mut s = state.write().await;
            s.moving_apps.remove(&app.id);
            if let Err(e) = result {
                let current = s.orchestrator.apps.get(&app.id).map(deployment);
                // It was busy, restarting or changed, which is no reason to wait for long
                if !is_busy && current == Some(deployment(&app)) {
                    tracing::warn!(app = %app.id, "Could not move app: {}", e);
                    let reason = (Instant::now(), e.message().to_string());
                    s.refused_moves.insert((app.id, target), reason);
                }
            }
        });
    }
}

pub async fn handle_orchestrator_tick(state: &Arc<RwLock<NodeState>>, pool: &ClientPool) {
    // Peers, terms and task results since the last tick
    if let Err(e) = save(state).await {
        tracing::error!("Could not save state: {}", e);
        return;
    }

    let mut to_dispatch: Vec<(String, TaskSpec, String)> = {
        let mut guard = state.write().await;
        let s = &mut *guard;

        if !matches!(s.raft.role, raft::Role::Leader) {
            return;
        }

        // Remove nodes that left
        let raft = &s.raft;
        let is_alive = |id: &str| id == raft.node_id || raft.is_peer_by_node_id(id);
        s.peer_resources.retain(|id, _| is_alive(id));
        let lost = s.orchestrator.requeue_lost_tasks(is_alive);
        // Followers are checked on heartbeat
        let missing = s
            .orchestrator
            .requeue_missing_tasks(&s.raft.node_id, &s.running_tasks);
        if lost || missing {
            s.jobs_changed();
        }

        let job_count = s.orchestrator.jobs.len();
        tracing::debug!(
            "Orchestrator tick: {} jobs, {} peer resources, last_snapshot: {}",
            job_count,
            s.peer_resources.len(),
            s.last_snapshot.is_some()
        );

        let mut all_dispatches = Vec::new();

        let job_ids: Vec<String> = s.orchestrator.jobs.keys().cloned().collect();
        for job_id in &job_ids {
            let nodes = s.free_resources();
            let dispatches = s.orchestrator.schedule_ready_tasks(job_id, &nodes);
            for (spec, node_id) in &dispatches {
                all_dispatches.push((job_id.clone(), spec.clone(), node_id.clone()));
            }
        }
        let nodes = s.free_resources();
        let placed = s.orchestrator.place_apps(&nodes);
        if placed || !all_dispatches.is_empty() {
            s.jobs_changed();
        }

        reschedule_apps(state, s, pool);

        all_dispatches
    };

    if !to_dispatch.is_empty() {
        let saved = save(state).await;
        let mut s = state.write().await;
        // The new leader owns the jobs now
        if !matches!(s.raft.role, Role::Leader) {
            return;
        }
        // A slow disk leaves time to requeue a task
        to_dispatch.retain(|(job_id, spec, node_id)| {
            s.orchestrator.is_running_on(job_id, &spec.id, node_id)
        });
        if let Err(e) = saved {
            tracing::error!("Could not save state, not dispatching: {}", e);
            for (job_id, spec, _) in &to_dispatch {
                s.orchestrator.requeue_task(job_id, &spec.id);
            }
            s.jobs_changed();
            return;
        }
    }

    for (job_id, spec, node_id) in to_dispatch {
        tracing::info!(
            job_id = %job_id,
            task_id = %spec.id,
            target_node = %node_id,
            "Dispatching task"
        );

        let addr = {
            let s = state.read().await;
            if s.raft.node_id == node_id {
                Some(format!("http://{}:{}", s.bind_address, s.port))
            } else {
                s.raft.get_peer_addr(&node_id)
            }
        };
        let task_id = spec.id.clone();
        let error = match addr {
            Some(addr) => match dispatch_task(pool, &addr, job_id.clone(), spec).await {
                Ok(resp) if resp.accepted => None,
                Ok(resp) => Some(resp.error),
                Err(e) => Some(e.to_string()),
            },
            None => Some(format!("No address for node {}", node_id)),
        };

        match error {
            None => tracing::info!("Task dispatched successfully"),
            Some(e) => {
                tracing::error!(task_id = %task_id, "Dispatch failed, requeueing: {}", e);
                let mut s = state.write().await;
                // The new leader owns the jobs now
                if !matches!(s.raft.role, Role::Leader) {
                    return;
                }
                s.orchestrator.requeue_task(&job_id, &task_id);
                s.jobs_changed();
            }
        }
    }
}
