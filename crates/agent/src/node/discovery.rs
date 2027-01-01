use std::{sync::Arc, time::Duration};

use mdns_sd::{ServiceDaemon, ServiceEvent, ServiceInfo};
use tokio::sync::RwLock;

use crate::{
    client::{client_pool::ClientPool, register_with_leader},
    node::{state::NodeState, tailscale},
};

const TAILNET_POLL: Duration = Duration::from_secs(10);
const REJOIN_INTERVAL: Duration = Duration::from_secs(10);

/// Register with the node at `addr` and add every peer it knows
async fn join(client_pool: &ClientPool, addr: &str, state: &Arc<RwLock<NodeState>>) -> bool {
    match register_with_leader(client_pool, addr, state).await {
        Ok(resp) => {
            let mut s = state.write().await;
            if !resp.accepted || !s.enter_cluster(&resp.cluster_id) {
                tracing::warn!(
                    addr,
                    "Not joining, both nodes have jobs or apps of different clusters. \
                     See 'Joining two clusters' in the README"
                );
                return false;
            }
            for peer in resp.peers {
                s.raft.add_peer(peer.into());
            }
            tracing::info!(addr, "Joined node");
            true
        }
        Err(e) => {
            tracing::debug!(addr, "No agent reachable: {}", e);
            false
        }
    }
}

/// Join a removed node once it is back. mDNS can take an hour to find it again
pub fn rejoin_removed(state: Arc<RwLock<NodeState>>, client_pool: ClientPool, addr: String) {
    tokio::spawn(async move {
        while !state.read().await.raft.is_peer_by_addr(&addr) {
            tokio::time::sleep(REJOIN_INTERVAL).await;
            join(&client_pool, &addr, &state).await;
        }
    });
}

/// One at a time, so that a new node cannot enter two clusters at once
async fn join_all(client_pool: &ClientPool, addrs: Vec<String>, state: &Arc<RwLock<NodeState>>) {
    for addr in addrs {
        join(client_pool, &addr, state).await;
    }
}

/// Join the known nodes again
pub async fn rejoin(state: &Arc<RwLock<NodeState>>, client_pool: &ClientPool) {
    let addrs = {
        let s = state.read().await;
        let peers = s.raft.peers.iter();
        peers
            .filter(|p| s.can_reach(&p.ip_address))
            .map(raft::Peer::addr)
            .collect()
    };
    join_all(client_pool, addrs, state).await;
}

/// The cluster drops nodes that are offline or asleep for a while
pub fn rejoin_without_leader(state: Arc<RwLock<NodeState>>, client_pool: Arc<ClientPool>) {
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(REJOIN_INTERVAL).await;
            if state.read().await.raft.leader_id.is_none() {
                rejoin(&state, &client_pool).await;
            }
        }
    });
}

/// Join agents on online Tailscale machines using the same port
pub async fn discover_tailnet(state: &Arc<RwLock<NodeState>>, client_pool: &ClientPool) {
    let tailnet = match tailscale::status().await {
        Ok(tailnet) => tailnet,
        Err(e) => {
            tracing::debug!("Skipping Tailscale discovery: {}", e);
            return;
        }
    };

    let new_addrs: Vec<String> = {
        let s = state.read().await;
        tailnet
            .online_peers
            .iter()
            .map(|ip| format!("http://{}:{}", ip, s.port))
            .filter(|addr| !s.raft.is_peer_by_addr(addr))
            .collect()
    };

    join_all(client_pool, new_addrs, state).await;
}

pub fn poll_tailnet(state: Arc<RwLock<NodeState>>, client_pool: Arc<ClientPool>) {
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(TAILNET_POLL).await;
            discover_tailnet(&state, &client_pool).await;
        }
    });
}

pub fn advertise(node_id: &str, hostname: &str, ip: &str, port: u16) -> ServiceDaemon {
    let mdns = ServiceDaemon::new().expect("Failed to create mDNS daemon");

    let service_type = "_undergrid._tcp.local.";

    let mdns_hostname = if hostname.ends_with(".local.") {
        hostname.to_string()
    } else {
        format!("{}.local.", hostname.trim_end_matches('.'))
    };

    let service_info = ServiceInfo::new(service_type, node_id, &mdns_hostname, ip, port, None)
        .expect("Failed to create service info");

    mdns.register(service_info)
        .expect("Failed to register mDNS service");

    mdns
}

pub fn discover_peers(state: Arc<RwLock<NodeState>>, client_pool: Arc<ClientPool>) {
    let mdns = ServiceDaemon::new().expect("Failed to create mDNS browser");
    let service_type = "_undergrid._tcp.local.";
    let receiver = mdns.browse(service_type).expect("Failed to browse mDNS");

    let (tx, mut rx) = tokio::sync::mpsc::channel(32);

    // Blocking thread for mDNS recv
    std::thread::spawn(move || {
        while let Ok(event) = receiver.recv() {
            if tx.blocking_send(event).is_err() {
                break;
            }
        }
    });

    tokio::spawn(async move {
        while let Some(event) = rx.recv().await {
            match event {
                ServiceEvent::ServiceResolved(info) => {
                    let discovered_port = info.get_port();
                    let discovered_host = info.get_hostname().trim_end_matches('.').to_string();

                    let ip = match info.get_addresses().iter().next() {
                        Some(ip) => ip.to_ip_addr(),
                        None => continue,
                    };
                    let addr = format!("http://{}:{}", ip, discovered_port);

                    let dominated = {
                        let s = state.read().await;

                        if !s.can_reach(&ip.to_string()) {
                            continue;
                        }

                        // Skip if self
                        if info.get_fullname().contains(&s.raft.node_id) {
                            continue;
                        }

                        // Skip if already a peer
                        s.raft.is_peer_by_addr(&addr)
                    };

                    if !dominated {
                        tracing::info!(
                            host = %discovered_host,
                            port = discovered_port,
                            "Discovered new Undergrid node via mDNS"
                        );

                        join(&client_pool, &addr, &state).await;
                    }
                }
                ServiceEvent::ServiceRemoved(_, fullname) => {
                    tracing::info!(
                        service = %fullname,
                        "mDNS peer disappeared"
                    );
                }
                _ => {}
            }
        }
    });
}
