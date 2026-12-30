use std::time::Instant;

use crate::undergrid::NodeInfo;
use raft::{Peer, Status};

impl From<NodeInfo> for Peer {
    fn from(node: NodeInfo) -> Self {
        Peer {
            node_id: node.node_id,
            hostname: node.hostname,
            ip_address: node.ip_address,
            port: node.port,
            last_seen: Instant::now(),
            status: Status::Operational,
        }
    }
}

impl From<&Peer> for NodeInfo {
    fn from(peer: &Peer) -> Self {
        NodeInfo {
            node_id: peer.node_id.clone(),
            hostname: peer.hostname.clone(),
            ip_address: peer.ip_address.clone(),
            port: peer.port,
            resources: None,
        }
    }
}
