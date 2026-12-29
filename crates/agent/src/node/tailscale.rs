use std::{net::Ipv4Addr, process::Stdio};

use serde::Deserialize;
use tokio::process::Command;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Machine {
    #[serde(rename = "TailscaleIPs", default)]
    ips: Option<Vec<std::net::IpAddr>>,
    #[serde(default)]
    online: bool,
}

impl Machine {
    fn ipv4(&self) -> Option<Ipv4Addr> {
        self.ips.iter().flatten().find_map(|ip| match ip {
            std::net::IpAddr::V4(ip) => Some(*ip),
            std::net::IpAddr::V6(_) => None,
        })
    }
}

#[derive(Debug, Deserialize)]
struct Status {
    #[serde(rename = "Self")]
    this: Machine,
    #[serde(rename = "Peer", default)]
    peers: Option<std::collections::HashMap<String, Machine>>,
}

#[derive(Debug, PartialEq)]
pub struct Tailnet {
    pub own_ip: Ipv4Addr,
    pub online_peers: Vec<Ipv4Addr>,
}

fn parse_status(json: &[u8]) -> Result<Tailnet, String> {
    let status: Status = serde_json::from_slice(json).map_err(|e| e.to_string())?;
    Ok(Tailnet {
        own_ip: status
            .this
            .ipv4()
            .ok_or("this machine has no Tailscale IPv4 address")?,
        online_peers: status
            .peers
            .iter()
            .flat_map(|peers| peers.values())
            .filter(|m| m.online)
            .filter_map(Machine::ipv4)
            .collect(),
    })
}

pub async fn status() -> Result<Tailnet, String> {
    let output = Command::new("tailscale")
        .args(["status", "--json"])
        .stdin(Stdio::null())
        .output()
        .await
        .map_err(|e| format!("could not run tailscale: {}", e))?;
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).trim().to_string());
    }
    parse_status(&output.stdout)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_own_address_and_online_peers() {
        let json = br#"{
            "BackendState": "Running",
            "Self": {"TailscaleIPs": ["fd7a:115c:a1e0::1", "100.64.0.1"], "Online": true},
            "Peer": {
                "nodekey:a": {"TailscaleIPs": ["100.64.0.2", "fd7a:115c:a1e0::2"], "Online": true},
                "nodekey:b": {"TailscaleIPs": ["100.64.0.3"], "Online": false},
                "nodekey:c": {"TailscaleIPs": null, "Online": true}
            }
        }"#;
        assert_eq!(
            parse_status(json).unwrap(),
            Tailnet {
                own_ip: Ipv4Addr::new(100, 64, 0, 1),
                online_peers: vec![Ipv4Addr::new(100, 64, 0, 2)],
            }
        );
    }

    #[test]
    fn no_peers_is_fine_but_no_address_is_an_error() {
        let alone = br#"{"Self": {"TailscaleIPs": ["100.64.0.1"]}, "Peer": null}"#;
        assert!(parse_status(alone).unwrap().online_peers.is_empty());
        let logged_out = br#"{"Self": {"TailscaleIPs": null}, "Peer": null}"#;
        assert!(parse_status(logged_out).is_err());
    }
}
