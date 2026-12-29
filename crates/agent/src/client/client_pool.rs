use mesh::undergrid::node_agent_client::NodeAgentClient;
use tokio::sync::RwLock;
use tonic::transport::{Channel, Endpoint};

use std::{collections::HashMap, sync::Arc, time::Duration};

use crate::client::client_error::ClientError;

#[derive(Clone)]
pub struct ClientPool {
    cache: Arc<RwLock<HashMap<String, NodeAgentClient<Channel>>>>,
}

impl Default for ClientPool {
    fn default() -> Self {
        Self::new()
    }
}

impl ClientPool {
    pub fn new() -> Self {
        Self {
            cache: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub async fn get(&self, addr: &str) -> Result<NodeAgentClient<Channel>, ClientError> {
        {
            let cache = self.cache.read().await;
            if let Some(client) = cache.get(addr) {
                return Ok(client.clone()); // tonic clients are cheap to clone
            }
        }

        // Lazy so that raft timeouts do not cancel the connection
        let channel = Endpoint::from_shared(addr.to_string())
            .map_err(|e| ClientError::ConnectionError(e.to_string()))?
            .connect_timeout(Duration::from_secs(1))
            .timeout(Duration::from_secs(10))
            .connect_lazy();
        let client = NodeAgentClient::new(channel);

        let mut cache = self.cache.write().await;
        cache.insert(addr.to_string(), client.clone());

        Ok(client)
    }
}
