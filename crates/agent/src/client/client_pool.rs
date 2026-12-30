use mesh::{
    auth::{AddToken, Token},
    undergrid::node_agent_client::NodeAgentClient,
};
use tokio::sync::RwLock;
use tonic::{
    service::interceptor::InterceptedService,
    transport::{Channel, Endpoint},
};

use std::{collections::HashMap, sync::Arc, time::Duration};

use crate::client::client_error::ClientError;

pub type Client = NodeAgentClient<InterceptedService<Channel, AddToken>>;

#[derive(Clone)]
pub struct ClientPool {
    token: Token,
    cache: Arc<RwLock<HashMap<String, Client>>>,
}

impl ClientPool {
    pub fn new(token: Token) -> Self {
        Self {
            token,
            cache: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub fn token(&self) -> &Token {
        &self.token
    }

    pub async fn get(&self, addr: &str) -> Result<Client, ClientError> {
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
        let client = NodeAgentClient::with_interceptor(channel, AddToken(self.token.clone()));

        let mut cache = self.cache.write().await;
        cache.insert(addr.to_string(), client.clone());

        Ok(client)
    }
}
