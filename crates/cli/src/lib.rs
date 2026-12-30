//! What the command line tool and the UI have in common
pub mod apps;
pub mod files;
pub mod jobs;
pub mod nodes;

use mesh::{auth::AddToken, undergrid::node_agent_client::NodeAgentClient};
use tonic::{service::interceptor::InterceptedService, transport::Channel};

pub type Client = NodeAgentClient<InterceptedService<Channel, AddToken>>;
pub type Error = Box<dyn std::error::Error + Send + Sync>;

pub fn message(status: tonic::Status) -> Error {
    status.message().into()
}
