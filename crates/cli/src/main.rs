mod app;
mod node;

use clap::{Parser, Subcommand};
use cli::{Error, jobs};
use mesh::{
    auth::{AddToken, Token},
    undergrid::{
        GetJobStatusRequest, JobStatus as ProtoJobStatus, node_agent_client::NodeAgentClient,
    },
};
use tonic::transport::Endpoint;

#[derive(Subcommand)]
enum Commands {
    /// Submit job
    Submit {
        /// Path to job TOML file
        file: String,
    },
    // Check status of job
    Status {
        /// Job ID
        job_id: String,
    },
    /// Run docker-compose projects
    #[command(subcommand)]
    App(app::AppCommands),
    /// Manage nodes
    #[command(subcommand)]
    Node(node::NodeCommands),
}

#[derive(Parser)]
#[command(name = "undergrid", version = option_env!("UNDERGRID_VERSION").unwrap_or("dev"), about = "Undergrid CLI")]
struct Cli {
    #[arg(short, long)]
    node: String,

    #[command(subcommand)]
    command: Commands,
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let cli = Cli::parse();
    let secret = Token::load()?;
    let token = AddToken(secret.clone());
    let endpoint = Endpoint::from_shared(cli.node)?;

    match cli.command {
        Commands::Submit { file } => {
            let mut client = NodeAgentClient::with_interceptor(endpoint.connect().await?, token);
            println!("{}", jobs::submit(&mut client, &file).await?);
        }
        Commands::Status { job_id } => {
            let mut client = NodeAgentClient::with_interceptor(endpoint.connect().await?, token);
            let response = client
                .get_job_status(GetJobStatusRequest {
                    job_id: job_id.clone(),
                })
                .await?
                .into_inner();

            let status =
                ProtoJobStatus::try_from(response.status).unwrap_or(ProtoJobStatus::Pending);

            if response.found {
                match status {
                    ProtoJobStatus::Pending => println!("Job '{}': Pending", job_id),
                    ProtoJobStatus::Running => {
                        let secs = response.elapsed_ms / 1000;
                        println!("Job '{}': Running ({secs}s elapsed)", job_id);
                    }
                    ProtoJobStatus::Completed => {
                        let secs = response.elapsed_ms / 1000;
                        println!("Job '{}': Completed in {secs}s", job_id);
                    }
                    ProtoJobStatus::Failed => {
                        let secs = response.elapsed_ms / 1000;
                        println!(
                            "Job '{}': Failed after {secs}s — {}",
                            job_id, response.error
                        );
                    }
                }
                if status != ProtoJobStatus::Failed && !response.error.is_empty() {
                    println!("Waiting: {}", response.error);
                }
            } else {
                println!("Job '{}' not found", job_id);
            }
        }
        Commands::App(command) => {
            let mut client = NodeAgentClient::with_interceptor(endpoint.connect().await?, token);
            app::run(command, &mut client, &secret).await?;
        }
        Commands::Node(command) => {
            let mut client =
                NodeAgentClient::with_interceptor(endpoint.connect().await?, token.clone());
            node::run(command, &mut client, &token).await?;
        }
    }

    Ok(())
}
