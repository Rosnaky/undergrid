use clap::Subcommand;
use cli::{Client, Error, nodes};
use mesh::auth::AddToken;

#[derive(Subcommand)]
pub enum NodeCommands {
    /// Show all nodes with their versions and IDs
    List,
    /// Update a node, or all nodes one after another, to the latest release
    Update {
        /// Hostname or node ID
        node: Option<String>,
        /// Use the release of this commit, also to go back to an older version
        #[arg(long)]
        commit: Option<String>,
    },
    /// Remove a node that is gone for good, so that the others can continue
    Remove {
        /// Hostname or node ID
        node: String,
    },
}

pub async fn run(
    command: NodeCommands,
    client: &mut Client,
    token: &AddToken,
) -> Result<(), Error> {
    match command {
        NodeCommands::List => {
            for node in nodes::nodes(client).await? {
                let state = match nodes::ping(&mut nodes::connect(&node, token)?).await {
                    Some(p) if p.version.is_empty() => "version unknown".to_string(),
                    Some(p) => format!("version {}", p.version),
                    None => "offline".to_string(),
                };
                println!(
                    "{} ({}): {}, ID {}",
                    node.hostname, node.ip_address, state, node.node_id
                );
            }
        }
        NodeCommands::Update { node: name, commit } => {
            let mut found = nodes::nodes(client).await?;
            if let Some(name) = name {
                found.retain(|n| n.hostname == name || n.node_id == name);
                match found.len() {
                    1 => {}
                    0 => return Err(format!("Unknown node '{}'", name).into()),
                    _ => return Err("Several nodes have this name, use the node ID".into()),
                }
            }
            for node in found {
                let log = |line| println!("{}", line);
                nodes::update(&node, token, commit.as_deref(), &log).await?;
            }
        }
        NodeCommands::Remove { node } => println!("{}", nodes::remove(client, &node).await?),
    }
    Ok(())
}
