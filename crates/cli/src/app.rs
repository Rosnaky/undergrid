use std::{
    io::{IsTerminal, Write},
    path::Path,
};

use clap::Subcommand;
use cli::{
    Client, Error,
    apps::{self, Data},
    message,
};
use mesh::{
    auth::Token,
    undergrid::{AppStatus, CopyInfo, GetAppLogsRequest, GetNodesRequest},
};

#[derive(Subcommand)]
pub enum AppCommands {
    /// Start an app or update it
    Deploy {
        /// Folder with undergrid.toml and docker-compose.yml
        dir: String,
        /// Data for an app that was removed before
        #[arg(long)]
        data: Option<Data>,
    },
    /// Show all apps or one
    Status { app: Option<String> },
    /// Show the last lines of the logs
    Logs {
        app: String,
        /// All services if left out
        service: Option<String>,
    },
    /// Stop an app but keep it in place
    Stop { app: String },
    /// Start a stopped app, or a removed one from its last copy
    Start { app: String },
    /// Make a last copy of an app and remove it with its volumes
    Remove {
        app: String,
        /// Leave the volumes on the node instead of making a last copy
        #[arg(long)]
        keep_volumes: bool,
        /// Do not ask
        #[arg(long)]
        yes: bool,
    },
    /// Start an app whose node is gone from its newest copy
    Recover {
        app: String,
        /// Hostname or ID of the new node, chosen for you if not set
        #[arg(long)]
        to: Option<String>,
        /// Do not ask
        #[arg(long)]
        yes: bool,
    },
    /// Delete all copies of a removed app
    Forget {
        app: String,
        /// Do not ask
        #[arg(long)]
        yes: bool,
    },
    /// Copy local files into a volume, the app stops for a moment
    Push {
        app: String,
        /// Name in docker-compose.yml
        volume: String,
        /// Folder, or a .tar file to keep the owners of the files
        path: String,
        /// Delete the files that are in the volume now
        #[arg(long)]
        replace: bool,
    },
    /// Copy a volume to this machine, the app stops for a moment
    Pull {
        app: String,
        /// Name in docker-compose.yml
        volume: String,
        /// New folder, or a .tar file to keep the owners of the files
        path: String,
    },
    /// Move an app and its volumes to another node
    Move {
        app: String,
        /// Hostname or node ID
        node: String,
    },
}

pub async fn run(command: AppCommands, client: &mut Client, token: &Token) -> Result<(), Error> {
    let done = match command {
        AppCommands::Deploy { dir, data } => {
            let app = apps::load(Path::new(&dir), token)?;
            let known = apps::get_apps(client).await?;
            let is_live = apps::live(&known, &app.id).is_some();
            let data = match apps::removed(&known, &app.id) {
                Some(copy) if !is_live && data.is_none() => Some(ask_for_data(&copy)?),
                _ => data,
            };
            apps::deploy(client, &known, app, data).await?
        }
        AppCommands::Status { app } => return status(client, app).await,
        AppCommands::Logs { app, service } => {
            let request = GetAppLogsRequest {
                app_id: app,
                service: service.unwrap_or_default(),
            };
            let response = client.get_app_logs(request).await.map_err(message)?;
            print!("{}", response.into_inner().logs);
            return Ok(());
        }
        AppCommands::Stop { app } => apps::stop(client, &app).await?,
        AppCommands::Start { app } => apps::start(client, &app).await?,
        AppCommands::Remove {
            app,
            keep_volumes,
            yes,
        } => {
            let known = apps::get_apps(client).await?;
            let status = apps::live(&known, &app).ok_or_else(|| format!("Unknown app {}", app))?;
            println!("{}", apps::describe_removal(status, keep_volumes));
            confirm(&format!("Remove '{}'?", app), yes)?;
            if status.address.is_empty() {
                apps::remove_offline(client, &app).await?
            } else {
                if !keep_volumes {
                    println!("Making a last copy of '{}', this can take a while...", app);
                }
                apps::remove(client, token, &app, keep_volumes).await?
            }
        }
        AppCommands::Recover { app, to, yes } => {
            let known = apps::get_apps(client).await?;
            let copy = apps::recoverable(&known, &app)?;
            let status = apps::live(&known, &app).ok_or_else(|| format!("Unknown app {}", app))?;
            let cluster = client
                .get_nodes(GetNodesRequest {})
                .await
                .map_err(message)?;
            let cluster = cluster.into_inner();
            let members: Vec<_> = cluster.nodes.iter().collect();
            // Checked before the old node is removed
            if let Some(to) = &to
                && !members.iter().any(|n| {
                    let is_old = (status.app.as_ref()).is_some_and(|a| a.node_id == n.node_id);
                    !is_old && (n.hostname == *to || n.node_id == *to)
                })
            {
                return Err(format!("No node {} is online", to).into());
            }
            let blocked_by = apps::blocked_by(&members, cluster.leader_id.as_deref(), status);
            println!(
                "{}",
                apps::describe_recovery(&copy, &status.hostname, blocked_by.is_some())
            );
            confirm("Recover the app?", yes)?;
            apps::recover(client, &app, to, blocked_by).await?
        }
        AppCommands::Forget { app, yes } => {
            let known = apps::get_apps(client).await?;
            let copy =
                apps::removed(&known, &app).ok_or_else(|| format!("No removed app {}", app))?;
            let places = apps::holders(&known, &copy).join(", ");
            println!("{} on {}", apps::describe_copy(&copy), places);
            println!("Machines that are off keep their copy, run this again once they are on.");
            confirm("Delete it for good?", yes)?;
            apps::forget(client, copy).await?
        }
        AppCommands::Push {
            app,
            volume,
            path,
            replace,
        } => {
            let mut node = apps::node_of(client, &app, token).await?;
            apps::push(&mut node, &app, &volume, &path, replace).await?
        }
        AppCommands::Pull { app, volume, path } => {
            let mut node = apps::node_of(client, &app, token).await?;
            apps::pull(&mut node, &app, &volume, &path).await?
        }
        AppCommands::Move { app, node } => {
            println!("Moving '{}' to {}, this can take a while...", app, node);
            apps::move_to(client, token, &app, &node).await?
        }
    };
    println!("{}", done);
    Ok(())
}

async fn status(client: &mut Client, app: Option<String>) -> Result<(), Error> {
    let response = apps::get_apps(client).await?;
    let found: Vec<&AppStatus> = response
        .apps
        .iter()
        .filter(|s| app.is_none() || s.app.as_ref().map(|a| &a.id) == app.as_ref())
        .collect();
    let removed: Vec<_> = (apps::removed_apps(&response).into_iter())
        .filter(|(_, copy)| app.as_ref().is_none_or(|id| *id == copy.app_id))
        .collect();
    if found.is_empty() && removed.is_empty() {
        println!("No apps found");
    }
    for status in found {
        print!(
            "{}{}",
            apps::describe(status),
            apps::describe_copies(status, &response)
        );
    }
    for (name, copy) in removed {
        let places = apps::holders(&response, &copy).join(", ");
        println!(
            "{}: removed, {} on {}",
            name,
            apps::describe_copy(&copy),
            places
        );
    }
    Ok(())
}

/// None if nobody can answer
fn ask(question: &str) -> Option<String> {
    if !std::io::stdin().is_terminal() {
        return None;
    }
    print!("{} ", question);
    let _ = std::io::stdout().flush();
    let mut answer = String::new();
    std::io::stdin().read_line(&mut answer).ok()?;
    Some(answer.trim().to_lowercase())
}

fn confirm(question: &str, yes: bool) -> Result<(), Error> {
    if yes {
        return Ok(());
    }
    match ask(&format!("{} [y/N]", question)).as_deref() {
        Some("y" | "yes") => Ok(()),
        Some(_) => Err("Nothing was changed".into()),
        None => Err("Add --yes to do this without asking".into()),
    }
}

fn ask_for_data(copy: &CopyInfo) -> Result<Data, Error> {
    println!(
        "{} was removed before, there is a {}.",
        copy.app_id,
        apps::describe_copy(copy)
    );
    match ask("Start with this data or empty? [last/fresh]").as_deref() {
        Some("last") => Ok(Data::Last),
        Some("fresh") => Ok(Data::Fresh),
        Some(_) => Err("Nothing was changed".into()),
        None => Err("Add --data last to use it, or --data fresh to start empty".into()),
    }
}
