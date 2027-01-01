use std::{
    net::{Ipv4Addr, SocketAddr},
    sync::Arc,
    time::Instant,
};

use agent::{
    apps::{run_apps, stop_cut_off_apps},
    client::{client_pool::ClientPool, send_heartbeat},
    config::NodeConfig,
    defines::MAX_MESSAGE_BYTES,
    node::{
        discovery::{discover_tailnet, poll_tailnet, rejoin, rejoin_without_leader},
        runner::{handle_orchestrator_tick, handle_raft_tick},
        state::NodeState,
        tailscale,
    },
    orchestrator::Orchestrator,
    server::node_agent::NodeAgentService,
    system::SystemSnapshot,
    update,
};
use clap::Parser;
use mesh::{
    auth::{CheckToken, Token},
    undergrid::node_agent_server::NodeAgentServer,
};
use raft::Role;
use scheduler::drf::DrfScheduler;
use tokio::{signal, sync::RwLock};
use tonic::service::interceptor::InterceptedService;

#[derive(Parser)]
#[command(name = "agent", version = update::VERSION)]
#[command(about = "Undergrid Node Agent")]
struct Args {
    #[arg(long, default_value_t = 7070)]
    port: u16,

    /// Address for other nodes to connect to. Defaults to the Tailscale address
    #[arg(long)]
    bind: Option<Ipv4Addr>,

    #[arg(long)]
    join_hostname: Option<String>,

    #[arg(long)]
    join_port: Option<u16>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();

    // Logging
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "agent=info".into()),
        )
        .init();

    let token = match Token::load() {
        Ok(token) => token,
        Err(e) => {
            tracing::error!("{}", e);
            std::process::exit(1);
        }
    };

    // Load or create config
    let mut config: NodeConfig = match NodeConfig::load_or_create(args.port) {
        Ok(config) => config,
        Err(e) => {
            tracing::error!("Failed to load config: {}", e);
            std::process::exit(1);
        }
    };

    // Override port from argument
    config.port = args.port;

    // Use either Tailscale or mDNS so that local test nodes do not join the real cluster
    let (bind_address, on_tailnet) = match args.bind {
        Some(ip) if ip.is_unspecified() => {
            tracing::error!("--bind needs an address other nodes can reach, not {}", ip);
            std::process::exit(1);
        }
        Some(ip) => (ip, false),
        None => match tailscale::status().await {
            Ok(tailnet) => (tailnet.own_ip, true),
            Err(e) => {
                tracing::warn!("No Tailscale address, using this machine only: {}", e);
                (Ipv4Addr::LOCALHOST, false)
            }
        },
    };

    let system_snapshot: SystemSnapshot = match SystemSnapshot::collect() {
        Ok(snapshot) => snapshot,
        Err(e) => {
            tracing::error!("Failed to get system snapshot: {}", e);
            std::process::exit(1);
        }
    };
    SystemSnapshot::display(&system_snapshot);
    let orchestrator = Orchestrator::new(DrfScheduler);

    let state = Arc::new(RwLock::new(NodeState::new(
        config.node_id.clone(),
        system_snapshot.hostname.clone(),
        bind_address.to_string(),
        config.port,
        orchestrator,
    )));
    let heartbeat_state = Arc::clone(&state);

    // Store initial system snapshot in state
    {
        let mut s = state.write().await;
        s.last_snapshot = Some(system_snapshot.clone());
        s.copy_limit = config.backup_space_gb.saturating_mul(1_000_000_000);

        if let Err(e) = s.load(&NodeConfig::dir()?) {
            tracing::error!("Failed to load the saved state: {}", e);
            std::process::exit(1);
        }
    }

    let client_pool = Arc::new(ClientPool::new(token.clone()));

    // Get client if it is not a leader node
    let addr = SocketAddr::from((bind_address, config.port));

    let _mdns = (!on_tailnet).then(|| {
        agent::node::discovery::advertise(
            &config.node_id,
            &system_snapshot.hostname,
            &bind_address.to_string(),
            config.port,
        )
    });

    let service = NodeAgentService::new(state.clone(), client_pool.as_ref().clone());

    tracing::info!(node_id = %config.node_id, %addr, "Undergrid node starting");

    tokio::spawn(service.clone().run_spare_cleanup());
    tokio::spawn(service.clone().run_copies());
    tokio::spawn(service.clone().run_restores());
    tokio::spawn(service.clone().run_recoveries());
    let grpc_handle = tokio::spawn(
        tonic::transport::Server::builder()
            .http2_keepalive_interval(Some(std::time::Duration::from_secs(10)))
            .add_service(InterceptedService::new(
                NodeAgentServer::new(service).max_decoding_message_size(MAX_MESSAGE_BYTES),
                CheckToken(token.clone()),
            ))
            .serve(addr),
    );

    if let Some(bin) = update::bin_dir() {
        let pool = Arc::clone(&client_pool);
        tokio::spawn(async move {
            update::finish_trial(&bin, &pool, &format!("http://{}", addr)).await;
        });
    }

    let disc_state = Arc::clone(&state);
    let disc_pool = Arc::clone(&client_pool);

    // Join existing cluster before starting raft
    rejoin(&state, &client_pool).await;
    if on_tailnet {
        discover_tailnet(&state, &client_pool).await;
        poll_tailnet(Arc::clone(&state), Arc::clone(&client_pool));
    }
    state.write().await.raft.last_heartbeat = Instant::now();
    rejoin_without_leader(Arc::clone(&state), Arc::clone(&client_pool));

    tokio::spawn(run_apps(Arc::clone(&state), token));
    tokio::spawn(stop_cut_off_apps(Arc::clone(&state)));

    // Run raft separately so that dispatches do not block it
    let raft_state = Arc::clone(&state);
    let raft_pool = Arc::clone(&client_pool);
    let mut raft_handle = tokio::spawn(async move {
        let mut raft_interval = tokio::time::interval(std::time::Duration::from_millis(50));
        loop {
            raft_interval.tick().await;
            handle_raft_tick(&raft_state, &raft_pool).await;
        }
    });

    let mut monitor_interval = tokio::time::interval(std::time::Duration::from_secs(5));

    let mut heartbeat_interval = tokio::time::interval(std::time::Duration::from_millis(500));

    let mut orchestrator_interval = tokio::time::interval(std::time::Duration::from_millis(500));

    if !on_tailnet {
        agent::node::discovery::discover_peers(disc_state, disc_pool);
    }

    loop {
        tokio::select! {
            _ = monitor_interval.tick() => {
                match SystemSnapshot::collect() {
                    Ok(snapshot) => {
                        let mut s = heartbeat_state.write().await;
                        s.last_snapshot = Some(snapshot.clone());
                    },
                    Err(e) => {
                        tracing::error!("Failed to get system snapshot: {}", e);
                        break;
                    }
                };
            }
            _ = heartbeat_interval.tick() => {
                let role = {
                    let s = state.read().await;
                    s.raft.role.clone()
                };

                if matches!(role, Role::Follower) {
                    let leader_addr = {
                        let s = state.read().await;
                        s.raft.leader_id.as_ref().and_then(|lid| {
                            s.raft.peers.iter().find(|p| &p.node_id == lid).map(|p| p.addr().clone())
                        })
                    };

                    if let Some(addr) = leader_addr {
                        match send_heartbeat(&client_pool, &addr, &heartbeat_state).await {
                            Ok(_) => tracing::debug!("Heartbeat sent"),
                            Err(e) => tracing::warn!("Heartbeat failed: {}", e),
                        }
                    }
                }
            }
            _ = &mut raft_handle => {
                tracing::error!("Raft loop stopped");
                break;
            }
            _ = signal::ctrl_c() => {
                tracing::info!("Received shutdown signal");
                break;
            }
            _ = orchestrator_interval.tick() => {
                handle_orchestrator_tick(&state, &client_pool).await;
            }
        }
    }

    grpc_handle.abort();
    tracing::info!("Undergrid node shut down");

    Ok(())
}
