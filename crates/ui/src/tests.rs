use std::{sync::Arc, time::Duration};

use agent::{
    client::client_pool::ClientPool,
    node::{runner, state::NodeState},
    orchestrator::Orchestrator,
    server::node_agent::NodeAgentService,
    system::SystemSnapshot,
};
use cli::{Client, apps};
use mesh::{
    auth::Token,
    undergrid::{node_agent_server::NodeAgentServer, run_in_app_request::Place},
};
use scheduler::drf::DrfScheduler;
use tokio::{sync::RwLock, time::sleep};

use crate::{
    net::Target,
    remote::{help, run},
};

const COMPOSE: &str = r#"
services:
  app:
    image: alpine:3
    init: true
    command: [sleep, '1000']
    environment: {PASSWORD: "${PASSWORD}"}
    volumes: ['data:/data']
volumes: {data: {}}
"#;

#[tokio::test(flavor = "multi_thread")]
async fn files_and_settings_of_an_app_can_be_changed() {
    let token = Token::new(&"t".repeat(40)).unwrap();
    let dir = std::env::temp_dir().join(format!("undergrid-ui-remote-{}", std::process::id()));
    std::fs::create_dir_all(dir.join("app")).unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);

    let mut state = NodeState::new(
        "node".to_string(),
        "host".to_string(),
        "127.0.0.1".to_string(),
        port,
        Orchestrator::new(DrfScheduler),
    );
    state.load(&dir).unwrap();
    state.last_snapshot = Some(SystemSnapshot::collect().unwrap());
    let state = Arc::new(RwLock::new(state));
    let pool = ClientPool::new(token.clone());
    let service = NodeAgentService::new(state.clone(), pool.clone());
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(NodeAgentServer::new(service))
            .serve(format!("127.0.0.1:{}", port).parse().unwrap()),
    );
    let (tick_state, tick_pool) = (state.clone(), pool.clone());
    tokio::spawn(async move {
        loop {
            runner::handle_raft_tick(&tick_state, &tick_pool).await;
            runner::handle_orchestrator_tick(&tick_state, &tick_pool).await;
            sleep(Duration::from_millis(50)).await;
        }
    });
    let run_apps = tokio::spawn(agent::apps::run_apps(state.clone(), token.clone()));
    while state.read().await.raft.leader_id.is_none() {
        sleep(Duration::from_millis(50)).await;
    }

    let toml = "[app]\nid = \"test\"\ncpu_cores = 0.1\nmemory_bytes = 1000\ndisk_bytes = 1000\n";
    std::fs::write(dir.join("app/undergrid.toml"), toml).unwrap();
    std::fs::write(dir.join("app/docker-compose.yml"), COMPOSE).unwrap();
    std::fs::write(dir.join("app/.env"), "# secret\nPASSWORD=one\n").unwrap();
    let target = Target {
        address: format!("http://127.0.0.1:{}", port),
        token: token.clone(),
    };
    let mut client = target.connect().await.unwrap();
    let app = apps::load(&dir.join("app"), &token).unwrap();
    let known = apps::get_apps(&mut client).await.unwrap();
    apps::deploy(&mut client, &known, app, None).await.unwrap();

    let result = tokio::spawn(check(client, token)).await;

    run_apps.abort();
    let project = format!("undergrid-{}-test", port);
    let lock = state.write().await.app_lock("test");
    let _lock = lock.lock_owned().await;
    let _ = std::process::Command::new("docker")
        .args(["compose", "-p", &project, "down", "-v", "-t", "1"])
        .output();
    std::fs::remove_dir_all(dir).unwrap();
    result.unwrap();
}

async fn check(mut client: Client, token: Token) {
    let shell = async |client: &mut Client, script: &str| {
        let place = Place::Service("app".to_string());
        run(client, "test", place, script, &[], vec![]).await
    };
    let mut result = shell(&mut client, "echo $PASSWORD").await;
    for _ in 0..60 {
        if result.as_ref().is_ok_and(|r| r.exit_code == 0) {
            break;
        }
        sleep(Duration::from_millis(500)).await;
        result = shell(&mut client, "echo $PASSWORD").await;
    }
    assert_eq!(result.unwrap().stdout, b"one\n");

    // Files keep their owner and permissions
    let script = "mkdir /data/a; printf old > /data/a/file; chown 70:80 /data/a/file; \
                  chmod 640 /data/a/file; ln -s /etc /data/a/link; ln -s loop /data/a/loop";
    let result = shell(&mut client, script).await.unwrap();
    assert_eq!(result.exit_code, 0);
    let mut file = async |args: &[&str], input: &[u8]| {
        let result = help(&mut client, "test", "data", args, input.to_vec()).await;
        result.map_err(|e| e.to_string())
    };
    let listed = file(&["list_files", "a"], b"").await.unwrap();
    assert_eq!(listed, b"file/3/file\0dir/0/link\0other/0/loop\0");
    file(&["write_file", "a/file", "3"], b"oldnew")
        .await
        .unwrap();
    let error = file(&["write_file", "a/file", "3"], b"oldxxx").await;
    assert!(error.unwrap_err().contains("changed meanwhile"));
    assert_eq!(file(&["read_file", "a/file"], b"").await.unwrap(), b"new");
    for path in ["a/link", "../etc/passwd"] {
        let error = file(&["read_file", path], b"").await.unwrap_err();
        assert!(error.contains("out of the volume"));
    }
    let result = shell(
        &mut client,
        "stat -c '%u %g %a' /data/a/file; ls -A /data/a",
    )
    .await
    .unwrap();
    assert_eq!(result.stdout, b"70 80 640\nfile\nlink\nloop\n");

    // Settings
    let (mut files, deployment) = apps::get_files(&mut client, &token, "test").await.unwrap();
    let env = files.iter_mut().find(|f| f.path == ".env").unwrap();
    assert_eq!(env.data, b"# secret\nPASSWORD=one\n");
    env.data = b"# secret\nPASSWORD=two\n".to_vec();
    let old = files.clone();
    let def = files.iter_mut().find(|f| f.path == "undergrid.toml");
    def.unwrap()
        .data
        .extend(b"auto_recover_minutes = 10 # comment\n");
    let replace = async |client: &mut Client, deployment: &str| {
        let deployment = deployment.to_string();
        apps::replace_files(client, &token, "test", &old, &files, deployment).await
    };
    replace(&mut client, &deployment).await.unwrap();
    let (new, _) = apps::get_files(&mut client, &token, "test").await.unwrap();
    assert!(new.iter().any(|f| f.data.ends_with(b"PASSWORD=two\n")));
    assert!(new.iter().any(|f| f.data.ends_with(b"10 # comment\n")));
    let known = apps::get_apps(&mut client).await.unwrap();
    let app = known.apps[0].app.as_ref().unwrap();
    assert_eq!(app.auto_recover_minutes, Some(10));
    let error = replace(&mut client, &deployment).await.unwrap_err();
    assert!(error.to_string().contains("changed meanwhile"), "{}", error);
}
