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
    undergrid::{RunInAppResponse, node_agent_server::NodeAgentServer, run_in_app_request::Place},
};
use scheduler::drf::DrfScheduler;
use tokio::{sync::RwLock, time::sleep};

use crate::{
    database::{Database, Rows, Table, find, is_cut},
    net::Target,
    remote::{help, output, rows, run},
};

const COMPOSE: &str = r#"
services:
  db:
    image: postgres:16-alpine
    environment: {POSTGRES_USER: me, POSTGRES_PASSWORD: "${PASSWORD}", POSTGRES_DB: shop, POSTGRES_INITDB_ARGS: "--encoding=LATIN1 --locale=C"}
    restart: always
    volumes: ['pg:/var/lib/postgresql/data']
  # Like a client that knows another server
  backup:
    image: postgres:16-alpine
    init: true
    command: [sleep, '1000']
    environment: {PGHOST: db, PGUSER: me}
  app:
    image: python:3-alpine
    init: true
    volumes: ['data:/data']
    command:
      - python3
      - -c
      - |
        import os, sqlite3, time
        os.chown("/data", 1000, 1000)
        os.setgid(1000)
        os.setuid(1000)
        os.umask(0o027)
        db = sqlite3.connect("/data/app's?.db", timeout=5, isolation_level=None)
        db.execute("PRAGMA journal_mode = WAL")
        db.execute("CREATE TABLE IF NOT EXISTS ticks (id INTEGER PRIMARY KEY)")
        while True:
            db.execute("INSERT INTO ticks DEFAULT VALUES")
            time.sleep(0.05)
volumes: {pg: {}, data: {}}
"#;

struct Remote {
    client: Client,
    database: Database,
}

impl Remote {
    async fn sql(&mut self, sql: &str, writable: bool) -> Result<String, String> {
        let result = self
            .database
            .run(&mut self.client, "test", sql.to_string(), writable);
        result.await.map_err(|e| e.to_string())
    }

    async fn load(&mut self, table: &Table) -> Rows {
        let rows = self.database.load(&mut self.client, "test", table, 0);
        rows.await.unwrap()
    }

    async fn save(&mut self, table: &Table, rows: &Rows) -> Result<(), String> {
        let statements = self.database.statements(table, rows);
        let result = self.database.save(&mut self.client, "test", statements);
        result.await.map_err(|e| e.to_string())
    }
}

fn some(text: &str) -> Option<String> {
    Some(text.to_string())
}

/// The same edits have to work in both kinds of databases
async fn check_edits(remote: &mut Remote, blob: &str) {
    let create = format!(
        "CREATE TABLE \"my \"\"items\" (shop INTEGER, name TEXT, \"a b\" TEXT, found REAL, \
         data {blob}, PRIMARY KEY (shop, name));
         INSERT INTO \"my \"\"items\" VALUES (1, 'it''s', NULL, 1.5, NULL), (1, 'b', 'x', 2, NULL), \
         (2, 'b', '', 3, NULL), (10, 'c', 'y', 4, NULL);
         CREATE TABLE no_key (a TEXT); INSERT INTO no_key VALUES ('x');"
    );
    let error = remote.sql(&create, false).await.unwrap_err();
    assert!(error.contains("read-only") || error.contains("readonly"));
    remote.sql(&create, true).await.unwrap();
    // An error undoes everything before it
    let error = remote
        .sql("DELETE FROM no_key; SELECT * FROM missing;", true)
        .await;
    assert!(error.unwrap_err().contains("missing"));
    let shown = remote.sql("SELECT a FROM no_key", false).await.unwrap();
    assert!(shown.contains('x'));

    let tables = remote.database.tables(&mut remote.client, "test");
    let tables = tables.await.unwrap();
    let table = tables.iter().find(|t| t.name == "my \"items").unwrap();
    let no_key = tables.iter().find(|t| t.name == "no_key").unwrap();
    assert!(remote.load(no_key).await.columns.iter().all(|c| !c.is_key));

    let mut rows = remote.load(table).await;
    let names: Vec<_> = rows.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["shop", "name", "a b", "found", "data"]);
    assert_eq!(rows.rows.len(), 4);
    let quoted = rows.rows.iter().position(|r| r[1] == some("it's")).unwrap();
    let b = rows
        .rows
        .iter()
        .position(|r| r[0] == some("1") && r[1] == some("b"));
    let b = b.unwrap();
    assert_eq!(rows.rows[quoted][2], None);

    let text = "'; DROP TABLE no_key; -- $undergrid$ \\ :x\nü";
    rows.edits.insert((quoted, 2), some(text));
    rows.edits.insert((quoted, 3), some("7.25"));
    rows.edits.insert((b, 2), None);
    rows.deleted.insert(2);
    let new = [(0, some("9")), (1, some("new")), (2, some(""))];
    rows.added.push(new.into_iter().collect());
    let stale = rows.clone();
    remote.save(table, &rows).await.unwrap();

    let rows = remote.load(table).await;
    let find = |shop: &str, name: &str| {
        let mut found = rows.rows.iter();
        found.find(|r| r[0] == some(shop) && r[1] == some(name))
    };
    assert_eq!(rows.rows.len(), 4);
    assert_eq!(find("1", "it's").unwrap()[2], some(text));
    assert_eq!(find("1", "it's").unwrap()[3], some("7.25"));
    assert_eq!(find("1", "b").unwrap()[2], None);
    assert_eq!(find("9", "new").unwrap()[2], some(""));
    assert!(find("2", "b").is_none());
    assert_eq!(rows.rows[3][0], some("10"));

    // Not only read back like it was sent
    let length = "SELECT length(\"a b\") FROM \"my \"\"items\" WHERE name = 'it''s' -- end";
    let length = remote.sql(length, false).await.unwrap();
    assert!(length.contains(&text.chars().count().to_string()));

    // Someone else changed a row, so the other changes are not saved either
    let mut mixed = rows.clone();
    mixed.added.push([(0, some("10")), (1, some("x"))].into());
    mixed.edits = stale.edits.clone();
    mixed.rows = stale.rows.clone();
    let error = remote.save(table, &mixed).await.unwrap_err();
    assert!(error.contains("changed meanwhile"), "{}", error);
    assert_eq!(remote.load(table).await.rows, rows.rows);

    // Long values are never written back shortened
    let long = "x".repeat(5000);
    let update = format!("UPDATE \"my \"\"items\" SET \"a b\" = '{long}'");
    remote.sql(&update, true).await.unwrap();
    let mut rows = remote.load(table).await;
    assert!(is_cut(&rows.rows[0][2]));
    let update = "UPDATE \"my \"\"items\" SET \"a b\" = 'y' || \"a b\"";
    remote.sql(update, true).await.unwrap();
    rows.deleted.insert(0);
    let error = remote.save(table, &rows).await.unwrap_err();
    assert!(error.contains("changed meanwhile"), "{}", error);
    let mut rows = remote.load(table).await;
    rows.deleted.insert(0);
    remote.save(table, &rows).await.unwrap();

    // SQLite does not turn values into the type of these keys
    if blob == "BLOB" {
        for kind in ["", "BLOB"] {
            let sql = format!(
                "DROP TABLE IF EXISTS odd; CREATE TABLE odd (id {kind} PRIMARY KEY, a TEXT); \
                 INSERT INTO odd VALUES (1, 'x'), (2, 'y');"
            );
            remote.sql(&sql, true).await.unwrap();
            let odd = Table {
                schema: String::new(),
                name: "odd".to_string(),
            };
            let mut rows = remote.load(&odd).await;
            rows.edits.insert((0, 1), some("new"));
            rows.deleted.insert(1);
            remote.save(&odd, &rows).await.unwrap();
            assert_eq!(remote.load(&odd).await.rows, [["1", "new"].map(some)]);
        }
        // Making a table again keeps the rows that belong to it
        let rebuild = "CREATE TABLE new (id INTEGER PRIMARY KEY); \
                       INSERT INTO new SELECT id FROM parent; DROP TABLE parent; \
                       ALTER TABLE new RENAME TO parent; PRAGMA foreign_keys = ON;";
        let sql = "CREATE TABLE parent (id INTEGER PRIMARY KEY); INSERT INTO parent VALUES (1); \
                   CREATE TABLE child (id REFERENCES parent ON DELETE CASCADE); \
                   INSERT INTO child VALUES (1);";
        remote.sql(sql, true).await.unwrap();
        let comments = "/* old */\n".repeat(40);
        let late = format!("{comments}SELECT 1; PRAGMA foreign_keys = OFF; {rebuild}");
        let error = remote.sql(&late, true).await.unwrap_err();
        assert!(error.contains("before all other SQL"));
        let sql = format!("-- new table\nPRAGMA foreign_keys=OFF; {rebuild}");
        remote.sql(&sql, true).await.unwrap();
        let count = remote.sql("SELECT count(*) + 40 FROM child", false).await;
        assert!(count.unwrap().contains("41"));

        // The app writes between reading and writing
        let sql = "SELECT count(*) FROM ticks; \
                   WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 5000000) \
                   SELECT count(*) FROM n; DROP TABLE odd;";
        remote.sql(sql, true).await.unwrap();
    }

    // Each statement is fast enough, but not all of them
    if blob == "BYTEA" {
        let sql = "INSERT INTO no_key VALUES ('late'); SELECT pg_sleep(8); SELECT pg_sleep(8);";
        let error = remote.sql(sql, true).await.unwrap_err();
        assert!(error.contains("too long"), "{}", error);
        sleep(Duration::from_secs(3)).await;
    }

    // Saved, even if there is too much to show
    let sql = "WITH RECURSIVE long(n, a) AS (SELECT 1, CAST('zzzz' AS TEXT) \
               UNION ALL SELECT n + 1, a || a FROM long WHERE n < 21) \
               INSERT INTO no_key SELECT a FROM long WHERE n > 18; SELECT a FROM no_key;";
    let shown = remote.sql(sql, true).await;
    assert!(shown.unwrap().ends_with("(there was more output)"));
    // More rows than SQLite shows
    let sql = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 1500) \
               INSERT INTO no_key SELECT CAST(i AS TEXT) FROM n RETURNING a;";
    remote.sql(sql, true).await.unwrap();

    let count = remote.sql("SELECT count(*) + 100 FROM no_key", false).await;
    assert!(count.unwrap().contains("1604"));
}

#[tokio::test(flavor = "multi_thread")]
async fn data_and_settings_of_an_app_can_be_changed() {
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
    sleep(Duration::from_secs(1)).await;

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
    let services = ["db", "backup", "app"].map(String::from);
    let volumes = ["pg", "data"].map(String::from);
    let mut found = vec![];
    for _ in 0..90 {
        (found, _) = find(&mut client, "test", &services, &volumes).await;
        if found.len() == 2 {
            break;
        }
        sleep(Duration::from_secs(1)).await;
    }
    let sqlite = Database::Sqlite {
        volume: "data".to_string(),
        path: "app's?.db".to_string(),
    };
    let service = "db".to_string();
    assert_eq!(found, [Database::Postgres { service }, sqlite]);

    for (database, blob) in found.into_iter().zip(["BYTEA", "BLOB"]) {
        let client = client.clone();
        check_edits(&mut Remote { client, database }, blob).await;
    }

    // The app still writes, and owns everything
    let shell = async |client: &mut Client, script: &str| -> RunInAppResponse {
        let command = ["sh", "-c", script].map(String::from).to_vec();
        let place = Place::Service("app".to_string());
        run(client, "test", place, command, vec![]).await.unwrap()
    };
    let script = "stat -c '%u %g' /data/* | sort -u; python3 -c \"import sqlite3, time; \
                  db = sqlite3.connect('/data/app\\'s?.db'); \
                  count = lambda: db.execute('SELECT count(*) FROM ticks').fetchone()[0]; \
                  a = count(); time.sleep(1); \
                  print(count() > a, db.execute('PRAGMA integrity_check').fetchone()[0])\"";
    let result = output(shell(&mut client, script).await).unwrap();
    assert_eq!(String::from_utf8(result).unwrap(), "1000 1000\nTrue ok\n");

    // Files keep their owner and permissions
    let script = "mkdir /data/a; printf old > /data/a/file; chown 70:80 /data/a/file; \
                  chmod 640 /data/a/file; ln -s /etc/passwd /data/a/link; ln -s loop /data/a/loop";
    shell(&mut client, script).await;
    let mut file = async |args: &[&str], input: &[u8]| {
        let result = help(&mut client, "test", "data", args, input.to_vec()).await;
        result.map_err(|e| e.to_string())
    };
    let listed = rows(&file(&["list_files", "a"], b"").await.unwrap());
    assert_eq!(listed[0], ["file", "3", "file"].map(some));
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
    .await;
    assert_eq!(result.stdout, b"70 80 640\nfile\nlink\nloop\n");

    // Settings
    let (mut files, deployment) = apps::get_files(&mut client, &token, "test").await.unwrap();
    let env = files.iter_mut().find(|f| f.path == ".env").unwrap();
    assert_eq!(env.data, b"# secret\nPASSWORD=one\n");
    env.data = b"# secret\nPASSWORD=two\n".to_vec();
    let replace = async |client: &mut Client, deployment: &str| {
        let old = deployment.to_string();
        apps::replace_files(client, &token, "test", &files, old).await
    };
    replace(&mut client, &deployment).await.unwrap();
    let (new, _) = apps::get_files(&mut client, &token, "test").await.unwrap();
    assert!(new.iter().any(|f| f.data.ends_with(b"PASSWORD=two\n")));
    let error = replace(&mut client, &deployment).await.unwrap_err();
    assert!(error.to_string().contains("changed meanwhile"), "{}", error);
}
