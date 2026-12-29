//! End to end: a real `lt serve` process and `lt` clients in LT_URL mode.

use std::process::{Child, Command, Output};
use std::time::Duration;

use tempfile::TempDir;

const LT: &str = env!("CARGO_BIN_EXE_lt");
const TOKEN: &str = "test-token-1";

struct Server {
    child: Child,
    url: String,
    dir: TempDir,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

async fn start_server() -> Server {
    let dir = TempDir::new().unwrap();
    let tokens = dir.path().join("tokens");
    std::fs::write(&tokens, format!("other-token\n\n{TOKEN}\n")).unwrap();
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let mut child = spawn_server(&dir, &tokens, port);
    let url = format!("http://127.0.0.1:{port}");
    for _ in 0..100 {
        if reqwest::get(format!("{url}/healthz")).await.is_ok() {
            return Server { child, url, dir };
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    child.kill().unwrap();
    child.wait().unwrap();
    panic!("lt serve did not become healthy");
}

fn spawn_server(dir: &TempDir, tokens: &std::path::Path, port: u16) -> Child {
    Command::new(LT)
        .arg("--db")
        .arg(dir.path().join("tasks.db"))
        .args([
            "serve",
            "--addr",
            &format!("127.0.0.1:{port}"),
            "--token-file",
        ])
        .arg(tokens)
        .stderr(std::fs::File::create(dir.path().join("stderr.log")).unwrap())
        .spawn()
        .unwrap()
}

fn lt(server: &Server, token: &str, actor: &str, args: &[&str]) -> Output {
    Command::new(LT)
        .env("LT_URL", &server.url)
        .env("LT_TOKEN", token)
        .env("LT_ACTOR", actor)
        .env("LT_PROJECT", "test")
        .env_remove("LT_DB")
        .args(args)
        .output()
        .unwrap()
}

fn stdout(output: &Output) -> String {
    assert!(
        output.status.success(),
        "lt failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout.clone()).unwrap()
}

#[tokio::test]
async fn remote_cli_round_trip_and_single_claim_winner() {
    let server = start_server().await;

    let created = stdout(&lt(
        &server,
        TOKEN,
        "planner",
        &["--json", "create", "Ship tracker", "-p", "2"],
    ));
    let task: serde_json::Value = serde_json::from_str(&created).unwrap();
    let id = task["id"].as_str().unwrap().to_owned();
    assert_eq!(task["title"], "Ship tracker");
    assert_eq!(task["priority"], 2);

    assert!(stdout(&lt(&server, TOKEN, "worker-a", &["ready"])).contains(&id));

    let wrong_project = lt(
        &server,
        TOKEN,
        "worker-a",
        &["claim", &id, "--project", "other"],
    );
    assert!(!wrong_project.status.success());
    assert!(
        String::from_utf8_lossy(&wrong_project.stderr).contains("belongs to project test"),
        "{}",
        String::from_utf8_lossy(&wrong_project.stderr)
    );

    let first = lt(&server, TOKEN, "worker-a", &["claim", &id]);
    assert!(stdout(&first).contains("Claimed"));
    let second = lt(&server, TOKEN, "worker-b", &["claim", &id]);
    assert!(!second.status.success());
    assert!(
        String::from_utf8_lossy(&second.stderr).contains("already assigned to worker-a"),
        "{}",
        String::from_utf8_lossy(&second.stderr)
    );
    assert!(!stdout(&lt(&server, TOKEN, "worker-a", &["ready"])).contains(&id));

    stdout(&lt(&server, TOKEN, "worker-a", &["close", &id]));
    let shown: serde_json::Value = serde_json::from_str(&stdout(&lt(
        &server,
        TOKEN,
        "worker-a",
        &["--json", "show", &id],
    )))
    .unwrap();
    assert_eq!(shown["status"], "completed");
    assert_eq!(shown["assignee"], "worker-a");

    let history = stdout(&lt(&server, TOKEN, "worker-a", &["history", &id]));
    assert!(history.contains("planner created"));
    assert!(history.contains("worker-a claimed"));
    assert!(history.contains("worker-a closed"));

    let created_second = stdout(&lt(
        &server,
        TOKEN,
        "planner",
        &["--json", "create", "Second task", "-p", "0"],
    ));
    let second_task: serde_json::Value = serde_json::from_str(&created_second).unwrap();
    let second_id = second_task["id"].as_str().unwrap().to_owned();

    let claimed_next = stdout(&lt(&server, TOKEN, "worker-b", &["claim"]));
    assert!(claimed_next.contains(&second_id), "{claimed_next}");
    let shown_second: serde_json::Value = serde_json::from_str(&stdout(&lt(
        &server,
        TOKEN,
        "worker-b",
        &["--json", "show", &second_id],
    )))
    .unwrap();
    assert_eq!(shown_second["assignee"], "worker-b");
    assert_eq!(shown_second["status"], "in_progress");

    let none_ready = lt(&server, TOKEN, "worker-c", &["claim"]);
    assert!(!none_ready.status.success());
    assert!(
        String::from_utf8_lossy(&none_ready.stderr).contains("No ready task to claim"),
        "{}",
        String::from_utf8_lossy(&none_ready.stderr)
    );
}

#[tokio::test]
async fn remote_cli_rejects_unknown_token_and_missing_task() {
    let server = start_server().await;

    let unauthorized = lt(&server, "wrong-token", "intruder", &["list"]);
    assert!(!unauthorized.status.success());
    assert!(String::from_utf8_lossy(&unauthorized.stderr).contains("401"));

    let missing = lt(&server, TOKEN, "worker-a", &["show", "lt-none"]);
    assert!(!missing.status.success());
    assert!(String::from_utf8_lossy(&missing.stderr).contains("Task not found: lt-none"));
}

#[tokio::test]
async fn every_claim_requires_a_project() {
    let server = start_server().await;
    let created = stdout(&lt(
        &server,
        TOKEN,
        "planner",
        &["--json", "create", "Scoped task", "-p", "0"],
    ));
    let task: serde_json::Value = serde_json::from_str(&created).unwrap();
    let id = task["id"].as_str().unwrap().to_owned();

    for args in [vec!["claim"], vec!["claim", id.as_str()]] {
        for env in [None, Some(""), Some("  ")] {
            let output = Command::new(LT)
                .env("LT_URL", &server.url)
                .env("LT_TOKEN", TOKEN)
                .env("LT_ACTOR", "worker-a")
                .env_remove("LT_PROJECT")
                .env_remove("LT_DB")
                .args(&args)
                .envs(env.map(|value| ("LT_PROJECT", value)))
                .output()
                .unwrap();

            assert!(!output.status.success(), "args: {args:?}, env: {env:?}");
            assert!(
                String::from_utf8_lossy(&output.stderr)
                    .contains("project is required to claim a task"),
                "args: {args:?}, env: {env:?}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
    }
    stdout(&lt(&server, TOKEN, "planner", &["close", &id]));
}

fn create_task(server: &Server, title: &str) -> String {
    let created = stdout(&lt(server, TOKEN, "planner", &["--json", "create", title]));
    let task: serde_json::Value = serde_json::from_str(&created).unwrap();
    task["id"].as_str().unwrap().to_owned()
}

fn assignee(server: &Server, id: &str) -> serde_json::Value {
    let shown = stdout(&lt(server, TOKEN, "planner", &["--json", "show", id]));
    serde_json::from_str::<serde_json::Value>(&shown).unwrap()["assignee"].clone()
}

#[tokio::test]
async fn update_reassigns_and_releases_a_claimed_task() {
    let server = start_server().await;
    let id = create_task(&server, "Stalled work");
    stdout(&lt(&server, TOKEN, "worker-a", &["claim", &id]));

    stdout(&lt(
        &server,
        TOKEN,
        "planner",
        &["update", &id, "--assignee", "worker-c"],
    ));
    assert_eq!(assignee(&server, &id), "worker-c");

    let release = ["update", &id, "--assignee", "", "--status", "pending"];
    stdout(&lt(&server, TOKEN, "planner", &release));
    assert!(assignee(&server, &id).is_null());
    assert!(stdout(&lt(&server, TOKEN, "worker-b", &["ready"])).contains(&id));
    assert!(stdout(&lt(&server, TOKEN, "worker-b", &["claim", &id])).contains("Claimed"));
    assert_eq!(assignee(&server, &id), "worker-b");
}

/// Takes the first `count` of the 65,536 possible task IDs.
fn occupy_task_ids(server: &Server, count: u32) {
    rusqlite::Connection::open(server.dir.path().join("tasks.db"))
        .unwrap()
        .execute(
            "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i + 1 < ?1)
             INSERT INTO tasks (id, title, created_at, updated_at, project)
             SELECT printf('lt-%04x', i), 'occupied', 'a', 'a', 'test' FROM n",
            [count],
        )
        .unwrap();
}

/// With 1/8 of the IDs taken, 100 creates without a retry pass once in 600,000 runs,
/// and with ten attempts fail once in 10,000,000.
#[tokio::test]
async fn create_picks_another_id_when_the_generated_one_is_taken() {
    let server = start_server().await;
    occupy_task_ids(&server, 0x2000);

    let ids: std::collections::HashSet<String> = (0..100)
        .map(|n| create_task(&server, &format!("New task {n}")))
        .collect();

    assert_eq!(ids.len(), 100);
    assert!(ids.iter().all(|id| id.as_str() >= "lt-2000"), "{ids:?}");
}

#[tokio::test]
async fn server_error_logs_one_line_without_task_text_or_token() {
    let server = start_server().await;
    occupy_task_ids(&server, 0x10000);

    let failed = lt(&server, TOKEN, "planner", &["create", "Private title"]);
    assert!(!failed.status.success());
    let missing = lt(&server, TOKEN, "planner", &["show", "lt-none"]);
    assert!(!missing.status.success());

    let log = std::fs::read_to_string(server.dir.path().join("stderr.log")).unwrap();
    let errors: Vec<&str> = log.lines().filter(|line| line.contains("error=")).collect();
    assert_eq!(
        errors,
        [r#"500 POST /tasks actor="planner" error="no free task ID after 10 attempts""#]
    );
    assert!(
        !log.contains("Private title") && !log.contains(TOKEN),
        "{log}"
    );
}
