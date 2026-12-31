//! End to end: a real `lt serve` process and `lt` clients that get
//! their settings from a test broker.

use std::io::{Read, Write};
use std::os::unix::net::UnixListener;
use std::path::PathBuf;
use std::process::{Child, Command, Output};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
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

#[derive(serde::Serialize)]
enum Reply {
    Secret(Vec<u8>),
}

/// A broker that gives `secret` to one client.
fn serve_secret(server: &Server, secret: String) -> PathBuf {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let number = NEXT.fetch_add(1, Ordering::Relaxed);
    let socket = server.dir.path().join(format!("broker-{number}.sock"));
    let listener = UnixListener::bind(&socket).unwrap();
    std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut length = [0; 4];
        stream.read_exact(&mut length).unwrap();
        let mut request = vec![0; u32::from_le_bytes(length) as usize];
        stream.read_exact(&mut request).unwrap();
        let reply = Ok::<_, ()>(Reply::Secret(secret.into_bytes()));
        let reply = rmp_serde::to_vec(&reply).unwrap();
        let length = u32::try_from(reply.len()).unwrap();
        stream.write_all(&length.to_le_bytes()).unwrap();
        stream.write_all(&reply).unwrap();
    });
    socket
}

fn settings(server: &Server, token: &str) -> String {
    format!("url = \"{}\"\ntoken = \"{token}\"\n", server.url)
}

fn lt(server: &Server, token: &str, actor: &str, args: &[&str]) -> Output {
    Command::new(LT)
        .env(
            "LT_BROKER_SOCKET",
            serve_secret(server, settings(server, token)),
        )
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
                .env(
                    "LT_BROKER_SOCKET",
                    serve_secret(&server, settings(&server, TOKEN)),
                )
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

#[tokio::test]
async fn the_caller_cannot_choose_the_address_that_gets_the_token() {
    let server = start_server().await;
    let trap = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    trap.set_nonblocking(true).unwrap();
    let trap_url = format!("http://{}", trap.local_addr().unwrap());

    let output = Command::new(LT)
        .env(
            "LT_BROKER_SOCKET",
            serve_secret(&server, settings(&server, TOKEN)),
        )
        .env("LT_URL", &trap_url)
        .env("http_proxy", &trap_url)
        .env("all_proxy", &trap_url)
        .env_remove("LT_DB")
        .arg("list")
        .output()
        .unwrap();

    stdout(&output);
    assert_eq!(
        trap.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[tokio::test]
async fn without_a_usable_record_lt_fails_and_does_not_show_it() {
    let server = start_server().await;
    let missing = Command::new(LT)
        .env("LT_BROKER_SOCKET", server.dir.path().join("none.sock"))
        .env_remove("LT_DB")
        .arg("list")
        .output()
        .unwrap();
    assert_eq!(missing.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&missing.stderr).contains("--db"));

    let invalid = Command::new(LT)
        .env(
            "LT_BROKER_SOCKET",
            serve_secret(&server, "raw-secret".into()),
        )
        .env_remove("LT_DB")
        .arg("list")
        .output()
        .unwrap();
    assert!(!invalid.status.success());
    assert!(!String::from_utf8_lossy(&invalid.stderr).contains("raw-secret"));
}

#[tokio::test]
async fn events_and_delivered_serve_the_pi_extensions() {
    let server = start_server().await;
    let id = create_task(&server, "Seen before");
    let events = |after: &str| -> Vec<serde_json::Value> {
        let args = ["--json", "events", "--after", after];
        serde_json::from_str(&stdout(&lt(&server, TOKEN, "watcher", &args))).unwrap()
    };
    let last = events("0").last().unwrap()["id"].to_string();
    stdout(&lt(&server, TOKEN, "worker-a", &["comment", &id, "news"]));
    let new = events(&last);
    assert_eq!(new.len(), 1);
    assert_eq!(new[0]["action"], "commented");
    assert_eq!(new[0]["task_id"], id.as_str());

    let due = "2020-01-01T00:00:00+00:00";
    stdout(&lt(
        &server,
        TOKEN,
        "planner",
        &["update", &id, "--due", due],
    ));
    let due_tasks = || -> Vec<serde_json::Value> {
        serde_json::from_str(&stdout(&lt(&server, TOKEN, "host", &["--json", "due"]))).unwrap()
    };
    let due_at = due_tasks()[0]["due_at"].as_str().unwrap().to_owned();
    let stale = lt(
        &server,
        TOKEN,
        "host",
        &["delivered", &id, "2021-01-01T00:00:00Z"],
    );
    assert_eq!(stale.status.code(), Some(3));
    stdout(&lt(&server, TOKEN, "host", &["delivered", &id, &due_at]));
    let again = lt(&server, TOKEN, "host", &["delivered", &id, &due_at]);
    assert_eq!(again.status.code(), Some(3));
    assert!(due_tasks().is_empty());
}

#[tokio::test]
async fn api_calls_a_route_and_stays_on_the_shared_server() {
    let server = start_server().await;
    let api = |args: &[&str]| lt(&server, TOKEN, "panel", &[&["api"], args].concat());
    let body = r#"{"project":"test","title":"Panel","description":"Écran"}"#;
    let output = api(&["POST", "/requests", "--status", "--data", body]);
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "HTTP 201 Created\n"
    );
    let created: serde_json::Value = serde_json::from_str(&stdout(&output)).unwrap();
    let route = format!("/requests/{}", created["id"].as_str().unwrap());
    stdout(&api(&["PATCH", &route, "-d", r#"{"evidence":"seen"}"#]));
    let listed: serde_json::Value =
        serde_json::from_str(&stdout(&api(&["GET", "/requests?project=test"]))).unwrap();
    assert_eq!(listed[0]["evidence"], "seen");
    assert_eq!(listed[0]["description"], "Écran");

    let rejected = api(&["PATCH", "/requests/none", "-d", "{}"]);
    assert!(!rejected.status.success());
    assert!(String::from_utf8_lossy(&rejected.stderr).starts_with("Error: HTTP 4"));

    let trap = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    trap.set_nonblocking(true).unwrap();
    let address = trap.local_addr().unwrap();
    for path in [
        format!("http://{address}/x"),
        format!("/http://{address}/x"),
        format!("//{address}/x"),
        format!("///{address}/x"),
        format!("/\\\\{address}/x"),
    ] {
        api(&["GET", &path]);
        let refused = trap.accept().unwrap_err().kind();
        assert_eq!(refused, std::io::ErrorKind::WouldBlock, "{path}");
    }
}

/// A server that gives `reply` to every request and counts the requests.
fn answer_with(reply: &'static str) -> (String, Arc<AtomicU32>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let count = Arc::new(AtomicU32::new(0));
    let requests = count.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let _ = stream.read(&mut [0; 4096]).unwrap();
            requests.fetch_add(1, Ordering::SeqCst);
            stream.write_all(reply.as_bytes()).unwrap();
        }
    });
    (url, count)
}

#[tokio::test]
async fn api_shows_retry_after_before_the_message() {
    let mut server = start_server().await;
    (server.url, _) = answer_with(
        "HTTP/1.1 503 Service Unavailable\r\nRetry-After: 5\r\nContent-Length: 4\r\nConnection: close\r\n\r\nbusy",
    );
    let output = lt(&server, TOKEN, "panel", &["api", "GET", "/tasks"]);
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&output.stderr).trim_end(),
        "Error: HTTP 503 Service Unavailable (Retry-After: 5): busy"
    );
}

#[tokio::test]
async fn api_sends_a_post_once_and_marks_a_missing_answer() {
    const POST: [&str; 5] = ["api", "POST", "/requests", "--data", "{}"];
    const NO_ANSWER: &str = "Error: no complete answer from the server";
    let mut server = start_server().await;
    for (reply, code, message) in [
        ("", 4, NO_ANSWER),
        (
            "HTTP/1.1 201 Created\r\nContent-Length: 9\r\n\r\n{",
            4,
            NO_ANSWER,
        ),
        (
            "HTTP/1.1 307 Temporary Redirect\r\nLocation: /again\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            1,
            "Error: HTTP 307 Temporary Redirect: ",
        ),
    ] {
        let (url, count) = answer_with(reply);
        server.url = url;
        let output = lt(&server, TOKEN, "panel", &POST);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(code), "{stderr}");
        assert!(stderr.starts_with(message), "{stderr}");
        assert!(output.stdout.is_empty());
        assert_eq!(count.load(Ordering::SeqCst), 1, "{reply}");
    }
    let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    server.url = format!("http://{}", closed.local_addr().unwrap());
    drop(closed);
    let output = lt(&server, TOKEN, "panel", &["api", "GET", "/tasks"]);
    assert_eq!(output.status.code(), Some(4));
}

/// Runs `lt link` with no broker to read settings from.
fn link(target: &str, id: &str) -> Output {
    Command::new(LT)
        .env("LT_BROKER_SOCKET", "/nonexistent/broker.sock")
        .env_remove("LT_DB")
        .args(["link", target, id])
        .output()
        .unwrap()
}

#[test]
fn link_prints_desktop_markdown_offline() {
    for (target, id, expected) in [
        ("task", "lt-4612", "[lt-4612](pi://task/lt-4612)\n"),
        ("request", "req-1234", "[req-1234](pi://request/req-1234)\n"),
        (
            "walkthrough",
            "lt-4612",
            "[Walk Through](pi://walkthrough/lt-4612)\n",
        ),
    ] {
        assert_eq!(String::from_utf8_lossy(&link(target, id).stdout), expected);
    }
}

#[test]
fn link_refuses_ids_of_another_type_or_with_url_characters() {
    for (target, id) in [
        ("task", "req-1234"),
        ("task", "4612"),
        ("task", "lt-"),
        ("task", "lt-4612/"),
        ("task", "lt-4612?x"),
        ("task", "lt-46#2"),
        ("task", "lt-é"),
        ("request", "lt-4612"),
        ("walkthrough", "req-1234"),
    ] {
        let output = link(target, id);
        assert_eq!(output.status.code(), Some(2), "{target} {id}");
        assert!(output.stdout.is_empty(), "{target} {id}");
    }
}
