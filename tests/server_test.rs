use std::{net::SocketAddr, path::Path};

use llm_tasks::{db::Database, server};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::TcpListener;

const TOKEN: &str = "test-secret";

async fn start_server() -> (String, reqwest::Client, TempDir) {
    let dir = TempDir::new().unwrap();
    let db = Database::open(&dir.path().join("tasks.db")).await.unwrap();
    let rules = dir.path().join("rules.md");
    std::fs::write(&rules, "# Rules\n\nClaim before working.\n").unwrap();
    let app = server::router(db, vec![TOKEN.to_owned()], Some(rules));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{addr}"), reqwest::Client::new(), dir)
}

fn request(
    client: &reqwest::Client,
    method: reqwest::Method,
    url: String,
) -> reqwest::RequestBuilder {
    client.request(method, url).bearer_auth(TOKEN)
}

async fn create(client: &reqwest::Client, base: &str, title: &str) -> Value {
    request(client, reqwest::Method::POST, format!("{base}/tasks"))
        .json(&json!({"project": "test", "title": title, "description": "concrete details", "priority": 3}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap()
}

#[tokio::test]
async fn auth_is_required_except_healthz() {
    let (base, client, _dir) = start_server().await;
    let no_token = client.get(format!("{base}/tasks")).send().await.unwrap();
    assert_eq!(no_token.status(), reqwest::StatusCode::UNAUTHORIZED);
    let wrong_token = client
        .get(format!("{base}/tasks"))
        .bearer_auth("wrong")
        .send()
        .await
        .unwrap();
    assert_eq!(wrong_token.status(), reqwest::StatusCode::UNAUTHORIZED);
    assert_eq!(
        wrong_token.json::<Value>().await.unwrap()["error"],
        "Unauthorized"
    );
    let health = client.get(format!("{base}/healthz")).send().await.unwrap();
    assert_eq!(health.status(), reqwest::StatusCode::OK);
    assert_eq!(health.text().await.unwrap(), "ok");
}

#[tokio::test]
async fn create_get_list_ready_claim_close_records_actor() {
    let (base, client, _dir) = start_server().await;
    let created = create(&client, &base, "HTTP task").await;
    assert_eq!(created["title"], "HTTP task");
    assert_eq!(created["description"], "concrete details");
    let id = created["id"].as_str().unwrap();

    let fetched: Value = request(&client, reqwest::Method::GET, format!("{base}/tasks/{id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(fetched["id"], id);
    let listed: Vec<Value> = request(&client, reqwest::Method::GET, format!("{base}/tasks"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(listed.iter().any(|task| task["id"] == id));
    let ready: Vec<Value> = request(&client, reqwest::Method::GET, format!("{base}/tasks/ready"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(ready.iter().any(|task| task["id"] == id));

    let claim = request(
        &client,
        reqwest::Method::POST,
        format!("{base}/tasks/{id}/claim"),
    )
    .json(&json!({"project": "test"}))
    .header("X-LT-Actor", "worker-7")
    .send()
    .await
    .unwrap();
    assert_eq!(claim.status(), reqwest::StatusCode::NO_CONTENT);
    let close = request(
        &client,
        reqwest::Method::POST,
        format!("{base}/tasks/{id}/close"),
    )
    .header("X-LT-Actor", "worker-7")
    .send()
    .await
    .unwrap();
    assert_eq!(close.status(), reqwest::StatusCode::NO_CONTENT);
    let final_task: Value = request(&client, reqwest::Method::GET, format!("{base}/tasks/{id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(final_task["status"], "completed");
    assert_eq!(final_task["assignee"], "worker-7");
    let events: Vec<Value> = request(
        &client,
        reqwest::Method::GET,
        format!("{base}/tasks/{id}/events"),
    )
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    assert!(
        events
            .iter()
            .any(|event| event["actor"] == "worker-7" && event["action"] == "claimed")
    );
    assert!(
        events
            .iter()
            .any(|event| event["actor"] == "worker-7" && event["action"] == "closed")
    );
    assert!(
        events
            .iter()
            .any(|event| event["actor"] == "unknown" && event["action"] == "created")
    );
}

#[tokio::test]
async fn unknown_task_returns_json_404() {
    let (base, client, _dir) = start_server().await;
    let response = request(
        &client,
        reqwest::Method::GET,
        format!("{base}/tasks/no-such-task"),
    )
    .send()
    .await
    .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::NOT_FOUND);
    assert!(
        response.json::<Value>().await.unwrap()["error"]
            .as_str()
            .unwrap()
            .contains("not found")
    );
}

#[tokio::test]
async fn second_claim_returns_409_and_dependency_changes_readiness() {
    let (base, client, _dir) = start_server().await;
    let blocker = create(&client, &base, "Blocker").await;
    let dependent = create(&client, &base, "Dependent").await;
    let blocker_id = blocker["id"].as_str().unwrap();
    let dependent_id = dependent["id"].as_str().unwrap();

    let added = request(
        &client,
        reqwest::Method::POST,
        format!("{base}/tasks/{dependent_id}/dependencies"),
    )
    .json(&json!({"depends_on": blocker_id}))
    .send()
    .await
    .unwrap();
    assert_eq!(added.status(), reqwest::StatusCode::NO_CONTENT);
    let dependencies: Vec<Value> = request(
        &client,
        reqwest::Method::GET,
        format!("{base}/tasks/{dependent_id}/dependencies"),
    )
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    assert_eq!(dependencies[0]["dep_type"], "blocks");
    let ready: Vec<Value> = request(&client, reqwest::Method::GET, format!("{base}/tasks/ready"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!ready.iter().any(|task| task["id"] == dependent_id));

    let first_claim = request(
        &client,
        reqwest::Method::POST,
        format!("{base}/tasks/{blocker_id}/claim"),
    )
    .json(&json!({"project": "test"}))
    .send()
    .await
    .unwrap();
    assert_eq!(first_claim.status(), reqwest::StatusCode::NO_CONTENT);
    let second_claim = request(
        &client,
        reqwest::Method::POST,
        format!("{base}/tasks/{blocker_id}/claim"),
    )
    .json(&json!({"project": "test"}))
    .send()
    .await
    .unwrap();
    assert_eq!(second_claim.status(), reqwest::StatusCode::CONFLICT);
    let close = request(
        &client,
        reqwest::Method::POST,
        format!("{base}/tasks/{blocker_id}/close"),
    )
    .send()
    .await
    .unwrap();
    assert_eq!(close.status(), reqwest::StatusCode::NO_CONTENT);
    let ready: Vec<Value> = request(&client, reqwest::Method::GET, format!("{base}/tasks/ready"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(ready.iter().any(|task| task["id"] == dependent_id));
}

#[tokio::test]
async fn concurrent_http_claims_have_one_winner() {
    let (base, client, _dir) = start_server().await;
    let task = create(&client, &base, "Concurrent claim").await;
    let id = task["id"].as_str().unwrap().to_owned();
    let mut claims = Vec::new();
    for index in 0..16 {
        let client = client.clone();
        let url = format!("{base}/tasks/{id}/claim");
        claims.push(tokio::spawn(async move {
            client
                .post(url)
                .bearer_auth(TOKEN)
                .header("X-LT-Actor", format!("actor-{index}"))
                .json(&json!({"project": "test"}))
                .send()
                .await
                .unwrap()
                .status()
        }));
    }
    let mut successes = 0;
    let mut conflicts = 0;
    for claim in claims {
        match claim.await.unwrap() {
            reqwest::StatusCode::NO_CONTENT => successes += 1,
            reqwest::StatusCode::CONFLICT => conflicts += 1,
            status => panic!("unexpected claim response: {status}"),
        }
    }
    assert_eq!(successes, 1);
    assert_eq!(conflicts, 15);
}

#[tokio::test]
async fn concurrent_claim_next_requests_never_share_a_task() {
    let (base, client, _dir) = start_server().await;
    let mut created = Vec::new();
    for n in 0..4 {
        let task = create(&client, &base, &format!("Task {n}")).await;
        created.push(task["id"].as_str().unwrap().to_owned());
    }

    let mut claims = Vec::new();
    for index in 0..12 {
        let client = client.clone();
        let url = format!("{base}/tasks/claim");
        claims.push(tokio::spawn(async move {
            client
                .post(url)
                .bearer_auth(TOKEN)
                .header("X-LT-Actor", format!("actor-{index}"))
                .json(&json!({"project": "test"}))
                .send()
                .await
                .unwrap()
        }));
    }

    let mut claimed = Vec::new();
    let mut empty = 0;
    for claim in claims {
        let response = claim.await.unwrap();
        match response.status() {
            reqwest::StatusCode::OK => {
                let task: Value = response.json().await.unwrap();
                assert_eq!(task["status"], "in_progress");
                claimed.push(task["id"].as_str().unwrap().to_owned());
            }
            reqwest::StatusCode::NO_CONTENT => empty += 1,
            status => panic!("unexpected claim response: {status}"),
        }
    }

    claimed.sort();
    created.sort();
    assert_eq!(claimed, created);
    assert_eq!(empty, 8);
}

#[tokio::test]
async fn claim_next_requires_a_project() {
    let (base, client, _dir) = start_server().await;
    create(&client, &base, "Needs a project").await;

    let response = request(
        &client,
        reqwest::Method::POST,
        format!("{base}/tasks/claim"),
    )
    .json(&json!({}))
    .send()
    .await
    .unwrap();

    assert_eq!(response.status(), reqwest::StatusCode::BAD_REQUEST);
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["error"], "project is required");

    for project in ["", "  "] {
        let response = request(
            &client,
            reqwest::Method::POST,
            format!("{base}/tasks/claim"),
        )
        .json(&json!({"project": project}))
        .send()
        .await
        .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::BAD_REQUEST);
        let body: Value = response.json().await.unwrap();
        assert_eq!(body["error"], "project is required");
    }
}

#[tokio::test]
async fn claim_by_id_requires_the_task_project() {
    let (base, client, _dir) = start_server().await;
    let task = create(&client, &base, "Scoped claim").await;
    let id = task["id"].as_str().unwrap().to_owned();

    let missing = request(
        &client,
        reqwest::Method::POST,
        format!("{base}/tasks/{id}/claim"),
    )
    .json(&json!({}))
    .send()
    .await
    .unwrap();
    assert_eq!(missing.status(), reqwest::StatusCode::BAD_REQUEST);

    let empty = request(
        &client,
        reqwest::Method::POST,
        format!("{base}/tasks/{id}/claim"),
    )
    .json(&json!({"project": ""}))
    .send()
    .await
    .unwrap();
    assert_eq!(empty.status(), reqwest::StatusCode::BAD_REQUEST);

    let wrong = request(
        &client,
        reqwest::Method::POST,
        format!("{base}/tasks/{id}/claim"),
    )
    .json(&json!({"project": "other"}))
    .send()
    .await
    .unwrap();
    assert_eq!(wrong.status(), reqwest::StatusCode::BAD_REQUEST);
    let body: Value = wrong.json().await.unwrap();
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("belongs to project test")
    );

    let claim = request(
        &client,
        reqwest::Method::POST,
        format!("{base}/tasks/{id}/claim"),
    )
    .json(&json!({"project": "test"}))
    .send()
    .await
    .unwrap();
    assert_eq!(claim.status(), reqwest::StatusCode::NO_CONTENT);
}

#[path = "server_test/api_and_dashboard.rs"]
mod api_and_dashboard;

#[path = "server_test/requests.rs"]
mod requests;

#[path = "server_test/walkthroughs.rs"]
mod walkthroughs;

async fn add_blocker(
    client: &reqwest::Client,
    base: &str,
    blocked: &Value,
    blocker: &Value,
) -> (u16, String) {
    let id = blocked["id"].as_str().unwrap();
    let response = request(
        client,
        reqwest::Method::POST,
        format!("{base}/tasks/{id}/dependencies"),
    )
    .json(&json!({"depends_on": blocker["id"]}))
    .send()
    .await
    .unwrap();
    (response.status().as_u16(), response.text().await.unwrap())
}

#[tokio::test]
async fn dependencies_refuse_self_duplicates_and_cycles() {
    let (base, client, _dir) = start_server().await;
    let a = create(&client, &base, "A").await;
    let b = create(&client, &base, "B").await;
    let c = create(&client, &base, "C").await;
    let d = create(&client, &base, "D").await;
    for (blocked, blocker, status, message) in [
        (&a, &a, 400, "cannot block itself"),
        (&b, &a, 204, ""),
        (&b, &a, 409, "already blocks"),
        (&a, &b, 409, "cycle"),
        (&c, &b, 204, ""),
        (&a, &c, 409, "cycle"),
        // Two paths to the same blocker are not a cycle.
        (&d, &b, 204, ""),
        (&d, &c, 204, ""),
        (&c, &a, 204, ""),
    ] {
        let (actual, body) = add_blocker(&client, &base, blocked, blocker).await;
        let pair = format!(
            "{} blocked by {}: {body}",
            blocked["title"], blocker["title"]
        );
        assert_eq!(actual, status, "{pair}");
        assert!(body.contains(message), "{pair}");
    }
    let id = a["id"].as_str().unwrap();
    let stored: Vec<Value> = request(
        &client,
        reqwest::Method::GET,
        format!("{base}/tasks/{id}/dependencies"),
    )
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    assert!(stored.is_empty(), "{stored:?}");
}
