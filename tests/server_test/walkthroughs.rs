use super::requests::api;
use super::*;
use reqwest::Method;

async fn attach(client: &reqwest::Client, base: &str, task: &str, name: &str, mime: &str) -> Value {
    let url = format!("{base}/tasks/{task}/attachments?name={name}");
    let response = request(client, Method::POST, url)
        .header("Content-Type", mime)
        .body("bytes")
        .send()
        .await
        .unwrap();
    let saved: Value = response.error_for_status().unwrap().json().await.unwrap();
    saved["id"].clone()
}

fn steps(picture: &Value) -> Value {
    json!([
        {"id":"menu", "title":"Mode menu", "kind":"picture", "note":"Two modes", "question":"Right?",
         "attachment_id":picture,
         "areas":[{"label":"Survival", "x":0.3, "y":0.4, "width":0.2, "height":0.5, "to":"survival"}]},
        {"id":"survival", "title":"Survival", "kind":"not_shown", "note":"No picture yet", "question":"Right?", "areas":[]}
    ])
}

#[tokio::test]
async fn walkthrough_keeps_answers_with_the_step_the_user_saw() {
    let (base, client, _dir) = start_server().await;
    let task = create(&client, &base, "Game mode").await;
    let id = task["id"].as_str().unwrap();
    let picture = attach(&client, &base, id, "menu.png", "image/png").await;
    let url = format!("{base}/tasks/{id}/walkthrough");
    let requests = format!("{base}/requests");
    let request =
        json!({"project":"test", "title":"Mode", "description":"my words", "task_ids":[id]});
    let request = api(&client, Method::POST, &requests, request, 201).await;
    assert_eq!(request["walkthroughs"], json!([]));
    api(&client, Method::GET, &url, Value::Null, 404).await;

    let shown = steps(&picture);
    let saved = api(&client, Method::PUT, &url, shown.clone(), 200).await;
    assert_eq!(saved["steps"], shown);
    assert_eq!(saved["answers"], json!([]));
    let listed = api(&client, Method::GET, &requests, Value::Null, 200).await;
    assert_eq!(listed[0]["walkthroughs"], json!([id]));

    let answers = format!("{url}/answers");
    let change =
        json!({"step_id":"menu", "verdict":"change", "note":"Show the number of characters"});
    let first = api(&client, Method::POST, &answers, change.clone(), 201).await;
    let repeated = api(&client, Method::POST, &answers, change, 201).await;
    assert_eq!(repeated, first);
    let right = json!({"step_id":"survival", "verdict":"right"});
    api(&client, Method::POST, &answers, right, 201).await;

    let mut redrawn = shown.clone();
    redrawn[0]["title"] = json!("Mode menu with numbers");
    api(&client, Method::PUT, &url, redrawn.clone(), 200).await;
    let read = api(&client, Method::GET, &url, Value::Null, 200).await;
    assert_eq!(read["steps"], redrawn);
    let given: Vec<_> = read["answers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|a| (a["step"].clone(), a["verdict"].clone(), a["note"].clone()))
        .collect();
    assert_eq!(
        given,
        [
            (
                shown[0].clone(),
                json!("change"),
                json!("Show the number of characters")
            ),
            (shown[1].clone(), json!("right"), json!("")),
        ]
    );

    let events = api(
        &client,
        Method::GET,
        &format!("{base}/events"),
        Value::Null,
        200,
    )
    .await;
    let words: Vec<_> = events
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["action"] == "step_answered")
        .map(|e| (e["field"].clone(), e["new_value"].clone()))
        .collect();
    assert_eq!(
        words,
        [
            (
                json!("menu"),
                json!("change: Show the number of characters")
            ),
            (json!("survival"), json!("right: ")),
        ]
    );
}

#[tokio::test]
async fn repeated_ask_for_a_walkthrough_keeps_the_first_time() {
    let (base, client, dir) = start_server().await;
    let requests = format!("{base}/requests");
    let request = json!({"project":"test", "title":"Mode", "description":"my words"});
    let request = api(&client, Method::POST, &requests, request, 201).await;
    let ask = format!(
        "{requests}/{}/walkthrough/ask",
        request["id"].as_str().unwrap()
    );
    api(&client, Method::POST, &ask, Value::Null, 200).await;
    let conn = rusqlite::Connection::open(dir.path().join("tasks.db")).unwrap();
    let earlier = "2026-01-02T03:04:05Z";
    conn.execute("UPDATE walkthrough_asks SET asked_at = ?1", [earlier])
        .unwrap();

    let repeated = api(&client, Method::POST, &ask, Value::Null, 200).await;
    assert_eq!(repeated["walkthrough_asked_at"], earlier);
    let listed = api(&client, Method::GET, &requests, Value::Null, 200).await;
    assert_eq!(listed[0], repeated);

    let unknown = format!("{requests}/req-0/walkthrough/ask");
    api(&client, Method::POST, &unknown, Value::Null, 404).await;
}

#[tokio::test]
async fn a_step_shows_an_mp4_or_webm_video() {
    let (base, client, _dir) = start_server().await;
    let task = create(&client, &base, "Companion paths").await;
    let id = task["id"].as_str().unwrap();
    let url = format!("{base}/tasks/{id}/walkthrough");
    for (name, mime) in [("run.mp4", "video/mp4"), ("run.webm", "video/webm")] {
        let shown = steps(&attach(&client, &base, id, name, mime).await);
        let saved = api(&client, Method::PUT, &url, shown.clone(), 200).await;
        assert_eq!(saved["steps"], shown);
    }
    let unplayable = steps(&attach(&client, &base, id, "run.avi", "video/x-msvideo").await);
    api(&client, Method::PUT, &url, unplayable, 400).await;
}

#[tokio::test]
async fn reject_walkthroughs_and_answers_that_cannot_be_shown() {
    let (base, client, _dir) = start_server().await;
    let task = create(&client, &base, "Game mode").await;
    let id = task["id"].as_str().unwrap();
    let other = create(&client, &base, "Other").await;
    let picture = attach(&client, &base, id, "menu.png", "image/png").await;
    let text = attach(&client, &base, id, "log.txt", "text/plain").await;
    let foreign = attach(
        &client,
        &base,
        other["id"].as_str().unwrap(),
        "x.png",
        "image/png",
    )
    .await;
    let url = format!("{base}/tasks/{id}/walkthrough");
    let good = steps(&picture);
    for (pointer, value) in [
        ("/0/attachment_id", text),
        ("/0/attachment_id", foreign),
        ("/0/attachment_id", Value::Null),
        ("/0/areas/0/to", json!("nowhere")),
        ("/0/areas/0/width", json!(0.8)),
        ("/0/question", json!(" ")),
        ("/1/id", json!("menu")),
        ("/1/note", json!("")),
    ] {
        let mut body = good.clone();
        *body.pointer_mut(pointer).unwrap() = value;
        api(&client, Method::PUT, &url, body, 400).await;
    }
    api(&client, Method::PUT, &url, json!([]), 400).await;
    api(&client, Method::GET, &url, Value::Null, 404).await;

    api(&client, Method::PUT, &url, good, 200).await;
    let answers = format!("{url}/answers");
    let silent = json!({"step_id":"menu", "verdict":"change", "note":" "});
    api(&client, Method::POST, &answers, silent, 400).await;
    let unknown = json!({"step_id":"nowhere", "verdict":"right"});
    api(&client, Method::POST, &answers, unknown, 404).await;
    let read = api(&client, Method::GET, &url, Value::Null, 200).await;
    assert_eq!(read["answers"], json!([]));
}
