use super::*;
use reqwest::Method;

fn original() -> Value {
    json!({"project":"test", "title":"Export", "description":"  Keep my words.\nExactly!  "})
}

pub(super) async fn api(
    client: &reqwest::Client,
    method: Method,
    url: &str,
    body: Value,
    status: u16,
) -> Value {
    let mut req = request(client, method, url.to_string());
    if !body.is_null() {
        req = req.json(&body);
    }
    let response = req.send().await.unwrap();
    let actual = response.status();
    let text = response.text().await.unwrap();
    assert_eq!(actual, status, "{text}");
    if actual.is_success() {
        serde_json::from_str(&text).unwrap()
    } else {
        Value::Null
    }
}

#[tokio::test]
async fn original_words_and_review_survive_reopen_outside_ready_queue() {
    let (base, client, dir) = start_server().await;
    let url = format!("{base}/requests");
    let mut record = api(&client, Method::POST, &url, original(), 201).await;
    let id = record["id"].as_str().unwrap();
    assert!(!id.is_empty());
    let item = format!("{url}/{id}");
    assert_eq!(
        record,
        json!({"id":id,"project":"test","title":"Export","description":original()["description"],"fulfillment":"not_checked","evidence":"","task_ids":[],"walkthroughs":[],"walkthrough_asked_at":null})
    );
    assert_eq!(
        api(
            &client,
            Method::GET,
            &format!("{base}/tasks/ready"),
            Value::Null,
            200
        )
        .await,
        json!([])
    );
    for status in ["missing", "partial", "fulfilled", "dropped", "not_checked"] {
        record["fulfillment"] = json!(status);
        assert_eq!(
            api(
                &client,
                Method::PATCH,
                &item,
                json!({"fulfillment":status}),
                200
            )
            .await,
            record
        );
    }
    record["evidence"] = json!("Checked export");
    assert_eq!(
        api(
            &client,
            Method::PATCH,
            &item,
            json!({"evidence":"Checked export"}),
            200
        )
        .await,
        record
    );
    record["project"] = json!("moved");
    assert_eq!(
        api(
            &client,
            Method::PATCH,
            &item,
            json!({"project":"moved"}),
            200
        )
        .await,
        record
    );
    let db = Database::open(&dir.path().join("tasks.db")).await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dashboard = format!("http://{}/requests", listener.local_addr().unwrap());
    tokio::spawn(async move {
        axum::serve(listener, server::ui_router(db, None))
            .await
            .unwrap()
    });
    let records: Value = client
        .get(dashboard)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(records, json!([record]));
}

#[tokio::test]
async fn shared_task_evidence_and_atomic_link_replacement() {
    let (base, client, _dir) = start_server().await;
    let url = format!("{base}/requests");
    let task = create(&client, &base, "Implement").await;
    let other = create(&client, &base, "Check").await;
    let id = task["id"].as_str().unwrap();
    let attachments = format!("{base}/tasks/{id}/attachments");
    let proof: Value = request(
        &client,
        Method::POST,
        format!("{attachments}?name=proof.txt"),
    )
    .body("verified")
    .send()
    .await
    .unwrap()
    .error_for_status()
    .unwrap()
    .json()
    .await
    .unwrap();
    let mut body = original();
    body["task_ids"] = json!([other["id"], id]);
    body["evidence"] = json!("proof.txt");
    body["fulfillment"] = json!("partial");
    let first = api(&client, Method::POST, &url, body.clone(), 201).await;
    body["id"] = first["id"].clone();
    body["walkthroughs"] = json!([]);
    body["walkthrough_asked_at"] = Value::Null;
    assert_eq!(first, body);
    let mut second = api(&client, Method::POST, &url, original(), 201).await;
    let item = format!("{url}/{}", second["id"].as_str().unwrap());
    second["task_ids"] = json!([id]);
    assert_eq!(
        api(&client, Method::PATCH, &item, json!({"task_ids":[id]}), 200).await,
        second
    );
    for links in [json!([id, id]), json!([other["id"], "unknown"])] {
        api(
            &client,
            Method::PATCH,
            &item,
            json!({"task_ids":links,"evidence":"invalid"}),
            400,
        )
        .await;
    }
    assert_eq!(
        api(&client, Method::GET, &url, Value::Null, 200).await,
        json!([first, second])
    );
    second["task_ids"] = json!([]);
    assert_eq!(
        api(&client, Method::PATCH, &item, json!({"task_ids":[]}), 200).await,
        second
    );
    assert_eq!(
        api(&client, Method::GET, &attachments, Value::Null, 200).await,
        json!([proof])
    );
}

#[tokio::test]
async fn reject_invalid_requests_and_immutable_edits() {
    let (base, client, _dir) = start_server().await;
    let url = format!("{base}/requests");
    for (key, value) in [
        ("project", json!("Bad Project")),
        ("title", json!(" ")),
        ("description", json!("\n")),
        ("task_ids", json!(["unknown"])),
    ] {
        let mut body = original();
        body[key] = value;
        api(&client, Method::POST, &url, body, 400).await;
    }
    assert_eq!(
        api(&client, Method::GET, &url, Value::Null, 200).await,
        json!([])
    );
    api(
        &client,
        Method::PATCH,
        &format!("{url}/unknown"),
        json!({"evidence":"proof"}),
        404,
    )
    .await;
    let record = api(&client, Method::POST, &url, original(), 201).await;
    let item = format!("{url}/{}", record["id"].as_str().unwrap());
    for patch in [
        json!({}),
        json!({"fulfillment":"done"}),
        json!({"project":"Bad Project"}),
        json!({"add_words":" "}),
        json!({"title":" "}),
    ] {
        api(&client, Method::PATCH, &item, patch, 400).await;
    }
    for patch in [
        json!({"description":"rewrite"}),
        json!({"task_ids":null}),
        json!({"evidence":false}),
    ] {
        api(&client, Method::PATCH, &item, patch, 422).await;
    }
    assert_eq!(
        api(&client, Method::GET, &url, Value::Null, 200).await,
        json!([record])
    );
}

#[tokio::test]
async fn later_words_are_added_below_the_original_words() {
    let (base, client, _dir) = start_server().await;
    let url = format!("{base}/requests");
    let mut record = api(&client, Method::POST, &url, original(), 201).await;
    let item = format!("{url}/{}", record["id"].as_str().unwrap());
    record["description"] = json!("  Keep my words.\nExactly!  \n\n2026-12-29: also as PDF");
    let patch = json!({"add_words":"2026-12-29: also as PDF"});
    assert_eq!(api(&client, Method::PATCH, &item, patch, 200).await, record);
    assert_eq!(
        api(&client, Method::GET, &url, Value::Null, 200).await,
        json!([record])
    );
}

#[tokio::test]
async fn a_wrong_title_can_be_corrected() {
    let (base, client, _dir) = start_server().await;
    let url = format!("{base}/requests");
    let mut record = api(&client, Method::POST, &url, original(), 201).await;
    let item = format!("{url}/{}", record["id"].as_str().unwrap());
    record["title"] = json!("Correct title");
    let patch = json!({"title":"Correct title"});
    assert_eq!(api(&client, Method::PATCH, &item, patch, 200).await, record);
    assert_eq!(
        api(&client, Method::GET, &url, Value::Null, 200).await,
        json!([record])
    );
}

#[tokio::test]
async fn the_project_filter_lists_only_that_project() {
    let (base, client, _dir) = start_server().await;
    let url = format!("{base}/requests");
    let first = api(&client, Method::POST, &url, original(), 201).await;
    let mut body = original();
    body["project"] = json!("other");
    let second = api(&client, Method::POST, &url, body, 201).await;
    for (query, expected) in [
        ("", json!([first, second])),
        ("?project=test", json!([first])),
        ("?project=other", json!([second])),
        ("?project=tes", json!([])),
        ("?project=", json!([])),
    ] {
        let listed = api(
            &client,
            Method::GET,
            &format!("{url}{query}"),
            Value::Null,
            200,
        )
        .await;
        assert_eq!(listed, expected, "{query}");
    }
}
