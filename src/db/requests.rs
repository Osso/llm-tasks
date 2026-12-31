use super::{Database, Invalid, NotFound, now_iso, validate_project};
use anyhow::{Result, ensure};
use rusqlite::{Connection, TransactionBehavior, params};
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::HashSet;

#[derive(Serialize)]
pub(crate) struct OriginalRequest {
    id: String,
    project: String,
    title: String,
    description: String,
    fulfillment: String,
    evidence: String,
    task_ids: Vec<String>,
    /// The linked tasks that have a walkthrough.
    walkthroughs: Vec<String>,
    /// When the user first asked for a walkthrough.
    walkthrough_asked_at: Option<String>,
}

#[derive(Deserialize)]
pub(crate) struct NewRequest {
    project: String,
    title: String,
    description: String,
    #[serde(flatten)]
    review: RequestPatch,
}

// An omitted field keeps its value; explicit null is not a valid replacement.
fn present<'de, T: Deserialize<'de>, D: Deserializer<'de>>(d: D) -> Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RequestPatch {
    /// The session's own summary, so it can be corrected; the user's words cannot.
    #[serde(default, deserialize_with = "present")]
    title: Option<String>,
    #[serde(default, deserialize_with = "present")]
    project: Option<String>,
    #[serde(default, deserialize_with = "present")]
    fulfillment: Option<String>,
    #[serde(default, deserialize_with = "present")]
    evidence: Option<String>,
    #[serde(default, deserialize_with = "present")]
    task_ids: Option<Vec<String>>,
    /// Later words of the user, added below the stored ones, which never change.
    #[serde(default, deserialize_with = "present")]
    add_words: Option<String>,
}

impl Database {
    pub(crate) async fn list_requests(
        &self,
        project: Option<String>,
    ) -> Result<Vec<OriginalRequest>> {
        let conn = self.conn.clone();
        tokio::task::spawn_blocking(move || {
            query_requests(&conn.lock().unwrap(), None, project.as_deref())
        })
        .await?
    }

    pub(crate) async fn create_request(&self, body: NewRequest) -> Result<OriginalRequest> {
        validate_project(&body.project)?;
        validate_title(&body.title)?;
        ensure!(
            !body.description.trim().is_empty(),
            Invalid("description is required".into())
        );
        let id = format!("req-{:032x}", rand::random::<u128>());
        self.write_request(
            id,
            Some((body.project, body.title, body.description)),
            body.review,
        )
        .await
    }

    pub(crate) async fn update_request(
        &self,
        id: String,
        patch: RequestPatch,
    ) -> Result<OriginalRequest> {
        ensure!(
            patch.title.is_some()
                || patch.project.is_some()
                || patch.fulfillment.is_some()
                || patch.evidence.is_some()
                || patch.task_ids.is_some()
                || patch.add_words.is_some(),
            Invalid("empty request patch".into())
        );
        self.write_request(id, None, patch).await
    }

    /// Safe to repeat: the first ask stays.
    pub(crate) async fn ask_for_walkthrough(&self, id: String) -> Result<OriginalRequest> {
        let conn = self.conn.clone();
        tokio::task::spawn_blocking(move || {
            let c = conn.lock().unwrap();
            c.execute(
                "INSERT INTO walkthrough_asks (request_id, asked_at)
                 SELECT id, ?2 FROM requests WHERE id = ?1
                 ON CONFLICT (request_id) DO NOTHING",
                params![id, now_iso()],
            )?;
            query_requests(&c, Some(&id), None)?
                .pop()
                .ok_or_else(|| NotFound(format!("request {id} not found")).into())
        })
        .await?
    }

    async fn write_request(
        &self,
        id: String,
        original: Option<(String, String, String)>,
        patch: RequestPatch,
    ) -> Result<OriginalRequest> {
        if let Some(title) = &patch.title {
            validate_title(title)?;
        }
        if let Some(project) = &patch.project {
            validate_project(project)?;
        }
        if let Some(value) = patch.fulfillment.as_deref() {
            ensure!(
                matches!(
                    value,
                    "not_checked" | "partial" | "fulfilled" | "missing" | "dropped"
                ),
                Invalid(format!("invalid fulfillment: {value}"))
            );
        }
        if let Some(words) = &patch.add_words {
            ensure!(
                !words.trim().is_empty(),
                Invalid("add_words is empty".into())
            );
        }
        let conn = self.conn.clone();
        tokio::task::spawn_blocking(move || {
            let mut c = conn.lock().unwrap();
            let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
            if let Some((project, title, description)) = original {
                tx.execute(
                    "INSERT INTO requests (id, project, title, description)
                     VALUES (?1, ?2, ?3, ?4)",
                    params![id, project, title, description],
                )?;
            }
            let changed = tx.execute(
                "UPDATE requests SET fulfillment = COALESCE(?2, fulfillment),
                 evidence = COALESCE(?3, evidence), project = COALESCE(?4, project),
                 description = description || COALESCE(char(10, 10) || ?5, ''),
                 title = COALESCE(?6, title) WHERE id = ?1",
                params![
                    id,
                    patch.fulfillment,
                    patch.evidence,
                    patch.project,
                    patch.add_words,
                    patch.title
                ],
            )?;
            ensure!(changed == 1, NotFound(format!("request {id} not found")));
            if let Some(ids) = patch.task_ids {
                replace_links(&tx, &id, &ids)?;
            }
            let record = query_requests(&tx, Some(&id), None)?
                .pop()
                .ok_or_else(|| anyhow::anyhow!("cannot read saved request {id}"))?;
            tx.commit()?;
            Ok(record)
        })
        .await?
    }
}

fn validate_title(title: &str) -> Result<()> {
    ensure!(
        !title.trim().is_empty(),
        Invalid("title is required".into())
    );
    Ok(())
}

fn replace_links(conn: &Connection, request_id: &str, ids: &[String]) -> Result<()> {
    conn.execute(
        "DELETE FROM request_tasks WHERE request_id = ?1",
        [request_id],
    )?;
    let mut insert = conn.prepare(
        "INSERT INTO request_tasks (request_id, task_id, position)
         SELECT ?1, id, ?3 FROM tasks WHERE id = ?2",
    )?;
    let mut seen = HashSet::new();
    for (position, id) in (0_i64..).zip(ids) {
        ensure!(seen.insert(id), Invalid(format!("duplicate task: {id}")));
        let linked = insert.execute(params![request_id, id, position])?;
        ensure!(linked == 1, Invalid(format!("unknown task: {id}")));
    }
    Ok(())
}

fn query_requests(
    conn: &Connection,
    id: Option<&str>,
    project: Option<&str>,
) -> Result<Vec<OriginalRequest>> {
    let mut stmt = conn.prepare("SELECT r.id, r.project, r.title, r.description, r.fulfillment, r.evidence,
        (SELECT json_group_array(task_id ORDER BY position) FROM request_tasks WHERE request_id = r.id),
        (SELECT json_group_array(task_id ORDER BY position) FROM request_tasks JOIN walkthroughs USING (task_id) WHERE request_id = r.id),
        (SELECT asked_at FROM walkthrough_asks WHERE request_id = r.id)
        FROM requests r WHERE (?1 IS NULL OR r.id = ?1) AND (?2 IS NULL OR r.project = ?2) ORDER BY r.rowid")?;
    let mut rows = stmt.query(params![id, project])?;
    let mut records = Vec::new();
    while let Some(row) = rows.next()? {
        let links: String = row.get(6)?;
        let walkthroughs: String = row.get(7)?;
        records.push(OriginalRequest {
            id: row.get(0)?,
            project: row.get(1)?,
            title: row.get(2)?,
            description: row.get(3)?,
            fulfillment: row.get(4)?,
            evidence: row.get(5)?,
            task_ids: serde_json::from_str(&links)?,
            walkthroughs: serde_json::from_str(&walkthroughs)?,
            walkthrough_asked_at: row.get(8)?,
        });
    }
    Ok(records)
}
