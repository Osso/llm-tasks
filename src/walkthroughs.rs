//! An interactive description of a task: ordered steps, each with a picture whose
//! areas lead to other steps, and the user's answers to them.

use std::collections::HashSet;

use anyhow::{Result, ensure};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use crate::db::{Database, Invalid, NotFound, now_iso, record_event};

#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum StepKind {
    /// Taken from the running product.
    Picture,
    /// Shows what is planned.
    Drawing,
    /// Nobody has shown this step yet; `note` says why.
    NotShown,
}

/// A part of the picture that can be pressed. Position and size are fractions of the picture.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Area {
    pub label: String,
    pub x: f64,
    pub y: f64,
    pub width: f64,
    pub height: f64,
    /// ID of the step that a press opens.
    pub to: String,
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Step {
    pub id: String,
    pub title: String,
    pub kind: StepKind,
    #[serde(default)]
    pub note: String,
    /// What the user is asked about this step.
    pub question: String,
    /// An image or video (MP4, WebM) attached to the same task; absent only for `not_shown`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attachment_id: Option<i64>,
    #[serde(default)]
    pub areas: Vec<Area>,
}

#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    Right,
    Change,
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct NewAnswer {
    pub step_id: String,
    pub verdict: Verdict,
    #[serde(default)]
    pub note: String,
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct StepAnswer {
    pub id: i64,
    /// The step as it was when the user answered.
    pub step: Step,
    pub verdict: Verdict,
    pub note: String,
    pub actor: String,
    pub created_at: String,
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct Walkthrough {
    pub task_id: String,
    pub steps: Vec<Step>,
    pub actor: String,
    pub updated_at: String,
    /// Oldest first.
    pub answers: Vec<StepAnswer>,
}

fn invalid(message: impl Into<String>) -> anyhow::Error {
    Invalid(message.into()).into()
}

fn validate_area(step: &Step, area: &Area, ids: &HashSet<&str>) -> Result<()> {
    let inside = |start: f64, size: f64| start >= 0.0 && size > 0.0 && start + size <= 1.0;
    ensure!(
        !area.label.trim().is_empty(),
        invalid(format!("step {:?}: an area needs a label", step.id))
    );
    ensure!(
        inside(area.x, area.width) && inside(area.y, area.height),
        invalid(format!("area {:?} is outside the picture", area.label))
    );
    ensure!(
        ids.contains(area.to.as_str()),
        invalid(format!(
            "area {:?} leads to unknown step {:?}",
            area.label, area.to
        ))
    );
    Ok(())
}

fn validate_step(step: &Step, ids: &HashSet<&str>) -> Result<()> {
    ensure!(
        [&step.id, &step.title, &step.question]
            .iter()
            .all(|text| !text.trim().is_empty()),
        invalid("a step needs an id, a title and a question")
    );
    let shown = step.kind != StepKind::NotShown;
    ensure!(
        shown == step.attachment_id.is_some(),
        invalid(format!(
            "step {:?}: picture and drawing need attachment_id, not_shown has none",
            step.id
        ))
    );
    ensure!(
        shown || (step.areas.is_empty() && !step.note.trim().is_empty()),
        invalid(format!(
            "step {:?}: not_shown needs a note and has no areas",
            step.id
        ))
    );
    step.areas
        .iter()
        .try_for_each(|area| validate_area(step, area, ids))
}

fn validate_steps(steps: &[Step]) -> Result<()> {
    ensure!(!steps.is_empty(), invalid("a walkthrough needs a step"));
    let ids: HashSet<&str> = steps.iter().map(|step| step.id.as_str()).collect();
    ensure!(
        ids.len() == steps.len(),
        invalid("step ids must be distinct")
    );
    steps.iter().try_for_each(|step| validate_step(step, &ids))
}

fn validate_pictures(conn: &Connection, task_id: &str, steps: &[Step]) -> Result<()> {
    let mut find = conn.prepare(
        "SELECT 1 FROM task_attachments WHERE id = ?1 AND task_id = ?2
         AND (mime_type LIKE 'image/%' OR mime_type IN ('video/mp4', 'video/webm'))",
    )?;
    for id in steps.iter().filter_map(|step| step.attachment_id) {
        ensure!(
            find.exists(params![id, task_id])?,
            invalid(format!(
                "attachment {id} is not an image, MP4 or WebM video on task {task_id}"
            ))
        );
    }
    Ok(())
}

fn read_answers(conn: &Connection, task_id: &str) -> Result<Vec<StepAnswer>> {
    let mut stmt = conn.prepare(
        "SELECT id, step, verdict, note, actor, created_at FROM walkthrough_answers
         WHERE task_id = ?1 ORDER BY id",
    )?;
    let mut rows = stmt.query([task_id])?;
    let mut answers = Vec::new();
    while let Some(row) = rows.next()? {
        answers.push(StepAnswer {
            id: row.get(0)?,
            step: serde_json::from_str(&row.get::<_, String>(1)?)?,
            verdict: serde_json::from_str(&row.get::<_, String>(2)?)?,
            note: row.get(3)?,
            actor: row.get(4)?,
            created_at: row.get(5)?,
        });
    }
    Ok(answers)
}

fn read_walkthrough(conn: &Connection, task_id: &str) -> Result<Walkthrough> {
    let (steps, actor, updated_at): (String, String, String) = conn
        .query_row(
            "SELECT steps, actor, updated_at FROM walkthroughs WHERE task_id = ?1",
            [task_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?
        .ok_or_else(|| NotFound(format!("task {task_id} has no walkthrough")))?;
    Ok(Walkthrough {
        task_id: task_id.to_owned(),
        steps: serde_json::from_str(&steps)?,
        actor,
        updated_at,
        answers: read_answers(conn, task_id)?,
    })
}

impl Database {
    /// Replaces all steps; answers stay, each with the step it was given for.
    pub async fn set_walkthrough(
        &self,
        task_id: &str,
        steps: Vec<Step>,
        actor: &str,
    ) -> Result<Walkthrough> {
        validate_steps(&steps)?;
        self.get_task(task_id).await?;
        let (task_id, actor) = (task_id.to_owned(), actor.to_owned());
        let conn = self.conn.clone();
        tokio::task::spawn_blocking(move || {
            let mut c = conn.lock().unwrap();
            let tx = c.transaction()?;
            validate_pictures(&tx, &task_id, &steps)?;
            tx.execute(
                "INSERT INTO walkthroughs (task_id, steps, actor, updated_at) VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT (task_id) DO UPDATE SET steps = ?2, actor = ?3, updated_at = ?4",
                params![task_id, serde_json::to_string(&steps)?, actor, now_iso()],
            )?;
            let count = steps.len().to_string();
            record_event(&tx, &task_id, &actor, "walkthrough", Some("steps"), None, Some(&count))?;
            let saved = read_walkthrough(&tx, &task_id)?;
            tx.commit()?;
            Ok(saved)
        })
        .await?
    }

    pub async fn get_walkthrough(&self, task_id: &str) -> Result<Walkthrough> {
        let conn = self.conn.clone();
        let task_id = task_id.to_owned();
        tokio::task::spawn_blocking(move || read_walkthrough(&conn.lock().unwrap(), &task_id))
            .await?
    }

    /// Stores the user's answer to one step. A client can repeat it after a lost response: an equal newest answer is not added again.
    /// Its event carries the words, so a watcher needs no second request.
    pub async fn answer_step(
        &self,
        task_id: &str,
        answer: NewAnswer,
        actor: &str,
    ) -> Result<Walkthrough> {
        ensure!(
            answer.verdict == Verdict::Right || !answer.note.trim().is_empty(),
            invalid("say in the note what to change")
        );
        let (task_id, actor) = (task_id.to_owned(), actor.to_owned());
        let conn = self.conn.clone();
        tokio::task::spawn_blocking(move || {
            let mut c = conn.lock().unwrap();
            let tx = c.transaction()?;
            let current = read_walkthrough(&tx, &task_id)?;
            let step = current
                .steps
                .iter()
                .find(|step| step.id == answer.step_id)
                .cloned()
                .ok_or_else(|| NotFound(format!("no step {:?} on {task_id}", answer.step_id)))?;
            let newest = current.answers.iter().rfind(|old| old.step.id == step.id);
            if newest.is_some_and(|old| {
                old.step == step && old.verdict == answer.verdict && old.note == answer.note
            }) {
                return Ok(current);
            }
            tx.execute(
                "INSERT INTO walkthrough_answers (task_id, step, verdict, note, actor, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    task_id,
                    serde_json::to_string(&step)?,
                    serde_json::to_string(&answer.verdict)?,
                    answer.note,
                    actor,
                    now_iso()
                ],
            )?;
            let words = match answer.verdict {
                Verdict::Right => format!("right: {}", answer.note),
                Verdict::Change => format!("change: {}", answer.note),
            };
            record_event(
                &tx,
                &task_id,
                &actor,
                "step_answered",
                Some(&step.id),
                None,
                Some(&words),
            )?;
            let saved = read_walkthrough(&tx, &task_id)?;
            tx.commit()?;
            Ok(saved)
        })
        .await?
    }
}
