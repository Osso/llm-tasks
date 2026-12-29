use super::*;

const TASK_ID_ATTEMPTS: usize = 10;

impl Database {
    pub async fn open(path: &std::path::Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let path = path.to_path_buf();
        let conn = tokio::task::spawn_blocking(move || -> Result<Connection> {
            let conn = Connection::open(&path)?;
            conn.pragma_update(None, "journal_mode", "wal")?;
            conn.pragma_update(None, "busy_timeout", 5000)?;
            create_schema(&conn)?;
            Ok(conn)
        })
        .await??;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    pub async fn create_task(
        &self,
        project: &str,
        title: &str,
        desc: Option<&str>,
        priority: u8,
        actor: &str,
    ) -> Result<Task> {
        self.create_task_with_branch(project, title, desc, priority, actor, None)
            .await
    }

    pub async fn create_task_with_branch(
        &self,
        project: &str,
        title: &str,
        desc: Option<&str>,
        priority: u8,
        actor: &str,
        target_branch: Option<&str>,
    ) -> Result<Task> {
        validate_project(project)?;
        let now = now_iso();
        let project = project.to_string();
        let conn = self.conn.clone();
        let title = title.to_string();
        let desc = desc.map(|s| s.to_string());
        let actor = actor.to_string();
        let target_branch = target_branch.map(|s| s.to_string());
        let id = tokio::task::spawn_blocking(move || -> Result<String> {
            let mut c = conn.lock().unwrap();
            let tx = c.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            let id = insert_with_free_id(|id| {
                tx.execute(
                    "INSERT INTO tasks (id, title, description, status, priority, assignee, target_branch, created_at, updated_at, project) VALUES (?1, ?2, ?3, 'pending', ?4, NULL, ?5, ?6, ?6, ?7) ON CONFLICT(id) DO NOTHING",
                    params![id, &title, desc.as_deref().unwrap_or(""), priority, target_branch.as_deref(), &now, &project],
                )
            })?;
            record_event(&tx, &id, &actor, "created", None, None, None)?;
            tx.commit()?;
            Ok(id)
        })
        .await??;
        self.get_task(&id).await
    }

    pub async fn get_task(&self, id: &str) -> Result<Task> {
        let conn = self.conn.clone();
        let id = id.to_string();
        tokio::task::spawn_blocking(move || {
            let c = conn.lock().unwrap();
            let mut stmt = c.prepare(&format!("SELECT {TASK_COLUMNS} FROM tasks WHERE id = ?1"))?;
            let mut rows = stmt.query(params![&id])?;
            match rows.next()? {
                Some(row) => Ok(row_to_task(row)),
                None => Err(NotFound(format!("Task not found: {}", id)).into()),
            }
        })
        .await?
    }

    pub async fn list_tasks(
        &self,
        status: Option<&str>,
        assignee: Option<&str>,
        project: Option<&str>,
    ) -> Result<Vec<Task>> {
        let (sql, param_values) = build_list_query(status, assignee, project);
        let conn = self.conn.clone();
        tokio::task::spawn_blocking(move || {
            let c = conn.lock().unwrap();
            let params: Vec<&dyn rusqlite::types::ToSql> = param_values
                .iter()
                .map(|s| s as &dyn rusqlite::types::ToSql)
                .collect();
            let mut stmt = c.prepare(&sql)?;
            let mut rows = stmt.query(params.as_slice())?;
            collect_tasks(&mut rows)
        })
        .await?
    }

    pub async fn ready_tasks(&self) -> Result<Vec<Task>> {
        let conn = self.conn.clone();
        tokio::task::spawn_blocking(move || {
            let c = conn.lock().unwrap();
            let sql = format!(
                "SELECT t.id, t.title, t.description, t.status, t.priority, t.assignee, t.target_branch, t.created_at, t.updated_at, t.due_at, t.delivered_at, t.project FROM tasks t WHERE {READY_PREDICATE} ORDER BY t.priority DESC, t.created_at ASC, t.id ASC"
            );
            let mut stmt = c.prepare(&sql)?;
            let mut rows = stmt.query(params![now_iso()])?;
            collect_tasks(&mut rows)
        })
        .await?
    }

    /// Claim in one conditional UPDATE inside a transaction, so concurrent
    /// claimers (in-process or separate processes on the same file) get exactly
    /// one winner; the losers see `Conflict`.
    /// Claim a task that belongs to `project`. A task from another project is
    /// rejected, so claimers can never take work that is not theirs.
    pub async fn claim_task(&self, id: &str, project: &str, actor: &str) -> Result<()> {
        let now = now_iso();
        let conn = self.conn.clone();
        let id = id.to_string();
        let project = project.to_string();
        let actor = actor.to_string();
        tokio::task::spawn_blocking(move || -> Result<()> {
            let mut c = conn.lock().unwrap();
            let tx = c.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            let (status, assignee) = claimable_task(&tx, &id, &project)?;
            let claimed = tx.execute(CLAIM_UPDATE, params![&actor, &now, &id])?;
            if claimed == 0 {
                let reason = match assignee {
                    Some(owner) => format!("already assigned to {}", owner),
                    None => format!("status is {}", status),
                };
                return Err(Conflict(format!("Cannot claim task {}: {}", id, reason)).into());
            }
            record_claim_events(&tx, &id, &actor, &status)?;
            tx.commit()?;
            Ok(())
        })
        .await??;
        Ok(())
    }

    /// Claim the best ready task in `project` (highest priority, then oldest)
    /// in one immediate transaction, so concurrent callers never receive the
    /// same task.
    pub async fn claim_next(&self, project: &str, actor: &str) -> Result<Option<Task>> {
        let now = now_iso();
        let conn = self.conn.clone();
        let actor = actor.to_string();
        let project = project.to_string();
        tokio::task::spawn_blocking(move || -> Result<Option<Task>> {
            let mut c = conn.lock().unwrap();
            let tx = c.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            let sql = format!(
                "SELECT t.id, t.status FROM tasks t WHERE {READY_PREDICATE} AND t.project = ?2 ORDER BY t.priority DESC, t.created_at ASC, t.id ASC LIMIT 1"
            );
            let next: Option<(String, String)> = tx
                .query_row(&sql, params![&now, &project], |row| {
                    Ok((row.get(0)?, row.get(1)?))
                })
                .optional()?;
            let Some((id, status)) = next else {
                return Ok(None);
            };
            let claimed = tx.execute(CLAIM_UPDATE, params![&actor, &now, &id])?;
            anyhow::ensure!(claimed == 1, "ready task {id} changed while claiming");
            record_claim_events(&tx, &id, &actor, &status)?;
            let task = tx.query_row(
                &format!("SELECT {TASK_COLUMNS} FROM tasks WHERE id = ?1"),
                params![&id],
                |row| Ok(row_to_task(row)),
            )?;
            tx.commit()?;
            Ok(Some(task))
        })
        .await?
    }

    pub async fn update_task(&self, id: &str, updates: TaskUpdates<'_>, actor: &str) -> Result<()> {
        if let Some(project) = updates.project {
            validate_project(project)?;
        }
        let due_at = match updates.due_at {
            Some(value) if !value.is_empty() => Some(normalize_due_at(value)?),
            other => other.map(str::to_owned),
        };
        let task = self.get_task(id).await?;
        let changes = field_changes(&task, &updates, due_at);
        let resets_delivery = updates.status == Some("pending")
            || changes
                .iter()
                .any(|change| change.field == "due_at" && change.is_change());
        let now = now_iso();
        let conn = self.conn.clone();
        let id = id.to_string();
        let actor = actor.to_string();
        tokio::task::spawn_blocking(move || -> Result<()> {
            let c = conn.lock().unwrap();
            for change in &changes {
                apply_field_update(&c, &id, &actor, &now, change)?;
            }
            if resets_delivery {
                c.execute(
                    "UPDATE tasks SET delivered_at = NULL WHERE id = ?1",
                    params![&id],
                )?;
            }
            Ok(())
        })
        .await?
    }

    /// Open tasks whose due time has passed and whose current due time is not yet delivered.
    pub async fn due_tasks(&self, now: &str) -> Result<Vec<Task>> {
        let conn = self.conn.clone();
        let now = now.to_string();
        tokio::task::spawn_blocking(move || {
            let c = conn.lock().unwrap();
            let sql = format!(
                "SELECT {TASK_COLUMNS} FROM tasks WHERE status NOT IN {CLOSED_STATUSES} AND due_at IS NOT NULL AND due_at <= ?1 AND delivered_at IS NULL ORDER BY due_at, id"
            );
            let mut stmt = c.prepare(&sql)?;
            let mut rows = stmt.query(params![&now])?;
            collect_tasks(&mut rows)
        })
        .await?
    }

    /// Acknowledge delivery of the task's due time `due_at`. Conflict when the task
    /// was rescheduled, closed or already delivered since the caller read it.
    pub async fn mark_delivered(&self, id: &str, due_at: &str, actor: &str) -> Result<()> {
        self.get_task(id).await?;
        let now = now_iso();
        let conn = self.conn.clone();
        let id = id.to_string();
        let due_at = due_at.to_string();
        let actor = actor.to_string();
        tokio::task::spawn_blocking(move || -> Result<()> {
            let c = conn.lock().unwrap();
            let sql = format!(
                "UPDATE tasks SET delivered_at = ?1 WHERE id = ?2 AND due_at = ?3 AND delivered_at IS NULL AND status NOT IN {CLOSED_STATUSES}"
            );
            if c.execute(&sql, params![&now, &id, &due_at])? == 0 {
                return Err(Conflict(format!(
                    "Task {id} has no undelivered due time {due_at}"
                ))
                .into());
            }
            record_event(&c, &id, &actor, "delivered", Some("due_at"), None, Some(&due_at))
        })
        .await?
    }

    /// Set assignee to NULL (not empty string).
    pub async fn clear_assignee(&self, id: &str, actor: &str) -> Result<()> {
        let now = now_iso();
        let conn = self.conn.clone();
        let id = id.to_string();
        let actor = actor.to_string();
        tokio::task::spawn_blocking(move || -> Result<()> {
            let c = conn.lock().unwrap();
            c.execute(
                "UPDATE tasks SET assignee = NULL, updated_at = ?1 WHERE id = ?2",
                params![&now, &id],
            )?;
            record_event(&c, &id, &actor, "updated", Some("assignee"), None, None)?;
            Ok(())
        })
        .await??;
        Ok(())
    }
}

fn claimable_task(conn: &Connection, id: &str, project: &str) -> Result<(String, Option<String>)> {
    let previous: Option<(String, Option<String>, String)> = conn
        .query_row(
            "SELECT status, assignee, project FROM tasks WHERE id = ?1",
            params![id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    let Some((status, assignee, task_project)) = previous else {
        return Err(NotFound(format!("Task not found: {}", id)).into());
    };
    if task_project != project {
        return Err(Invalid(format!(
            "Task {id} belongs to project {task_project}, not {project}"
        ))
        .into());
    }
    Ok((status, assignee))
}

/// Calls `insert` with new task IDs until it stores a row; a taken ID stores none.
fn insert_with_free_id(insert: impl Fn(&str) -> rusqlite::Result<usize>) -> Result<String> {
    for _ in 0..TASK_ID_ATTEMPTS {
        let id = id::generate();
        if insert(&id)? == 1 {
            return Ok(id);
        }
    }
    anyhow::bail!("no free task ID after {TASK_ID_ATTEMPTS} attempts")
}
