//! SQLite WAL durable queue for submissions, batches, notifications, and deploys.
//! Schema is 100% backward-compatible with existing Python `.land/queue.db` files.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;

use crate::domain::{
    Batch, BatchMetricBucket, BatchStatus, Deploy, DeployStatus, LandError, NotifyState,
    PriorityTier, QueueMetrics, Result, Submission, SubmissionStatus, round3,
};
use crate::signal::head_chars;

const SCHEMA_SQL: &str = r"
CREATE TABLE IF NOT EXISTS submissions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    commit_sha TEXT NOT NULL,
    source_ref TEXT NOT NULL,
    agent TEXT NOT NULL DEFAULT 'agent',
    title TEXT NOT NULL DEFAULT '',
    proof_ref TEXT NOT NULL DEFAULT '',
    lane TEXT NOT NULL DEFAULT 'default',
    status TEXT NOT NULL DEFAULT 'queued',
    priority INTEGER NOT NULL DEFAULT 0,
    batch_id INTEGER,
    landed_sha TEXT,
    reason TEXT,
    notify_session TEXT NOT NULL DEFAULT '',
    notified_at REAL,
    notify_attempts INTEGER NOT NULL DEFAULT 0,
    notify_after REAL,
    notify_abandoned_at REAL,
    interrupt_count INTEGER NOT NULL DEFAULT 0,
    submitted_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    trace_id TEXT
);

CREATE TABLE IF NOT EXISTS batches (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    base_sha TEXT NOT NULL,
    tip_sha TEXT,
    submission_ids TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'verifying',
    verify_seconds REAL,
    exit_code INTEGER,
    summary TEXT,
    created_at REAL NOT NULL,
    finished_at REAL,
    trace_id TEXT
);

CREATE INDEX IF NOT EXISTS idx_submissions_status ON submissions(status, priority DESC, id ASC);

CREATE TABLE IF NOT EXISTS deploys (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    commit_sha TEXT NOT NULL,
    env TEXT NOT NULL DEFAULT 'staging',
    status TEXT NOT NULL DEFAULT 'running',
    manifest_json TEXT,
    build_seconds REAL,
    release_seconds REAL,
    receipt_json TEXT,
    summary TEXT,
    created_at REAL NOT NULL,
    finished_at REAL,
    trace_id TEXT
);

CREATE INDEX IF NOT EXISTS idx_deploys_env_status ON deploys(env, status, id DESC);
";

/// Durable SQLite WAL queue store.
#[derive(Debug)]
pub struct QueueDb {
    path: PathBuf,
    conn: Connection,
}

/// Parameters for inserting a new submission.
#[derive(Debug, Clone)]
pub struct EnqueueParams<'a> {
    pub commit_sha: &'a str,
    pub source_ref: &'a str,
    pub agent: &'a str,
    pub title: &'a str,
    pub proof_ref: &'a str,
    pub lane: &'a str,
    pub priority: i64,
    pub notify_session: &'a str,
    pub trace_id: Option<&'a str>,
    pub now: f64,
}

impl QueueDb {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(path)?;
        conn.busy_timeout(std::time::Duration::from_secs(15))?;
        conn.execute_batch("PRAGMA journal_mode=WAL;")?;
        conn.execute_batch(SCHEMA_SQL)?;
        let db = Self {
            path: path.to_path_buf(),
            conn,
        };
        db.migrate_schema()?;
        Ok(db)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    fn table_columns(&self, table: &str) -> Result<Vec<String>> {
        let mut stmt = self.conn.prepare(&format!("PRAGMA table_info({table})"))?;
        let cols = stmt
            .query_map([], |row| row.get::<_, String>(1))?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(cols)
    }

    fn migrate_schema(&self) -> Result<()> {
        let sub_cols = self.table_columns("submissions")?;
        if !sub_cols.iter().any(|c| c == "notify_session") {
            self.conn.execute(
                "ALTER TABLE submissions ADD COLUMN notify_session TEXT NOT NULL DEFAULT ''",
                [],
            )?;
        }
        if !sub_cols.iter().any(|c| c == "notified_at") {
            self.conn
                .execute("ALTER TABLE submissions ADD COLUMN notified_at REAL", [])?;
        }
        if !sub_cols.iter().any(|c| c == "notify_attempts") {
            self.conn.execute(
                "ALTER TABLE submissions ADD COLUMN notify_attempts INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }
        if !sub_cols.iter().any(|c| c == "notify_after") {
            self.conn
                .execute("ALTER TABLE submissions ADD COLUMN notify_after REAL", [])?;
        }
        if !sub_cols.iter().any(|c| c == "notify_abandoned_at") {
            self.conn.execute(
                "ALTER TABLE submissions ADD COLUMN notify_abandoned_at REAL",
                [],
            )?;
        }
        if !sub_cols.iter().any(|c| c == "interrupt_count") {
            self.conn.execute(
                "ALTER TABLE submissions ADD COLUMN interrupt_count INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }
        if !sub_cols.iter().any(|c| c == "trace_id") {
            self.conn
                .execute("ALTER TABLE submissions ADD COLUMN trace_id TEXT", [])?;
        }

        let batch_cols = self.table_columns("batches")?;
        if !batch_cols.iter().any(|c| c == "trace_id") {
            self.conn
                .execute("ALTER TABLE batches ADD COLUMN trace_id TEXT", [])?;
        }

        let deploy_cols = self.table_columns("deploys")?;
        if !deploy_cols.iter().any(|c| c == "trace_id") {
            self.conn
                .execute("ALTER TABLE deploys ADD COLUMN trace_id TEXT", [])?;
        }
        Ok(())
    }

    pub fn enqueue(&self, p: &EnqueueParams<'_>) -> Result<i64> {
        let clean_trace = p.trace_id.map(str::trim).filter(|s| !s.is_empty());
        let existing: Option<(i64, String, Option<String>)> = self
            .conn
            .query_row(
                "SELECT id, notify_session, trace_id FROM submissions
                 WHERE commit_sha = ?1 AND status IN ('queued', 'verifying')
                 ORDER BY id DESC LIMIT 1",
                params![p.commit_sha],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?;
        if let Some((existing_id, existing_session, existing_trace)) = existing {
            if !p.notify_session.is_empty() && existing_session.is_empty() {
                self.conn.execute(
                    "UPDATE submissions SET notify_session = ?1, updated_at = ?2 WHERE id = ?3",
                    params![p.notify_session, p.now, existing_id],
                )?;
            }
            if clean_trace.is_some() && existing_trace.is_none() {
                self.conn.execute(
                    "UPDATE submissions SET trace_id = ?1, updated_at = ?2 WHERE id = ?3",
                    params![clean_trace, p.now, existing_id],
                )?;
            }
            return Ok(existing_id);
        }
        self.conn.execute(
            "INSERT INTO submissions
                (commit_sha, source_ref, agent, title, proof_ref, lane, status, priority, notify_session, submitted_at, updated_at, trace_id)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
            params![
                p.commit_sha,
                p.source_ref,
                p.agent,
                p.title,
                p.proof_ref,
                p.lane,
                SubmissionStatus::Queued.as_str(),
                p.priority,
                p.notify_session,
                p.now,
                p.now,
                clean_trace,
            ],
        )?;
        Ok(self.conn.last_insert_rowid())
    }

    /// Reset interrupted verifying batches/submissions back to queued, tripping circuit breaker at `max_interrupts`.
    pub fn recover_in_flight(&self, max_interrupts: u32, now: f64) -> Result<Vec<Submission>> {
        let mut stmt = self
            .conn
            .prepare("SELECT * FROM submissions WHERE status = ?1")?;
        let rows: Vec<Submission> = stmt
            .query_map(
                params![SubmissionStatus::Verifying.as_str()],
                row_to_submission,
            )?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        drop(stmt);

        let mut tripped = Vec::new();
        for mut sub in rows {
            let next_count = sub.interrupt_count.saturating_add(1);
            if max_interrupts > 0 && next_count >= max_interrupts {
                let reason =
                    format!("circuit_breaker: interrupted {next_count} times during verification");
                self.conn.execute(
                    "UPDATE submissions
                     SET status = ?1, reason = ?2, batch_id = NULL, interrupt_count = ?3, updated_at = ?4
                     WHERE id = ?5 AND status = ?6",
                    params![
                        SubmissionStatus::Rejected.as_str(),
                        reason,
                        next_count,
                        now,
                        sub.id,
                        SubmissionStatus::Verifying.as_str(),
                    ],
                )?;
                sub.status = SubmissionStatus::Rejected;
                sub.reason = Some(reason);
                sub.batch_id = None;
                sub.interrupt_count = next_count;
                sub.updated_at = now;
                tripped.push(sub);
            } else {
                self.conn.execute(
                    "UPDATE submissions
                     SET status = ?1, batch_id = NULL, interrupt_count = ?2, updated_at = ?3
                     WHERE id = ?4 AND status = ?5",
                    params![
                        SubmissionStatus::Queued.as_str(),
                        next_count,
                        now,
                        sub.id,
                        SubmissionStatus::Verifying.as_str(),
                    ],
                )?;
            }
        }
        self.conn.execute(
            "UPDATE batches SET status = ?1, finished_at = ?2 WHERE status = ?3",
            params![
                BatchStatus::Interrupted.as_str(),
                now,
                BatchStatus::Verifying.as_str(),
            ],
        )?;
        Ok(tripped)
    }

    /// Mark any stale `running` deploy rows as `interrupted` on daemon startup.
    pub fn recover_in_flight_deploys(&self, now: f64) -> Result<u64> {
        let count = self.conn.execute(
            "UPDATE deploys
             SET status = ?1,
                 summary = COALESCE(summary, 'interrupted by daemon restart'),
                 finished_at = ?2
             WHERE status = ?3",
            params![
                DeployStatus::Interrupted.as_str(),
                now,
                DeployStatus::Running.as_str(),
            ],
        )?;
        Ok(count as u64)
    }

    /// Cancel a queued submission cleanly. Only `Queued` submissions can be cancelled.
    pub fn cancel_submission(&self, sub_id: i64, reason: &str, now: f64) -> Result<Submission> {
        let Some(mut sub) = self.get_submission(sub_id)? else {
            return Err(LandError::NotFound(format!(
                "submission {sub_id} not found"
            )));
        };
        if sub.status != SubmissionStatus::Queued {
            return Err(LandError::InvalidArg(format!(
                "submission {sub_id} is '{}'; only queued submissions can be cancelled",
                sub.status
            )));
        }
        let clean = if reason.trim().is_empty() {
            "cancelled by operator".to_owned()
        } else {
            format!("cancelled: {}", head_chars(reason.trim(), 3900))
        };
        self.conn.execute(
            "UPDATE submissions SET status = ?1, reason = ?2, updated_at = ?3 WHERE id = ?4 AND status = ?5",
            params![
                SubmissionStatus::Cancelled.as_str(),
                clean,
                now,
                sub_id,
                SubmissionStatus::Queued.as_str(),
            ],
        )?;
        sub.status = SubmissionStatus::Cancelled;
        sub.reason = Some(clean);
        sub.updated_at = now;
        Ok(sub)
    }

    pub fn next_queued(
        &self,
        limit: usize,
        lane: Option<&str>,
        exclude_ids: &[i64],
    ) -> Result<Vec<Submission>> {
        let mut clauses = vec!["status = ?1".to_owned()];
        let mut idx = 2usize;
        if lane.is_some() {
            clauses.push(format!("lane = ?{idx}"));
            idx += 1;
        }
        if !exclude_ids.is_empty() {
            let placeholders: Vec<String> = (0..exclude_ids.len())
                .map(|i| format!("?{}", idx + i))
                .collect();
            clauses.push(format!("id NOT IN ({})", placeholders.join(",")));
            idx += exclude_ids.len();
        }
        let sql = format!(
            "SELECT * FROM submissions WHERE {} ORDER BY priority DESC, id ASC LIMIT ?{idx}",
            clauses.join(" AND ")
        );
        let mut dyn_params: Vec<rusqlite::types::Value> = Vec::new();
        dyn_params.push(SubmissionStatus::Queued.as_str().to_owned().into());
        if let Some(l) = lane {
            dyn_params.push(l.to_owned().into());
        }
        for id in exclude_ids {
            dyn_params.push((*id).into());
        }
        let lim = i64::try_from(limit).unwrap_or(i64::MAX);
        dyn_params.push(lim.into());

        let mut stmt = self.conn.prepare(&sql)?;
        let rows: Vec<Submission> = stmt
            .query_map(rusqlite::params_from_iter(dyn_params), row_to_submission)?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let Some(first) = rows.first() else {
            return Ok(Vec::new());
        };
        let top_priority = first.priority;
        Ok(rows
            .into_iter()
            .filter(|r| r.priority == top_priority)
            .collect())
    }

    pub fn get_submission(&self, sub_id: i64) -> Result<Option<Submission>> {
        let row = self
            .conn
            .query_row(
                "SELECT * FROM submissions WHERE id = ?1",
                params![sub_id],
                row_to_submission,
            )
            .optional()?;
        Ok(row)
    }

    pub fn list_submissions(&self, limit: usize) -> Result<Vec<Submission>> {
        let lim = i64::try_from(limit).unwrap_or(50);
        let mut stmt = self
            .conn
            .prepare("SELECT * FROM submissions ORDER BY id DESC LIMIT ?1")?;
        let rows = stmt
            .query_map(params![lim], row_to_submission)?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    pub fn pending_notifications(&self) -> Result<Vec<Submission>> {
        let mut stmt = self.conn.prepare(
            "SELECT * FROM submissions
             WHERE status IN ('landed', 'rejected', 'cancelled')
               AND notify_session != ''
               AND notified_at IS NULL
               AND notify_abandoned_at IS NULL
             ORDER BY id ASC",
        )?;
        let rows = stmt
            .query_map([], row_to_submission)?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    pub fn record_notify_state(&self, sub_id: i64, state: NotifyState, now: f64) -> Result<()> {
        match state {
            NotifyState::Pending => {}
            NotifyState::Backoff {
                attempts,
                next_attempt_at,
            } => {
                self.conn.execute(
                    "UPDATE submissions
                     SET notify_attempts = ?1, notify_after = ?2, updated_at = ?3
                     WHERE id = ?4 AND notified_at IS NULL AND notify_abandoned_at IS NULL",
                    params![attempts, next_attempt_at, now, sub_id],
                )?;
            }
            NotifyState::Delivered { notified_at } => {
                self.conn.execute(
                    "UPDATE submissions
                     SET notified_at = ?1, notify_after = NULL, updated_at = ?2
                     WHERE id = ?3 AND notified_at IS NULL AND notify_abandoned_at IS NULL",
                    params![notified_at, now, sub_id],
                )?;
            }
            NotifyState::Abandoned {
                attempts,
                abandoned_at,
            } => {
                self.conn.execute(
                    "UPDATE submissions
                     SET notify_attempts = ?1, notify_after = NULL, notify_abandoned_at = ?2, updated_at = ?3
                     WHERE id = ?4 AND notified_at IS NULL AND notify_abandoned_at IS NULL",
                    params![attempts, abandoned_at, now, sub_id],
                )?;
            }
        }
        Ok(())
    }

    pub fn mark_notified(&self, sub_id: i64, now: f64) -> Result<()> {
        self.record_notify_state(sub_id, NotifyState::Delivered { notified_at: now }, now)
    }

    pub fn create_batch(
        &self,
        base_sha: &str,
        tip_sha: &str,
        submission_ids: &[i64],
        trace_id: Option<&str>,
        now: f64,
    ) -> Result<i64> {
        let ids_json = serde_json::to_string(submission_ids)?;
        let clean_trace = trace_id.map(str::trim).filter(|s| !s.is_empty());
        self.conn.execute(
            "INSERT INTO batches (base_sha, tip_sha, submission_ids, status, created_at, trace_id)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                base_sha,
                tip_sha,
                ids_json,
                BatchStatus::Verifying.as_str(),
                now,
                clean_trace,
            ],
        )?;
        let batch_id = self.conn.last_insert_rowid();
        for sid in submission_ids {
            self.conn.execute(
                "UPDATE submissions
                 SET status = ?1, batch_id = ?2, updated_at = ?3
                 WHERE id = ?4 AND status IN ('queued', 'verifying')",
                params![SubmissionStatus::Verifying.as_str(), batch_id, now, sid],
            )?;
        }
        Ok(batch_id)
    }

    pub fn finish_batch(
        &self,
        batch_id: i64,
        status: BatchStatus,
        verify_seconds: f64,
        exit_code: i32,
        summary: &str,
        now: f64,
    ) -> Result<()> {
        self.conn.execute(
            "UPDATE batches
             SET status = ?1, verify_seconds = ?2, exit_code = ?3, summary = ?4, finished_at = ?5
             WHERE id = ?6",
            params![
                status.as_str(),
                round3(verify_seconds),
                exit_code,
                head_chars(summary, 4000),
                now,
                batch_id,
            ],
        )?;
        Ok(())
    }

    pub fn mark_landed(
        &self,
        submission_ids: &[i64],
        landed_shas: &BTreeMap<i64, String>,
        now: f64,
    ) -> Result<()> {
        for sid in submission_ids {
            let sha = landed_shas.get(sid).map_or("", String::as_str);
            self.conn.execute(
                "UPDATE submissions
                 SET status = ?1, landed_sha = ?2, reason = NULL, updated_at = ?3
                 WHERE id = ?4 AND status NOT IN ('landed', 'rejected', 'cancelled')",
                params![SubmissionStatus::Landed.as_str(), sha, now, sid],
            )?;
        }
        Ok(())
    }

    pub fn mark_rejected(&self, sub_id: i64, reason: &str, now: f64) -> Result<()> {
        self.conn.execute(
            "UPDATE submissions
             SET status = ?1, reason = ?2, batch_id = NULL, updated_at = ?3
             WHERE id = ?4 AND status NOT IN ('landed', 'rejected', 'cancelled')",
            params![
                SubmissionStatus::Rejected.as_str(),
                head_chars(reason, 4000),
                now,
                sub_id,
            ],
        )?;
        Ok(())
    }

    pub fn requeue_for_bisect(
        &self,
        submission_ids: &[i64],
        priority: i64,
        now: f64,
    ) -> Result<()> {
        for sid in submission_ids {
            self.conn.execute(
                "UPDATE submissions
                 SET status = ?1, batch_id = NULL, priority = ?2, updated_at = ?3
                 WHERE id = ?4 AND status NOT IN ('landed', 'rejected', 'cancelled')",
                params![SubmissionStatus::Queued.as_str(), priority, now, sid],
            )?;
        }
        Ok(())
    }

    pub fn promote(
        &self,
        sub_id: i64,
        tier: PriorityTier,
        reason: &str,
        now: f64,
    ) -> Result<Value> {
        let trimmed = reason.trim();
        if trimmed.len() < 5 {
            return Err(LandError::InvalidArg(
                "promote requires a concise --reason (at least 5 characters)".to_owned(),
            ));
        }
        let Some(sub) = self.get_submission(sub_id)? else {
            return Err(LandError::NotFound(format!(
                "submission {sub_id} not found"
            )));
        };
        if sub.status != SubmissionStatus::Queued {
            return Err(LandError::InvalidArg(format!(
                "submission {sub_id} is '{}'; only queued submissions can be promoted",
                sub.status
            )));
        }
        let priority = tier.priority_value();
        let stored_reason = format!("promoted:{}: {trimmed}", tier.as_str());
        self.conn.execute(
            "UPDATE submissions SET priority = ?1, reason = ?2, updated_at = ?3 WHERE id = ?4",
            params![priority, head_chars(&stored_reason, 4000), now, sub_id],
        )?;
        Ok(serde_json::json!({
            "submission_id": sub_id,
            "tier": tier.as_str(),
            "priority": priority,
            "reason": trimmed,
        }))
    }

    pub fn metrics(&self) -> Result<QueueMetrics> {
        let mut submissions = BTreeMap::new();
        {
            let mut stmt = self
                .conn
                .prepare("SELECT status, count(*) FROM submissions GROUP BY status")?;
            let rows = stmt.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
            })?;
            for r in rows {
                let (st, cnt) = r?;
                submissions.insert(st, u64::try_from(cnt).unwrap_or(0));
            }
        }

        let mut batches = BTreeMap::new();
        let mut completed_verifies = 0u64;
        let mut total_verify_s = 0.0f64;
        {
            let mut stmt = self.conn.prepare(
                "SELECT status, count(*), COALESCE(SUM(verify_seconds), 0.0) FROM batches GROUP BY status",
            )?;
            let rows = stmt.query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, f64>(2)?,
                ))
            })?;
            for r in rows {
                let (st, cnt_raw, secs) = r?;
                let cnt = u64::try_from(cnt_raw).unwrap_or(0);
                if st != BatchStatus::Verifying.as_str() {
                    completed_verifies = completed_verifies.saturating_add(cnt);
                    total_verify_s += secs;
                }
                batches.insert(
                    st,
                    BatchMetricBucket {
                        count: cnt,
                        verify_seconds: round3(secs),
                    },
                );
            }
        }

        let landed = *submissions
            .get(SubmissionStatus::Landed.as_str())
            .unwrap_or(&0);
        let pending_raw: i64 = self.conn.query_row(
            "SELECT count(*) FROM submissions
             WHERE status IN ('landed', 'rejected', 'cancelled')
               AND notify_session != ''
               AND notified_at IS NULL
               AND notify_abandoned_at IS NULL",
            [],
            |row| row.get(0),
        )?;
        let pending_notifications = u64::try_from(pending_raw).unwrap_or(0);
        let avg = if landed > 0 {
            #[allow(clippy::cast_precision_loss)]
            let denom = landed as f64;
            round3(total_verify_s / denom)
        } else {
            0.0
        };
        Ok(QueueMetrics {
            submissions,
            batches,
            landed_commits: landed,
            verify_runs: completed_verifies,
            verify_runs_saved: landed.saturating_sub(completed_verifies),
            total_verify_seconds: round3(total_verify_s),
            avg_verify_seconds_per_landed: avg,
            pending_notifications,
        })
    }

    pub fn list_batches(&self, limit: usize) -> Result<Vec<Batch>> {
        let lim = i64::try_from(limit).unwrap_or(20);
        let mut stmt = self
            .conn
            .prepare("SELECT * FROM batches ORDER BY id DESC LIMIT ?1")?;
        let rows = stmt
            .query_map(params![lim], row_to_batch)?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    pub fn latest_landed_sha(&self) -> Result<Option<String>> {
        let row = self
            .conn
            .query_row(
                "SELECT tip_sha FROM batches WHERE status = 'landed' AND tip_sha IS NOT NULL ORDER BY id DESC LIMIT 1",
                [],
                |row| row.get::<_, String>(0),
            )
            .optional()?;
        Ok(row)
    }

    pub fn latest_deploy(&self, env: &str) -> Result<Option<Deploy>> {
        let row = self
            .conn
            .query_row(
                "SELECT * FROM deploys
                 WHERE env = ?1 AND status IN ('succeeded', 'shadow_built')
                 ORDER BY id DESC LIMIT 1",
                params![env],
                row_to_deploy,
            )
            .optional()?;
        Ok(row)
    }

    /// Return the most recent `succeeded` deploy in `env` whose `commit_sha != exclude_sha` (for rollback).
    pub fn previous_succeeded_deploy(
        &self,
        env: &str,
        exclude_sha: Option<&str>,
    ) -> Result<Option<Deploy>> {
        let row = if let Some(sha) = exclude_sha {
            self.conn
                .query_row(
                    "SELECT * FROM deploys
                     WHERE env = ?1 AND status = 'succeeded' AND manifest_json IS NOT NULL AND commit_sha != ?2
                     ORDER BY id DESC LIMIT 1",
                    params![env, sha],
                    row_to_deploy,
                )
                .optional()?
        } else {
            self.conn
                .query_row(
                    "SELECT * FROM deploys
                     WHERE env = ?1 AND status = 'succeeded' AND manifest_json IS NOT NULL
                     ORDER BY id DESC LIMIT 1",
                    params![env],
                    row_to_deploy,
                )
                .optional()?
        };
        Ok(row)
    }

    pub fn deploy_for_sha(&self, commit_sha: &str, env: &str) -> Result<Option<Deploy>> {
        let row = self
            .conn
            .query_row(
                "SELECT * FROM deploys
                 WHERE commit_sha = ?1 AND env = ?2 AND status IN ('succeeded', 'shadow_built')
                 ORDER BY id DESC LIMIT 1",
                params![commit_sha, env],
                row_to_deploy,
            )
            .optional()?;
        Ok(row)
    }

    pub fn failure_count_for_sha(&self, commit_sha: &str, env: &str) -> Result<u32> {
        let count: u32 = self.conn.query_row(
            "SELECT COUNT(*) FROM deploys
             WHERE commit_sha = ?1 AND env = ?2 AND status IN ('build_failed', 'release_failed')",
            params![commit_sha, env],
            |row| row.get(0),
        )?;
        Ok(count)
    }

    /// Return the most recent failed deploy (`build_failed` or `release_failed`) for `(commit_sha, env)`.
    pub fn latest_failed_deploy_for_sha(
        &self,
        commit_sha: &str,
        env: &str,
    ) -> Result<Option<Deploy>> {
        let row = self
            .conn
            .query_row(
                "SELECT * FROM deploys
                 WHERE commit_sha = ?1 AND env = ?2 AND status IN ('build_failed', 'release_failed')
                 ORDER BY id DESC LIMIT 1",
                params![commit_sha, env],
                row_to_deploy,
            )
            .optional()?;
        Ok(row)
    }

    pub fn count_running_deploys(&self) -> Result<u64> {
        let count: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM deploys WHERE status = 'running'",
            [],
            |row| row.get(0),
        )?;
        Ok(u64::try_from(count).unwrap_or(0))
    }

    pub fn latest_trace_id(&self) -> Result<Option<String>> {
        let sub_trace = self
            .conn
            .query_row(
                "SELECT trace_id FROM submissions WHERE trace_id IS NOT NULL AND trace_id != '' ORDER BY id DESC LIMIT 1",
                [],
                |row| row.get::<_, String>(0),
            )
            .optional()?;
        if sub_trace.is_some() {
            return Ok(sub_trace);
        }
        let batch_trace = self
            .conn
            .query_row(
                "SELECT trace_id FROM batches WHERE trace_id IS NOT NULL AND trace_id != '' ORDER BY id DESC LIMIT 1",
                [],
                |row| row.get::<_, String>(0),
            )
            .optional()?;
        Ok(batch_trace)
    }

    pub fn trace_id_for_commit(&self, commit_sha: &str) -> Result<Option<String>> {
        let batch_trace = self
            .conn
            .query_row(
                "SELECT trace_id FROM batches WHERE tip_sha = ?1 AND trace_id IS NOT NULL AND trace_id != '' ORDER BY id DESC LIMIT 1",
                params![commit_sha],
                |row| row.get::<_, String>(0),
            )
            .optional()?;
        if batch_trace.is_some() {
            return Ok(batch_trace);
        }
        let sub_trace = self
            .conn
            .query_row(
                "SELECT trace_id FROM submissions WHERE (landed_sha = ?1 OR commit_sha = ?1) AND trace_id IS NOT NULL AND trace_id != '' ORDER BY id DESC LIMIT 1",
                params![commit_sha],
                |row| row.get::<_, String>(0),
            )
            .optional()?;
        Ok(sub_trace)
    }

    pub fn create_deploy(
        &self,
        commit_sha: &str,
        env: &str,
        trace_id: Option<&str>,
        now: f64,
    ) -> Result<i64> {
        let clean_trace = trace_id.map(str::trim).filter(|s| !s.is_empty());
        self.conn.execute(
            "INSERT INTO deploys (commit_sha, env, status, created_at, trace_id) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![commit_sha, env, DeployStatus::Running.as_str(), now, clean_trace],
        )?;
        Ok(self.conn.last_insert_rowid())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn finish_deploy(
        &self,
        deploy_id: i64,
        status: DeployStatus,
        manifest: Option<&Value>,
        build_seconds: Option<f64>,
        release_seconds: Option<f64>,
        receipt_data: Option<&Value>,
        summary: &str,
        now: f64,
    ) -> Result<()> {
        let manifest_str = manifest.map(serde_json::to_string).transpose()?;
        let receipt_str = receipt_data.map(serde_json::to_string).transpose()?;
        self.conn.execute(
            "UPDATE deploys
             SET status = ?1, manifest_json = ?2, build_seconds = ?3, release_seconds = ?4,
                 receipt_json = ?5, summary = ?6, finished_at = ?7
             WHERE id = ?8",
            params![
                status.as_str(),
                manifest_str,
                build_seconds.map(round3),
                release_seconds.map(round3),
                receipt_str,
                head_chars(summary, 4000),
                now,
                deploy_id,
            ],
        )?;
        Ok(())
    }

    pub fn list_deploys(&self, limit: usize) -> Result<Vec<Deploy>> {
        let lim = i64::try_from(limit).unwrap_or(20);
        let mut stmt = self
            .conn
            .prepare("SELECT * FROM deploys ORDER BY id DESC LIMIT ?1")?;
        let rows = stmt
            .query_map(params![lim], row_to_deploy)?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(rows)
    }
}

fn row_to_submission(row: &rusqlite::Row<'_>) -> rusqlite::Result<Submission> {
    let status_raw: String = row.get("status")?;
    let status = SubmissionStatus::from_str(&status_raw).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(e))
    })?;
    Ok(Submission {
        id: row.get("id")?,
        commit_sha: row.get("commit_sha")?,
        source_ref: row.get("source_ref")?,
        agent: row.get("agent")?,
        title: row.get("title")?,
        proof_ref: row.get("proof_ref")?,
        lane: row.get("lane")?,
        status,
        priority: row.get("priority")?,
        batch_id: row.get("batch_id")?,
        landed_sha: row.get("landed_sha")?,
        reason: row.get("reason")?,
        notify_session: row.get("notify_session")?,
        notified_at: row.get("notified_at")?,
        notify_attempts: row.get("notify_attempts")?,
        notify_after: row.get("notify_after")?,
        notify_abandoned_at: row.get("notify_abandoned_at")?,
        interrupt_count: row.get("interrupt_count")?,
        submitted_at: row.get("submitted_at")?,
        updated_at: row.get("updated_at")?,
        trace_id: row.get("trace_id")?,
    })
}

fn row_to_batch(row: &rusqlite::Row<'_>) -> rusqlite::Result<Batch> {
    let status_raw: String = row.get("status")?;
    let status = BatchStatus::from_str(&status_raw).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(e))
    })?;
    let ids_raw: String = row.get("submission_ids")?;
    let submission_ids: Vec<i64> = serde_json::from_str(&ids_raw).unwrap_or_default();
    Ok(Batch {
        id: row.get("id")?,
        base_sha: row.get("base_sha")?,
        tip_sha: row.get("tip_sha")?,
        submission_ids,
        status,
        verify_seconds: row.get("verify_seconds")?,
        exit_code: row.get("exit_code")?,
        summary: row.get("summary")?,
        created_at: row.get("created_at")?,
        finished_at: row.get("finished_at")?,
        trace_id: row.get("trace_id")?,
    })
}

fn row_to_deploy(row: &rusqlite::Row<'_>) -> rusqlite::Result<Deploy> {
    let status_raw: String = row.get("status")?;
    let status = DeployStatus::from_str(&status_raw).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(e))
    })?;
    Ok(Deploy {
        id: row.get("id")?,
        commit_sha: row.get("commit_sha")?,
        env: row.get("env")?,
        status,
        manifest_json: row.get("manifest_json")?,
        build_seconds: row.get("build_seconds")?,
        release_seconds: row.get("release_seconds")?,
        receipt_json: row.get("receipt_json")?,
        summary: row.get("summary")?,
        created_at: row.get("created_at")?,
        finished_at: row.get("finished_at")?,
        trace_id: row.get("trace_id")?,
    })
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use crate::domain::{join_trace_ids, resolve_trace_id};

    #[test]
    fn trace_id_resolution_and_joining() {
        assert_eq!(
            resolve_trace_id(Some("tr-123"), Some("term-9")),
            Some("tr-123".to_owned())
        );
        assert_eq!(
            resolve_trace_id(Some("  "), Some("term-9")),
            Some("hc-term-9".to_owned())
        );
        assert_eq!(
            resolve_trace_id(None, Some("hc-already")),
            Some("hc-already".to_owned())
        );
        assert_eq!(resolve_trace_id(None, None), None);
        assert_eq!(resolve_trace_id(Some(""), Some("  ")), None);

        assert_eq!(
            join_trace_ids([Some("tr-a"), None, Some("tr-b, tr-a"), Some("tr-c")]),
            Some("tr-a,tr-b,tr-c".to_owned())
        );
        assert_eq!(join_trace_ids([None, Some(" , ")]), None);
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn legacy_queue_db_migrates_trace_id_idempotently() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let db_path = tmp.path().join("queue.db");
        {
            let conn = Connection::open(&db_path).expect("open legacy");
            conn.execute_batch(
                "CREATE TABLE submissions (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    commit_sha TEXT NOT NULL,
                    source_ref TEXT NOT NULL,
                    agent TEXT NOT NULL DEFAULT 'agent',
                    title TEXT NOT NULL DEFAULT '',
                    proof_ref TEXT NOT NULL DEFAULT '',
                    lane TEXT NOT NULL DEFAULT 'default',
                    status TEXT NOT NULL DEFAULT 'queued',
                    priority INTEGER NOT NULL DEFAULT 0,
                    batch_id INTEGER,
                    landed_sha TEXT,
                    reason TEXT,
                    notify_session TEXT NOT NULL DEFAULT '',
                    notified_at REAL,
                    interrupt_count INTEGER NOT NULL DEFAULT 0,
                    submitted_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                );
                CREATE TABLE batches (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    base_sha TEXT NOT NULL,
                    tip_sha TEXT,
                    submission_ids TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'verifying',
                    verify_seconds REAL,
                    exit_code INTEGER,
                    summary TEXT,
                    created_at REAL NOT NULL,
                    finished_at REAL
                );
                CREATE TABLE deploys (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    commit_sha TEXT NOT NULL,
                    env TEXT NOT NULL DEFAULT 'staging',
                    status TEXT NOT NULL DEFAULT 'running',
                    manifest_json TEXT,
                    build_seconds REAL,
                    release_seconds REAL,
                    receipt_json TEXT,
                    summary TEXT,
                    created_at REAL NOT NULL,
                    finished_at REAL
                );
                INSERT INTO submissions (commit_sha, source_ref, submitted_at, updated_at)
                VALUES ('legacy-sha', 'refs/land/sub/legacy-sha', 100.0, 100.0);
                INSERT INTO batches (base_sha, tip_sha, submission_ids, created_at)
                VALUES ('base', 'tip', '[1]', 100.0);
                INSERT INTO deploys (commit_sha, env, created_at)
                VALUES ('tip', 'staging', 100.0);",
            )
            .expect("seed legacy schema");
        }

        // First open migrates all three tables.
        let db = QueueDb::open(&db_path).expect("migrate legacy db");
        let legacy_sub = db
            .get_submission(1)
            .expect("get legacy sub")
            .expect("sub exists");
        assert_eq!(legacy_sub.trace_id, None);
        let legacy_batches = db.list_batches(10).expect("list batches");
        assert_eq!(legacy_batches[0].trace_id, None);
        let legacy_deploys = db.list_deploys(10).expect("list deploys");
        assert_eq!(legacy_deploys[0].trace_id, None);

        // Second open is idempotent and supports writing trace_id on all tables.
        drop(db);
        let db2 = QueueDb::open(&db_path).expect("reopen migrated db");
        let sub2 = db2
            .enqueue(&EnqueueParams {
                commit_sha: "new-sha",
                source_ref: "refs/land/sub/new-sha",
                agent: "agent",
                title: "new",
                proof_ref: "",
                lane: "default",
                priority: 0,
                notify_session: "",
                trace_id: Some("tr-new"),
                now: 200.0,
            })
            .expect("enqueue");
        let row2 = db2
            .get_submission(sub2)
            .expect("get sub2")
            .expect("sub2 exists");
        assert_eq!(row2.trace_id.as_deref(), Some("tr-new"));

        let bid = db2
            .create_batch("base", "tip2", &[sub2], Some("tr-new"), 201.0)
            .expect("create batch");
        assert!(bid > 1);
        assert_eq!(
            db2.trace_id_for_commit("tip2").expect("trace for commit"),
            Some("tr-new".to_owned())
        );

        let did = db2
            .create_deploy("tip2", "staging", Some("tr-new"), 202.0)
            .expect("create deploy");
        let deploys = db2.list_deploys(5).expect("list deploys");
        let d = deploys.iter().find(|d| d.id == did).expect("deploy exists");
        assert_eq!(d.trace_id.as_deref(), Some("tr-new"));
    }

    #[test]
    fn notify_state_persists_across_reopen_and_abandon_clears_pending() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let db_path = tmp.path().join("queue.db");
        let db = QueueDb::open(&db_path).expect("open");
        let sub_id = db
            .enqueue(&EnqueueParams {
                commit_sha: "abc123",
                source_ref: "refs/land/sub/abc123",
                agent: "agent",
                title: "wake test",
                proof_ref: "",
                lane: "default",
                priority: 0,
                notify_session: "sess-42",
                trace_id: None,
                now: 100.0,
            })
            .expect("enqueue");
        db.mark_rejected(sub_id, "failed", 101.0).expect("reject");

        let sub = db.get_submission(sub_id).expect("get").expect("exists");
        assert_eq!(sub.notify_state(), NotifyState::Pending);
        assert_eq!(db.pending_notifications().expect("pending").len(), 1);

        let backoff = sub.notify_state().transition(false, 102.0);
        db.record_notify_state(sub_id, backoff, 102.0)
            .expect("record backoff");
        drop(db);

        // Reopen DB (simulating fresh daemon tick): backoff state persists.
        let db2 = QueueDb::open(&db_path).expect("reopen");
        let persisted = db2.get_submission(sub_id).expect("get").expect("exists");
        assert_eq!(
            persisted.notify_state(),
            NotifyState::Backoff {
                attempts: 1,
                next_attempt_at: 132.0,
            }
        );
        assert_eq!(db2.metrics().expect("metrics").pending_notifications, 1);

        // Abandoning stops retries and removes it from pending notifications.
        let abandoned = NotifyState::Abandoned {
            attempts: 5,
            abandoned_at: 700.0,
        };
        db2.record_notify_state(sub_id, abandoned, 700.0)
            .expect("record abandoned");
        let after = db2.get_submission(sub_id).expect("get").expect("exists");
        assert_eq!(after.notify_state(), abandoned);
        assert_eq!(db2.pending_notifications().expect("pending").len(), 0);
        assert_eq!(db2.metrics().expect("metrics").pending_notifications, 0);
    }
}
