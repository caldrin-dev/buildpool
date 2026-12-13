use super::{Database, JOB_FIELDS, event, job_row, timestamp_ms};
use crate::{
    controller::{JobView, StoredSubmission},
    queue::{Request, now_ms},
};
use anyhow::{Context, Result};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde_json::json;
use sha2::{Digest, Sha256};

// The trigger also fences older controllers that insert the job and its
// submission key in one transaction without checking the cancellation table.
pub(super) const SCHEMA: &str = r"
CREATE TABLE IF NOT EXISTS job_submissions (
    key TEXT PRIMARY KEY,
    fingerprint BLOB NOT NULL CHECK (length(fingerprint) = 32),
    job_id INTEGER NOT NULL REFERENCES jobs(id)
);
CREATE TABLE IF NOT EXISTS job_submission_cancellations (key TEXT NOT NULL PRIMARY KEY);
CREATE TRIGGER IF NOT EXISTS guard_cancelled_job_submission
BEFORE INSERT ON job_submissions
WHEN EXISTS (SELECT 1 FROM job_submission_cancellations WHERE key=NEW.key)
BEGIN
    SELECT RAISE(ROLLBACK, 'submission key was cancelled');
END;
";

pub(in crate::controller) struct SubmissionKey {
    key: String,
    fingerprint: [u8; 32],
}

impl SubmissionKey {
    pub(in crate::controller) fn new(key: String, kind: &str, body: &[u8]) -> Self {
        // Bind the exact request independently of the controller's serialization version.
        let mut hasher = Sha256::new();
        hasher.update(b"buildpool-submission/v1\0");
        hasher.update(kind.as_bytes());
        hasher.update(b"\0");
        hasher.update(body);
        Self {
            key,
            fingerprint: hasher.finalize().into(),
        }
    }
}

pub(in crate::controller) enum Replay {
    Unseen,
    Accepted(JobView),
    Conflict,
    Cancelled,
}

pub(in crate::controller) enum Enqueue {
    Created(JobView),
    Existing(JobView),
    Conflict,
    Cancelled,
}

fn replay_in(conn: &Connection, key: &SubmissionKey) -> Result<Replay> {
    let Some((fingerprint, id)) = conn
        .query_row(
            "SELECT fingerprint,job_id FROM job_submissions WHERE key=?1",
            [&key.key],
            |row| Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, i64>(1)?)),
        )
        .optional()?
    else {
        let cancelled = conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM job_submission_cancellations WHERE key=?1)",
            [&key.key],
            |row| row.get::<_, bool>(0),
        )?;
        return Ok(if cancelled {
            Replay::Cancelled
        } else {
            Replay::Unseen
        });
    };
    if fingerprint.as_slice() != key.fingerprint {
        return Ok(Replay::Conflict);
    }
    Ok(Replay::Accepted(conn.query_row(
        &format!("SELECT {JOB_FIELDS} FROM jobs WHERE id=?1"),
        [id],
        job_row,
    )?))
}

fn enqueue_in(tx: &Transaction<'_>, spec: &StoredSubmission, request: &Request) -> Result<JobView> {
    tx.execute(
        "INSERT INTO jobs(status,config_version,submitted_ms,spec,request)
         SELECT 'queued',version,?1,?2,?3 FROM config WHERE id=1",
        params![
            timestamp_ms(request.submitted_ms),
            serde_json::to_string(spec)?,
            serde_json::to_string(request)?
        ],
    )?;
    let id = tx.last_insert_rowid();
    event(tx, id, "queued", &json!({}))?;
    Ok(tx.query_row(
        &format!("SELECT {JOB_FIELDS} FROM jobs WHERE id=?1"),
        [id],
        job_row,
    )?)
}

pub(super) fn cancel_in(tx: &Transaction<'_>, id: i64) -> Result<Option<JobView>> {
    let status: Option<String> = tx
        .query_row("SELECT status FROM jobs WHERE id=?1", [id], |row| {
            row.get(0)
        })
        .optional()?;
    let Some(status) = status else {
        return Ok(None);
    };
    match status.as_str() {
        "queued" => {
            tx.execute(
                "UPDATE jobs SET status='cancelled',finished_ms=?1 WHERE id=?2",
                params![timestamp_ms(now_ms()), id],
            )?;
            event(tx, id, "cancelled", &json!({}))?;
        }
        "scheduling" | "running" => {
            tx.execute("UPDATE jobs SET status='cancelling' WHERE id=?1", [id])?;
            event(tx, id, "cancelling", &json!({}))?;
        }
        _ => {}
    }
    Ok(Some(tx.query_row(
        &format!("SELECT {JOB_FIELDS} FROM jobs WHERE id=?1"),
        [id],
        job_row,
    )?))
}

impl Database {
    pub(crate) fn enqueue(&self, spec: &StoredSubmission, request: &Request) -> Result<JobView> {
        let job = self.transaction(|tx| enqueue_in(tx, spec, request))?;
        self.notify().notify_waiters();
        Ok(job)
    }

    pub(in crate::controller) fn submission(&self, key: &SubmissionKey) -> Result<Replay> {
        self.read(|conn| replay_in(conn, key))
    }

    pub(in crate::controller) fn submission_by_key(&self, key: &str) -> Result<Option<JobView>> {
        self.read(|conn| {
            Ok(conn
                .query_row(
                    &format!(
                        "SELECT {JOB_FIELDS} FROM jobs
                          WHERE id=(SELECT job_id FROM job_submissions WHERE key=?1)"
                    ),
                    [key],
                    job_row,
                )
                .optional()?)
        })
    }

    pub(crate) fn cancel(&self, id: i64) -> Result<Option<JobView>> {
        let view = self.transaction(|tx| cancel_in(tx, id))?;
        self.notify().notify_waiters();
        Ok(view)
    }

    pub(in crate::controller) fn cancel_submission(&self, key: &str) -> Result<Option<JobView>> {
        let job = self.transaction(|tx| {
            let id: Option<i64> = tx
                .query_row(
                    "SELECT job_id FROM job_submissions WHERE key=?1",
                    [key],
                    |row| row.get(0),
                )
                .optional()?;
            if let Some(id) = id {
                return cancel_in(tx, id)?
                    .context("accepted submission job is missing")
                    .map(Some);
            }
            tx.execute(
                "INSERT INTO job_submission_cancellations(key) VALUES (?1) ON CONFLICT(key) DO NOTHING",
                [key],
            )?;
            Ok(None)
        })?;
        if job.is_some() {
            self.notify().notify_waiters();
        }
        Ok(job)
    }

    pub(in crate::controller) fn enqueue_keyed(
        &self,
        spec: &StoredSubmission,
        request: &Request,
        key: &SubmissionKey,
    ) -> Result<Enqueue> {
        let result = self.transaction(|tx| {
            match replay_in(tx, key)? {
                Replay::Accepted(job) => return Ok(Enqueue::Existing(job)),
                Replay::Conflict => return Ok(Enqueue::Conflict),
                Replay::Cancelled => return Ok(Enqueue::Cancelled),
                Replay::Unseen => {}
            }
            let job = enqueue_in(tx, spec, request)?;
            tx.execute(
                "INSERT INTO job_submissions(key,fingerprint,job_id) VALUES (?1,?2,?3)",
                params![&key.key, key.fingerprint.as_slice(), job.id],
            )?;
            Ok(Enqueue::Created(job))
        })?;
        if matches!(&result, Enqueue::Created(_)) {
            self.notify().notify_waiters();
        }
        Ok(result)
    }
}
