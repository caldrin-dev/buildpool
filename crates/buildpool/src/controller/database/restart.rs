//! The controller's own jobs across a controller restart.
use super::{Database, event, pull, timestamp_ms};
use crate::queue::now_ms;
use anyhow::Result;
use rusqlite::{Connection, Transaction, params};
use serde_json::json;

#[cfg(test)]
mod tests;

/// Why a start requeues or ends a job that the previous controller left behind. A planned stop
/// leaves no such job, so only a crash, a kill or a power loss gives this reason.
const RESTARTED: &str = "controller restarted";

/// How often a waiting job may go back to the queue for that reason. The job that crashes the
/// controller during admission is claimed first at every start, so without a limit it would
/// stop all work for good. A supervisor that restarts the controller every 15 seconds gets past
/// it in under two minutes. A job that is not the cause has to lose its controller six times in
/// one wait for a slot to reach the limit, and it has run nothing, so it can be resubmitted.
const MAX_REQUEUES: i64 = 5;

/// Requeues or ends the jobs that the previous controller was running itself and left behind.
pub(super) fn recover(tx: &Transaction<'_>) -> Result<()> {
    let abandoned = tx
        .prepare(&format!(
            "SELECT id,status FROM jobs WHERE status IN ('scheduling','running','cancelling')
             AND id NOT IN ({})",
            pull::LEASED
        ))?
        .query_map([], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (id, previous) in abandoned {
        let mut error = RESTARTED.to_owned();
        if has_run_nothing(tx, id)? {
            let requeues = requeues(tx, id)?;
            if requeues < MAX_REQUEUES {
                requeue_in(tx, id, RESTARTED)?;
                continue;
            }
            error = format!(
                "the controller crashed or was killed {} times while this job waited for a \
                 slot, so the job may be the cause and was not queued again",
                requeues + 1
            );
        }
        let status = if previous == "cancelling" {
            "cancelled"
        } else {
            "interrupted"
        };
        tx.execute(
            "UPDATE jobs SET status=?1,finished_ms=?2,error=?3 WHERE id=?4",
            params![status, timestamp_ms(now_ms()), error, id],
        )?;
        event(tx, id, status, &json!({"reason": error}))?;
    }
    Ok(())
}

/// Whether it is certain that nothing of a claimed job has run.
///
/// `running` commits `started_ms` before the job's source sync and command begin, and a retry
/// keeps it, so without it the job has at most opened an engine session for the admission
/// checks. A recorded attempt means that the job was already ending. A pull job is never
/// `scheduling`: its lease has its own rules.
fn has_run_nothing(conn: &Connection, id: i64) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM jobs
         WHERE id=?1 AND status='scheduling' AND started_ms IS NULL
         AND NOT EXISTS (SELECT 1 FROM attempts WHERE job_id=jobs.id))",
        [id],
        |row| row.get(0),
    )?)
}

/// How often a start has already returned the job to the queue.
fn requeues(tx: &Transaction<'_>, id: i64) -> Result<i64> {
    Ok(tx.query_row(
        "SELECT count(*) FROM events
         WHERE job_id=?1 AND kind='queued' AND json_extract(data,'$.reason')=?2",
        params![id, RESTARTED],
        |row| row.get(0),
    )?)
}

fn requeue_in(tx: &Transaction<'_>, id: i64, reason: &str) -> Result<()> {
    tx.execute("UPDATE jobs SET status='queued' WHERE id=?1", [id])?;
    event(tx, id, "queued", &json!({"reason": reason}))
}

impl Database {
    /// Whether [`Self::requeue`] would return the job to the queue now. Works while the database
    /// is locked.
    pub(crate) fn has_run_nothing(&self, id: i64) -> Result<bool> {
        self.read(|conn| has_run_nothing(conn, id))
    }

    /// Leaves a job to the next controller if nothing of it has run, and says whether it did.
    /// After this the job can no longer start here, because `running` refuses a queued job.
    pub(crate) fn requeue(&self, id: i64) -> Result<bool> {
        let requeued = self.transaction(|tx| {
            let requeue = has_run_nothing(tx, id)?;
            if requeue {
                requeue_in(tx, id, "controller shutting down")?;
            }
            Ok(requeue)
        })?;
        if requeued {
            self.notify().notify_waiters();
        }
        Ok(requeued)
    }
}
