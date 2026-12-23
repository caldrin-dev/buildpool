//! The controller's own waiting jobs across a controller restart.
use super::{Database, event};
use anyhow::Result;
use rusqlite::Transaction;
use serde_json::json;

#[cfg(test)]
mod tests;

/// Returns a claimed job to the queue if it is certain that nothing of it has run, and says
/// whether it did.
///
/// `running` commits `started_ms` before the job's source sync and command begin, and a retry
/// keeps it, so without it the job has at most opened an engine session for the admission
/// checks. A recorded attempt means that the job was already ending. A pull job is never
/// `scheduling`: its lease has its own rules.
pub(super) fn requeue_in(tx: &Transaction<'_>, id: i64, reason: &str) -> Result<bool> {
    let requeued = tx.execute(
        "UPDATE jobs SET status='queued'
         WHERE id=?1 AND status='scheduling' AND started_ms IS NULL
         AND NOT EXISTS (SELECT 1 FROM attempts WHERE job_id=jobs.id)",
        [id],
    )? == 1;
    if requeued {
        event(tx, id, "queued", &json!({"reason": reason}))?;
    }
    Ok(requeued)
}

impl Database {
    /// Leaves a job that has started nothing to the next controller. After this the job can no
    /// longer start here, because `running` refuses a queued job.
    pub(crate) fn requeue(&self, id: i64) -> Result<bool> {
        let requeued = self.transaction(|tx| requeue_in(tx, id, "controller shutting down"))?;
        if requeued {
            self.notify().notify_waiters();
        }
        Ok(requeued)
    }
}
