use super::{Database, JobView, is_locked};
use crate::controller::{LogEntry, LogPage};
use anyhow::Result;
use rusqlite::params;
use std::sync::MutexGuard;

/// The last output of an attempt that ended while another process had the database locked. The
/// size limit of captured logs bounds it, and it is gone once its job has ended.
pub(super) struct LastOutput {
    job: i64,
    attempt: u16,
    rows: Vec<(&'static str, String)>,
}

impl Database {
    fn last_output(&self) -> Result<MutexGuard<'_, Vec<LastOutput>>> {
        self.0
            .last_output
            .lock()
            .map_err(|_| anyhow::anyhow!("last job output lock poisoned"))
    }

    /// Writes the last output of an attempt. If the database is locked,
    /// [`Self::save_last_output`] does it later.
    pub(crate) fn append_last_logs(
        &self,
        job: i64,
        attempt: u16,
        rows: Vec<(&'static str, String)>,
    ) -> Result<()> {
        match self.append_logs(job, attempt, &rows) {
            Err(error) if is_locked(&error) => {
                self.last_output()?.push(LastOutput { job, attempt, rows });
                Ok(())
            }
            written => written,
        }
    }

    /// Writes what [`Self::append_last_logs`] had to leave for `job`. Whoever records the end of
    /// an attempt or of the job calls this first, because a terminal job takes no more output and
    /// the next attempt's output comes after it.
    ///
    /// Fails if the database is still locked, and can then be repeated. Output that cannot be
    /// written for another reason is dropped: it must not keep the job from ending.
    pub(super) fn save_last_output(&self, job: i64) -> Result<()> {
        loop {
            let last = {
                let mut left = self.last_output()?;
                let first = left.iter().position(|output| output.job == job);
                first.map(|index| left.remove(index))
            };
            let Some(last) = last else {
                return Ok(());
            };
            match self.append_logs(job, last.attempt, &last.rows) {
                Err(error) if is_locked(&error) => {
                    self.last_output()?.insert(0, last);
                    return Err(error);
                }
                Err(error) => {
                    crate::log_line!("buildpool: could not persist live job logs: {error:#}");
                }
                Ok(()) => {}
            }
        }
    }

    pub(crate) fn append_logs(
        &self,
        job: i64,
        attempt: u16,
        rows: &[(&str, String)],
    ) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        self.transaction(|tx| {
            let mut insert=tx.prepare_cached("INSERT INTO job_logs(job_id,attempt,stream,content)
                SELECT ?1,?2,?3,?4 WHERE EXISTS (SELECT 1 FROM jobs WHERE id=?1 AND finished_ms IS NULL)")?;
            for (stream,text) in rows {
                insert.execute(params![job,attempt,stream,text])?;
            }
            Ok(())
        })
    }

    pub(crate) fn logs(&self, job: &JobView, after: i64) -> Result<LogPage> {
        // The job snapshot is read first. A terminal status fences all new writes.
        self.read(|conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT id,attempt,stream,content FROM job_logs
                WHERE job_id=?1 AND id>?2 ORDER BY id LIMIT 65",
            )?;
            let mut entries = stmt
                .query_map(params![job.id, after], |row| {
                    Ok(LogEntry {
                        cursor: row.get(0)?,
                        attempt: row.get(1)?,
                        stream: row.get(2)?,
                        text: row.get(3)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let complete = entries.len() <= 64;
            entries.truncate(64);
            Ok(LogPage {
                entries,
                status: job.status.clone(),
                complete: complete && job.is_terminal(),
            })
        })
    }
}
