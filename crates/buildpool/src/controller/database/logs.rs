use super::{Database, JobView};
use crate::controller::{LogEntry, LogPage};
use anyhow::Result;
use rusqlite::params;

impl Database {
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
