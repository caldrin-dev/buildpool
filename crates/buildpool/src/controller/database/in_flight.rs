//! How many jobs the controller has in flight, against its `max-in-flight` limit.
//!
//! The limit is about jobs that have a slot. Jobs that only wait for one are bounded for each
//! kind of job, so that many of one kind do not keep another kind in the queue.
use super::{Database, maintenance};
use anyhow::Result;
use rusqlite::{Connection, Transaction};

#[cfg(test)]
mod tests;

/// What decides which slots a controller job can use, as text. A macOS job can use only the
/// workers that have its image. Evaluated for a row of `jobs`; a row that does not parse gets a
/// kind of its own, because `claim` fails it at once.
pub(super) const KIND: &str = "
    CASE WHEN json_valid(request) THEN json_array(
        json_extract(request, '$.platform'),
        json_extract(request, '$.provider'),
        json_extract(request, '$.spot'),
        CASE WHEN json_extract(request, '$.platform') = 'darwin/arm64' AND json_valid(spec)
             THEN json_extract(spec, '$.job.container.value') END
    ) ELSE '' END";

/// The jobs that have run on a slot and have not ended, the pull jobs included.
fn running(conn: &Connection) -> Result<usize> {
    let count: i64 = conn.query_row(
        "SELECT count(*) FROM jobs WHERE status IN ('running','cancelling')",
        [],
        |row| row.get(0),
    )?;
    Ok(usize::try_from(count)?)
}

/// The slots of controller jobs that are still connecting to their worker.
fn connecting(conn: &Connection) -> Result<usize> {
    let count: i64 = conn.query_row(
        "SELECT count(*) FROM leases WHERE job_id IS NULL",
        [],
        |row| row.get(0),
    )?;
    Ok(usize::try_from(count)?)
}

/// The claimed jobs of each kind that wait for a slot or connect to a worker.
fn scheduling(conn: &Connection) -> Result<Vec<(String, usize)>> {
    let mut stmt = conn.prepare(&format!(
        "SELECT {KIND} AS kind, count(*) FROM jobs WHERE status='scheduling' GROUP BY kind"
    ))?;
    let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get::<_, i64>(1)?)))?;
    rows.map(|row| {
        let (kind, count) = row?;
        Ok((kind, usize::try_from(count)?))
    })
    .collect()
}

/// The kinds of which no more jobs may be claimed now, as a JSON array, or `None` while
/// admission is paused. A job is claimed if the running jobs and those of its own kind leave it
/// room, so at most `limit` jobs of a kind wait. One job of each kind is claimed even without
/// room: otherwise a younger job of another kind that already waits would get the next room.
pub(super) fn full_kinds(tx: &Transaction<'_>, limit: usize) -> Result<Option<String>> {
    if maintenance::admission_paused(tx)? {
        return Ok(None);
    }
    let room = limit.saturating_sub(running(tx)?).max(1);
    let full: Vec<_> = scheduling(tx)?
        .into_iter()
        .filter_map(|(kind, count)| (count >= room).then_some(kind))
        .collect();
    Ok(Some(serde_json::to_string(&full)?))
}

/// Whether a pull job may start. It leaves room for the waiting controller jobs of the kind
/// that has the most of them, and for at least one next to those that connect, so that agents
/// that keep polling do not shut those out. If those
/// jobs were `served`, so that none of them can use a free slot now, it may take that room too.
pub(super) fn pull_has_room(conn: &Connection, limit: usize, served: bool) -> Result<bool> {
    if maintenance::admission_paused(conn)? {
        return Ok(false);
    }
    let connecting = connecting(conn)?;
    let mut reserved = connecting;
    if !served {
        let counts: Vec<_> = scheduling(conn)?.into_iter().map(|(_, n)| n).collect();
        // The jobs that connect are `scheduling` too. Any other one waits, whatever its kind.
        let one_waits = counts.iter().sum::<usize>() > connecting;
        reserved += usize::from(one_waits);
        reserved = reserved.max(counts.into_iter().max().unwrap_or_default());
    }
    Ok(running(conn)? + reserved < limit)
}

/// How many more jobs may get a slot.
pub(super) fn room(conn: &Connection, limit: usize) -> Result<usize> {
    Ok(limit.saturating_sub(running(conn)? + connecting(conn)?))
}

impl Database {
    /// How many more jobs may get a slot. It holds until the caller releases the lock on
    /// `limit`, which pull claims take too.
    pub(crate) fn room(&self, limit: usize) -> Result<usize> {
        self.read(|conn| room(conn, limit))
    }
}
