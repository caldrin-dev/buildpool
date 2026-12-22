//! Engines of leased AWS slots that a pull agent found dead.
//!
//! The controller has no route to a leased engine, so it learns this only from
//! the agent that leased it. A worker whose engine did not answer takes no new
//! lease for [`COOLDOWN_MS`]. Nothing here stops or replaces an instance: its
//! slots count as occupied meanwhile, so scaling, demand and idle stop act as
//! they do for a busy worker.
//!
//! An agent whose own network is broken finds every engine dead. What limits
//! the damage is written down at [`report`].
use super::{
    EngineCooldown, EngineFault,
    database::timestamp_ms,
    pull::{LEASE_MS, Remote},
};
use anyhow::Result;
use rusqlite::{Connection, OptionalExtension, Transaction, params};

/// How long an engine found dead gets no job. Retrying one costs a job up to
/// ten minutes, and a wrong report costs the pool a worker for this long.
pub(super) const COOLDOWN_MS: u64 = 15 * 60 * 1000;

/// How recently an agent must have finished a job on another AWS worker to
/// show that its own network works.
const PROOF_MS: u64 = 2 * LEASE_MS;

/// A worker found dead is tried after the others until one of its engines
/// answers, or for this long. An instance that is gone leaves its row behind.
const REMEMBERED_MS: u64 = 24 * 60 * 60 * 1000;

/// One row per slot whose engine did not answer. `shared` means that every
/// slot of the worker uses that engine, and `whole` that no slot of the worker
/// takes a job. `at_ms` is wall-clock time, so a restart changes nothing.
pub(super) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS engine_faults (
    worker TEXT NOT NULL,
    slot INTEGER NOT NULL,
    fault TEXT NOT NULL,
    reporter TEXT NOT NULL,
    shared INTEGER NOT NULL,
    whole INTEGER NOT NULL,
    at_ms INTEGER NOT NULL,
    PRIMARY KEY(worker, slot)
);
";

/// The first moment whose reports still count at `now`. A report from the
/// future counts for nothing, so a clock set back cannot extend a cool-down.
fn since(now: u64) -> i64 {
    timestamp_ms(now.saturating_sub(COOLDOWN_MS))
}

/// The cool-downs that keep slots of `worker` from new leases at `now`.
pub(super) fn active(conn: &Connection, worker: &str, now: u64) -> Result<Vec<EngineCooldown>> {
    let mut stmt = conn.prepare_cached(
        "SELECT slot,whole,fault,reporter,at_ms FROM engine_faults
         WHERE worker=?1 AND at_ms>?2 AND at_ms<=?3 ORDER BY slot",
    )?;
    let rows = stmt.query_map(params![worker, since(now), timestamp_ms(now)], |row| {
        let whole: bool = row.get(1)?;
        let since_ms: i64 = row.get(4)?;
        Ok(EngineCooldown {
            slot: if whole { None } else { Some(row.get(0)?) },
            // Only a newer controller can have stored another name.
            fault: EngineFault::parse(&row.get::<_, String>(2)?).unwrap_or(EngineFault::Unanswered),
            reported_by: row.get(3)?,
            since_ms,
            until_ms: since_ms.saturating_add(timestamp_ms(COOLDOWN_MS)),
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

/// Whether an engine of `worker` was found dead and none has answered since.
pub(super) fn suspect(conn: &Connection, worker: &str) -> Result<bool> {
    Ok(conn
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM engine_faults WHERE worker=?1)")?
        .query_row([worker], |row| row.get(0))?)
}

/// A command ended with a result on this slot, so its engine works, and so
/// does the host. Only another engine of the same host may still be dead.
pub(super) fn answered(conn: &Connection, worker: &str, slot: u16) -> Result<()> {
    conn.execute(
        "DELETE FROM engine_faults WHERE worker=?1 AND (shared OR slot=?2 OR fault=?3)",
        params![worker, slot, EngineFault::Unanswered.name()],
    )?;
    conn.execute(
        "UPDATE engine_faults SET whole=0 WHERE worker=?1",
        [worker],
    )?;
    Ok(())
}

/// The worker starts afresh.
pub(super) fn forget(conn: &Connection, worker: &str) -> Result<()> {
    conn.execute("DELETE FROM engine_faults WHERE worker=?1", [worker])?;
    Ok(())
}

/// Records that `reporter` leased `remote` for `job` and got no answer from its
/// engine. Returns what was decided, for the log.
///
/// The caller has checked that the lease is live and that `remote` is what the
/// controller leased, so an agent can speak only of that slot. A healthy
/// worker is protected in two ways:
///
/// - A job that got a result on the worker since this lease began proves the
///   host works. Then at most this one slot cools down, and only if it has an
///   engine of its own and the host itself refused the connection.
/// - No answer at all may mean that the agent's own network is broken. Such
///   reports by one agent identity cool down one worker at a time, unless the
///   identity has just finished a job on another AWS worker.
pub(super) fn report(
    tx: &Transaction<'_>,
    reporter: &str,
    job: i64,
    remote: &Remote,
    fault: EngineFault,
    now: u64,
) -> Result<String> {
    let worker = &remote.worker;
    let shared = remote.slot_resources.is_none();
    let unanswered = fault == EngineFault::Unanswered;
    let found = format!(
        "job {job}: {reporter} got no engine on slot {} of {worker} ({})",
        remote.slot,
        fault.name()
    );
    let works: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM jobs WHERE result IS NOT NULL
             AND finished_ms>=(SELECT started_ms FROM jobs WHERE id=?1)
             AND json_extract(result,'$.worker')=?2)",
        params![job, worker],
        |row| row.get(0),
    )?;
    if works && (shared || unanswered) {
        return Ok(format!(
            "{found}, but another job finished there meanwhile; still leasing it"
        ));
    }
    if unanswered && !reaches_others(tx, reporter, now)? {
        let other: Option<String> = tx
            .query_row(
                "SELECT worker FROM engine_faults WHERE reporter=?1 AND worker<>?2
                 AND fault=?3 AND at_ms>?4 AND at_ms<=?5 LIMIT 1",
                params![
                    reporter,
                    worker,
                    fault.name(),
                    since(now),
                    timestamp_ms(now)
                ],
                |row| row.get(0),
            )
            .optional()?;
        if let Some(other) = other {
            return Ok(format!(
                "{found}, nor any on {other}, so its own network may be broken; \
                 still leasing {worker}"
            ));
        }
    }
    tx.execute(
        "DELETE FROM engine_faults WHERE at_ms<?1",
        [timestamp_ms(now.saturating_sub(REMEMBERED_MS))],
    )?;
    tx.execute(
        "INSERT OR REPLACE INTO engine_faults(worker,slot,fault,reporter,shared,whole,at_ms)
         VALUES(?1,?2,?3,?4,?5,?6,?7)",
        params![
            worker,
            remote.slot,
            fault.name(),
            reporter,
            shared,
            !works,
            timestamp_ms(now)
        ],
    )?;
    let scope = if works { "that slot" } else { "that worker" };
    Ok(format!(
        "{found}; not leasing {scope} for {} minutes",
        COOLDOWN_MS / 60_000
    ))
}

/// Whether `reporter` finished a job on an AWS worker a moment ago.
fn reaches_others(tx: &Transaction<'_>, reporter: &str, now: u64) -> Result<bool> {
    Ok(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM jobs JOIN pull_jobs p ON p.job_id=jobs.id
             WHERE jobs.result IS NOT NULL AND jobs.finished_ms>=?1
             AND p.worker=?2 AND p.remote IS NOT NULL)",
        params![timestamp_ms(now.saturating_sub(PROOF_MS)), reporter],
        |row| row.get(0),
    )?)
}

#[cfg(test)]
mod tests;
