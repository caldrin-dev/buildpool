//! Engines of leased AWS slots that a pull agent found dead or occupied.
//!
//! The controller has no route to a leased engine, so it learns this only from
//! the agent that leased it, which reports an engine that did not answer during
//! its whole setup wait. That worker takes no new lease for [`COOLDOWN_MS`], or
//! until an operator resumes it from a maintenance pause. Nothing here stops or
//! replaces an instance: its slots count as occupied meanwhile, so scaling,
//! demand and idle stop act as they do for a busy worker.
//!
//! An engine that still ran an earlier session after the job's whole wait for
//! it serves one slot and answers. Only that slot takes no new lease then.
//!
//! An agent whose own network is broken finds every engine dead. What limits
//! the damage is written down at [`report`].
use super::{EngineCooldown, EngineFault, database::timestamp_ms, pull::Remote};
use anyhow::Result;
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use std::collections::HashSet;

/// How long an engine found dead gets no job. Retrying one costs a job up to
/// ten minutes, and a wrong report costs the pool a worker for this long. It
/// also outlasts the session of a vanished client on a worker that drops the
/// connection after about 15 minutes, as the report comes minutes after that
/// client was last heard.
pub(super) const COOLDOWN_MS: u64 = 15 * 60 * 1000;

/// A worker found dead is tried after the others until one of its engines
/// answers, or for this long. So is a slot with a fault, until a job works on
/// it. An instance that is gone leaves its row behind.
const REMEMBERED_MS: u64 = 24 * 60 * 60 * 1000;

/// One row per slot whose engine was unusable. `shared` means that every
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

/// Every slot, or whole worker, that takes no new lease at `now`, with the
/// reason, for a job that waited for one in vain.
pub(super) fn paused(conn: &Connection, now: u64) -> Result<Option<String>> {
    let mut stmt = conn.prepare_cached(
        "SELECT DISTINCT CASE WHEN whole THEN 'all slots' ELSE 'slot '||slot END
             ||' of '||worker||' ('||fault||')'
         FROM engine_faults WHERE at_ms>?1 AND at_ms<=?2 ORDER BY worker,slot",
    )?;
    let places = stmt
        .query_map([since(now), timestamp_ms(now)], |row| row.get(0))?
        .collect::<rusqlite::Result<Vec<String>>>()?;
    Ok((!places.is_empty()).then(|| places.join(", ")))
}

/// Whether all of `worker` was found dead and no job has worked there since, or
/// `slot`, which the worker would give next, has a fault on record.
pub(super) fn suspect(conn: &Connection, worker: &str, slot: Option<u16>) -> Result<bool> {
    Ok(conn
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM engine_faults
             WHERE worker=?1 AND (whole OR slot=?2))",
        )?
        .query_row(params![worker, slot], |row| row.get(0))?)
}

/// The slots of `worker` with a fault on record, also after its cool-down.
pub(super) fn slots(conn: &Connection, worker: &str) -> Result<HashSet<u16>> {
    Ok(conn
        .prepare_cached("SELECT slot FROM engine_faults WHERE worker=?1")?
        .query_map([worker], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

/// A command ended with a result on this slot, so its engine works, and so
/// does the host. Only another engine of the same host may still be dead, or
/// have an earlier session.
pub(super) fn answered(conn: &Connection, worker: &str, slot: u16) -> Result<()> {
    conn.execute(
        "DELETE FROM engine_faults WHERE worker=?1 AND (shared OR slot=?2 OR fault=?3)",
        params![worker, slot, EngineFault::Unanswered.name()],
    )?;
    conn.execute("UPDATE engine_faults SET whole=0 WHERE worker=?1", [worker])?;
    Ok(())
}

/// Drops reports too old to matter, and those from the future: the clock was set
/// back, and they must not count again once it gets there.
pub(super) fn prune(conn: &Connection, now: u64) -> Result<()> {
    conn.execute(
        "DELETE FROM engine_faults WHERE at_ms<=?1 OR at_ms>?2",
        [
            timestamp_ms(now.saturating_sub(REMEMBERED_MS)),
            timestamp_ms(now),
        ],
    )?;
    Ok(())
}

/// The worker starts afresh.
pub(super) fn forget(conn: &Connection, worker: &str) -> Result<()> {
    conn.execute("DELETE FROM engine_faults WHERE worker=?1", [worker])?;
    Ok(())
}

/// Records that `reporter` leased `remote` for `job` and could not use its
/// engine. Returns what was decided, for the log.
///
/// The caller has checked that the lease is live and that `remote` is what the
/// controller leased, so an agent can speak only of that slot. An engine with an
/// earlier session answered, so the worker and the agent's network work: that
/// one slot cools down, whatever happens on the others. For an engine found
/// dead, a healthy worker is protected in two ways:
///
/// - A job that got a result on the worker since this lease began proves the
///   host works. Then at most this one slot cools down, and only if it has an
///   engine of its own and the host itself refused the connection.
/// - No answer at all may mean that the agent's own network is broken. Such
///   reports by one agent identity cool down one worker at a time. Each further
///   one takes a job that the identity leased after the last such report and
///   finished on another AWS worker.
///
/// A refusal or an earlier session has no such limit, so an agent is trusted not
/// to invent one.
pub(super) fn report(
    tx: &Transaction<'_>,
    reporter: &str,
    job: i64,
    remote: &Remote,
    fault: EngineFault,
    now: u64,
) -> Result<String> {
    prune(tx, now)?;
    let worker = &remote.worker;
    let shared = remote.slot_resources.is_none();
    let unanswered = fault == EngineFault::Unanswered;
    let occupied = fault == EngineFault::Occupied;
    let found = format!(
        "job {job}: {reporter} {} on slot {} of {worker} ({})",
        if occupied {
            "found an earlier session"
        } else {
            "got no engine"
        },
        remote.slot,
        fault.name()
    );
    // An engine with an earlier session answered, which is proof enough.
    let works = occupied
        || tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM jobs
                 WHERE finished_ms>=(SELECT started_ms FROM jobs WHERE id=?1)
                 AND CASE WHEN json_valid(result) THEN json_extract(result,'$.worker')=?2 END)",
            params![job, worker],
            |row| row.get(0),
        )?;
    if works && !occupied && (shared || unanswered) {
        return Ok(format!(
            "{found}, but another job finished there meanwhile; still leasing it"
        ));
    }
    if unanswered && let Some(other) = unproven(tx, reporter, worker, now)? {
        return Ok(format!(
            "{found}, nor any on {other}, so its own network may be broken; \
             still leasing {worker}"
        ));
    }
    let whole = !works;
    tx.execute(
        "INSERT OR REPLACE INTO engine_faults(worker,slot,fault,reporter,shared,whole,at_ms)
         VALUES(?1,?2,?3,?4,?5,?6,?7)",
        params![
            worker,
            remote.slot,
            fault.name(),
            reporter,
            shared,
            whole,
            timestamp_ms(now)
        ],
    )?;
    let scope = if whole { "that worker" } else { "that slot" };
    Ok(format!(
        "{found}; not leasing {scope} for {} minutes",
        COOLDOWN_MS / 60_000
    ))
}

/// A worker other than `worker` that cools down because it did not answer
/// `reporter`, which has not shown since then that its own network works. A job
/// leased earlier may have ended just before that network broke.
fn unproven(
    tx: &Transaction<'_>,
    reporter: &str,
    worker: &str,
    now: u64,
) -> Result<Option<String>> {
    Ok(tx
        .query_row(
            "SELECT worker FROM engine_faults AS silent
             WHERE reporter=?1 AND worker<>?2 AND fault=?3 AND at_ms>?4
             AND NOT EXISTS(SELECT 1 FROM jobs JOIN pull_jobs p ON p.job_id=jobs.id
                 WHERE p.worker=?1 AND p.remote IS NOT NULL
                 AND jobs.started_ms>silent.at_ms AND CASE WHEN json_valid(jobs.result)
                     THEN json_extract(jobs.result,'$.worker')<>?2 END)
             LIMIT 1",
            params![reporter, worker, EngineFault::Unanswered.name(), since(now)],
            |row| row.get(0),
        )
        .optional()?)
}

#[cfg(test)]
mod tests;
