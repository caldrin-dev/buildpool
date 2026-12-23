//! Pull leases across controller restarts. An agent runs its job itself, so a
//! lease outlives the controller that granted it.
use super::{LEASE_MS, clock, timestamp_ms};
use crate::queue::milliseconds;
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, Transaction, params};
use std::time::Duration;

/// The jobs that hold a pull lease.
pub(in crate::controller::database) const LEASED: &str =
    "SELECT job_id FROM pull_jobs WHERE expires_ms IS NOT NULL";

/// `controller_state` keys, one per lease that no agent has renewed since a
/// controller started. The value is the time since boot at that start.
const HELD: &str = "pull-held:";

/// Carries every pull lease over to a controller that starts at `now`, the
/// wall-clock time, and `boot`, the time since the machine booted.
///
/// The wall clock may have been set since the recorded deadline was written,
/// so that deadline does not say how long the agent may still run. No renewal
/// has been accepted since this process took the database, so one lease period
/// from its start is always enough.
///
/// A controller that keeps restarting must not start that period over each
/// time, or an agent that is gone would keep its slots. The period therefore
/// counts from the first start after the last renewal, on the clock since
/// boot, which nobody can set. After a reboot that clock reads less than the
/// time that passed, never more, so the period can only get longer.
///
/// A deadline that has passed means that the lease expired or was fenced, or
/// that the clock moved forward. The slots are held all the same, but a new
/// token refuses the agent.
pub(in crate::controller::database) fn restart(
    tx: &Transaction<'_>,
    now: u64,
    boot: u64,
) -> Result<()> {
    // An older controller frees leases without knowing these keys.
    tx.execute(
        &format!(
            "DELETE FROM controller_state WHERE key LIKE ?1||'%'
             AND key NOT IN (SELECT ?1||job_id FROM ({LEASED}))"
        ),
        [HELD],
    )?;
    tx.execute(
        "INSERT INTO controller_state(key,value)
         SELECT ?1||job_id,?2 FROM pull_jobs WHERE expires_ms IS NOT NULL
         ON CONFLICT(key) DO UPDATE SET value=min(value,excluded.value)",
        params![HELD, timestamp_ms(boot)],
    )?;
    tx.execute(
        "UPDATE pull_jobs SET nonce=NULL,token=lower(hex(randomblob(32))) WHERE expires_ms<=?1",
        [timestamp_ms(now)],
    )?;
    tx.execute(
        "UPDATE pull_jobs SET expires_ms=(
             SELECT CASE WHEN ?2-value<?3 THEN ?1+?3-(?2-value) ELSE ?1 END
             FROM controller_state WHERE key=?4||job_id
         ) WHERE expires_ms IS NOT NULL",
        params![
            timestamp_ms(now),
            timestamp_ms(boot),
            timestamp_ms(LEASE_MS),
            HELD
        ],
    )?;
    clock::base(tx, now, boot)
}

/// The agent renewed the lease, or the lease ended.
pub(super) fn clear(tx: &Transaction<'_>, id: i64) -> Result<()> {
    tx.execute(
        "DELETE FROM controller_state WHERE key=?1||?2",
        params![HELD, id],
    )?;
    Ok(())
}

/// Whether no agent has renewed the lease since a controller started.
pub(super) fn held(conn: &Connection, id: i64) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM controller_state WHERE key=?1||?2)",
        params![HELD, id],
        |row| row.get(0),
    )?)
}

/// Milliseconds since the machine booted. Setting the wall clock does not
/// change it. Linux leaves out time spent suspended, which only makes a
/// restarted controller hold a lease for longer.
pub(in crate::controller::database) fn since_boot_ms() -> Result<u64> {
    let mut time = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `time` is a valid timespec that outlives the call.
    let status = unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC_RAW, &mut time) };
    ensure!(
        status == 0,
        "reading the time since boot: {}",
        std::io::Error::last_os_error()
    );
    let seconds = u64::try_from(time.tv_sec).context("time since boot")?;
    let nanos = u32::try_from(time.tv_nsec).context("time since boot")?;
    Ok(milliseconds(Duration::new(seconds, nanos)))
}
