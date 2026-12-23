//! The clock that pull leases are judged by. Their deadlines are stored as
//! wall-clock times, but a running controller counts time since boot, which
//! nobody can set.
use super::timestamp_ms;
use crate::{boot_clock::since_boot_ms, queue::now_ms};
use anyhow::Result;
use rusqlite::{Connection, Transaction, params};

/// `controller_state` key of the wall-clock time minus the time since boot
/// that the stored deadlines are based on.
const OFFSET: &str = "pull-clock";

/// How far the wall clock may move away from the lease clock before the
/// deadlines follow it. Leases are exact either way. Following keeps the
/// deadlines close to the wall-clock time that the next controller compares
/// them with, and the tolerance saves a write per reading.
const DRIFT_MS: i64 = 1_000;

#[derive(Clone, Copy)]
pub(crate) struct Reading {
    /// The wall-clock time.
    pub(super) wall: u64,
    /// The time since boot.
    pub(super) boot: u64,
}

/// Read once per transaction. `offset` is the wall-clock time minus the time
/// since boot that the stored deadlines are based on.
pub(crate) trait Clock {
    fn read(self, offset: i64) -> Result<Reading>;
}

#[derive(Clone, Copy)]
pub(crate) struct SystemClock;

impl Clock for SystemClock {
    fn read(self, _: i64) -> Result<Reading> {
        Ok(Reading {
            wall: now_ms(),
            boot: since_boot_ms()?,
        })
    }
}

/// A wall clock that nobody sets, so the time since boot advances with it.
#[cfg(test)]
impl<F: FnOnce() -> u64> Clock for F {
    fn read(self, offset: i64) -> Result<Reading> {
        let wall = self();
        let boot = u64::try_from(timestamp_ms(wall) - offset)?;
        Ok(Reading { wall, boot })
    }
}

/// The time of a transaction.
pub(super) struct Now {
    /// For history and queue deadlines.
    pub(super) wall: u64,
    /// For leases: what `expires_ms` is compared with.
    pub(super) lease_now: u64,
}

/// Records the times that the stored deadlines are based on.
pub(super) fn base(tx: &Transaction<'_>, wall: u64, boot: u64) -> Result<()> {
    tx.execute(
        "INSERT INTO controller_state(key,value) VALUES(?1,?2)
         ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        params![OFFSET, timestamp_ms(wall) - timestamp_ms(boot)],
    )?;
    Ok(())
}

fn offset(conn: &Connection) -> Result<i64> {
    Ok(conn.query_row(
        "SELECT value FROM controller_state WHERE key=?1",
        [OFFSET],
        |row| row.get(0),
    )?)
}

/// What the stored deadlines are compared with, for a caller that cannot write.
pub(super) fn lease_now(conn: &Connection, clock: impl Clock) -> Result<u64> {
    let offset = offset(conn)?;
    let Reading { boot, .. } = clock.read(offset)?;
    Ok(u64::try_from(timestamp_ms(boot) + offset)?)
}

/// Reads the clock. If the wall clock was set, moves every deadline with it, so
/// that each lease keeps the time it had left.
pub(super) fn read(tx: &Transaction<'_>, clock: impl Clock) -> Result<Now> {
    let offset = offset(tx)?;
    let Reading { wall, boot } = clock.read(offset)?;
    let lease_now = timestamp_ms(boot) + offset;
    let step = timestamp_ms(wall) - lease_now;
    if step.abs() < DRIFT_MS {
        let lease_now = u64::try_from(lease_now)?;
        return Ok(Now { wall, lease_now });
    }
    // A fenced lease is over at any time and stays at zero.
    tx.execute(
        "UPDATE pull_jobs SET expires_ms=expires_ms+?1 WHERE expires_ms>0",
        [step],
    )?;
    base(tx, wall, boot)?;
    Ok(Now {
        wall,
        lease_now: wall,
    })
}
