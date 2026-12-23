use super::{
    database::{Database, timestamp_ms},
    engine_faults,
};
use crate::{fleet::FleetMembership, queue::now_ms};
use anyhow::Result;
use rusqlite::{Connection, OptionalExtension, params};
use std::collections::HashSet;

mod maintenance;
mod rollout;

pub(crate) fn activity(conn: &Connection, name: &str) -> Result<()> {
    conn.execute(
        "INSERT INTO workers(name,activity_ms) VALUES(?1,?2) ON CONFLICT(name) DO UPDATE SET activity_ms=excluded.activity_ms",
        params![name, timestamp_ms(now_ms())],
    )?;
    Ok(())
}

/// Lease a free slot under controller admission rules: gates, drain,
/// maintenance pause, fleet runtime readiness and engine faults. A pull claim
/// passes its job.
pub(crate) fn take_slot(
    tx: &Connection,
    name: &str,
    count: u16,
    excluded: &[u16],
    fleet: Option<&FleetMembership>,
    (job, now): (Option<i64>, u64),
) -> Result<Option<u16>> {
    let blocked: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM gates WHERE name=?1)
         OR EXISTS(SELECT 1 FROM workers WHERE name=?1 AND draining)
         OR EXISTS(SELECT 1 FROM worker_maintenance WHERE worker=?1 AND paused_ms IS NOT NULL)",
        [name],
        |row| row.get(0),
    )?;
    if blocked || !super::fleet_runtime::eligible(tx, name, fleet)? {
        return Ok(None);
    }
    let Some(slot) = free_slot(tx, name, count, excluded, now)? else {
        return Ok(None);
    };
    tx.execute(
        "INSERT INTO leases(worker,slot,job_id) VALUES(?1,?2,?3)",
        params![name, slot, job],
    )?;
    activity(tx, name)?;
    Ok(Some(slot))
}

/// The slot of `name` that the next job gets, if one is free: the lowest one
/// without an engine fault on record, or else the lowest one.
pub(super) fn free_slot(
    conn: &Connection,
    name: &str,
    count: u16,
    excluded: &[u16],
    now: u64,
) -> Result<Option<u16>> {
    let occupied = occupied(conn, name, count, now)?;
    let faulty = engine_faults::slots(conn, name)?;
    Ok((1..=count)
        .filter(|slot| !excluded.contains(slot) && !occupied.contains(slot))
        .min_by_key(|slot| (faulty.contains(slot), *slot)))
}

/// The first `count` slots that take no new job: leased ones, and those whose
/// engine was found unusable a moment ago.
fn occupied(conn: &Connection, name: &str, count: u16, now: u64) -> Result<HashSet<u16>> {
    let mut slots = conn
        .prepare("SELECT slot FROM leases WHERE worker=?1 AND slot<=?2")?
        .query_map(params![name, count], |row| row.get(0))?
        .collect::<rusqlite::Result<HashSet<_>>>()?;
    for cooling in engine_faults::active(conn, name, now)? {
        match cooling.slot {
            None => slots.extend(1..=count),
            Some(slot) if slot <= count => {
                slots.insert(slot);
            }
            Some(_) => {}
        }
    }
    Ok(slots)
}

impl Database {
    pub(crate) fn gate(&self, name: &str) -> Result<bool> {
        self.transaction(|tx| Ok(tx.execute(
            "INSERT OR IGNORE INTO gates(name) SELECT ?1
             WHERE NOT EXISTS(SELECT 1 FROM leases WHERE worker=?1)
             AND NOT EXISTS(SELECT 1 FROM worker_maintenance WHERE worker=?1 AND paused_ms IS NOT NULL)",
            [name],
        )? == 1))
    }

    pub(crate) fn release_gate(&self, name: &str) -> Result<()> {
        self.read(|conn| {
            conn.execute("DELETE FROM gates WHERE name=?1", [name])?;
            Ok(())
        })
    }

    pub(crate) fn lease(&self, name: &str, count: u16, excluded: &[u16]) -> Result<Option<u16>> {
        self.lease_for_worker(name, count, excluded, None)
    }

    pub(crate) fn lease_for_worker(
        &self,
        name: &str,
        count: u16,
        excluded: &[u16],
        fleet: Option<&FleetMembership>,
    ) -> Result<Option<u16>> {
        self.transaction(|tx| take_slot(tx, name, count, excluded, fleet, (None, now_ms())))
    }

    pub(crate) fn release_slot(&self, name: &str, slot: u16) -> Result<()> {
        self.transaction(|tx| {
            tx.execute(
                "INSERT INTO worker_runtime_normal_release(worker,slot) SELECT ?1,?2 WHERE EXISTS (
                    SELECT 1 FROM worker_runtime_rollout WHERE worker=?1 AND observed_runtime_sha256 IS NULL
                )",
                params![name, slot],
            )?;
            tx.execute(
                "DELETE FROM leases WHERE worker=?1 AND slot=?2",
                params![name, slot],
            )?;
            tx.execute(
                "DELETE FROM worker_runtime_normal_release WHERE worker=?1 AND slot=?2",
                params![name, slot],
            )?;
            activity(tx, name)
        })
    }

    pub(crate) fn occupied(&self, name: &str, slots: u16) -> Result<u32> {
        self.read(|conn| Ok(u32::try_from(occupied(conn, name, slots, now_ms())?.len())?))
    }

    pub(crate) fn worker_flags(&self, name: &str) -> Result<(bool, bool)> {
        self.read(|conn| {
            Ok(conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM workers WHERE name=?1 AND draining)
                 OR EXISTS(SELECT 1 FROM worker_maintenance WHERE worker=?1 AND paused_ms IS NOT NULL),
                 EXISTS(SELECT 1 FROM workers WHERE name=?1 AND retiring)",
                [name],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?)
        })
    }

    pub(crate) fn set_draining(&self, name: &str, retiring: bool) -> Result<()> {
        self.read(|conn| {
            conn.execute(
                "INSERT INTO workers(name,activity_ms,draining,retiring) VALUES(?1,?2,1,?3)
                 ON CONFLICT(name) DO UPDATE SET draining=1,retiring=workers.retiring OR excluded.retiring",
                params![name,timestamp_ms(now_ms()),retiring],
            )?;
            Ok(())
        })
    }

    /// The worker is about to start again, with new engines.
    pub(crate) fn clear_draining(&self, name: &str) -> Result<()> {
        self.transaction(|tx| {
            tx.execute(
                "UPDATE workers SET draining=0,retiring=0 WHERE name=?1",
                [name],
            )?;
            engine_faults::forget(tx, name)
        })
    }

    pub(crate) fn touch(&self, name: &str) -> Result<()> {
        self.read(|conn| activity(conn, name))
    }

    pub(crate) fn idle_ms(&self, name: &str) -> Result<u64> {
        self.transaction(|tx| {
            let now = now_ms();
            tx.execute(
                "INSERT OR IGNORE INTO workers(name,activity_ms) VALUES(?1,?2)",
                params![name, timestamp_ms(now)],
            )?;
            let activity: i64 = tx.query_row(
                "SELECT activity_ms FROM workers WHERE name=?1",
                [name],
                |row| row.get(0),
            )?;
            Ok(now.saturating_sub(u64::try_from(activity)?))
        })
    }

    pub(crate) fn state(&self, key: &str) -> Result<Option<Vec<u8>>> {
        self.read(|conn| {
            Ok(conn
                .query_row(
                    "SELECT value FROM controller_state WHERE key=?1",
                    [key],
                    |r| r.get(0),
                )
                .optional()?)
        })
    }

    pub(crate) fn save_state(&self, key: &str, value: &[u8]) -> Result<()> {
        self.read(|conn| {
            conn.execute(
                "INSERT INTO controller_state(key,value) VALUES(?1,?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                params![key,value],
            )?;
            Ok(())
        })
    }
}
