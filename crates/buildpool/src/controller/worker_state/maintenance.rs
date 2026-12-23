use super::{Database, timestamp_ms};
use crate::{
    controller::{EngineFault, WorkerMaintenance, engine_faults},
    queue::now_ms,
};
use anyhow::Result;
use rusqlite::{Connection, OptionalExtension, params};
use std::num::NonZeroU32;

pub(super) fn status(conn: &Connection, worker: &str) -> Result<WorkerMaintenance> {
    let (generation, paused_since_ms): (Option<NonZeroU32>, Option<i64>) = conn
        .query_row(
            "SELECT generation,paused_ms FROM worker_maintenance WHERE worker=?1",
            [worker],
            |row| Ok((NonZeroU32::new(row.get(0)?), row.get(1)?)),
        )
        .optional()?
        .unwrap_or_default();
    let (leases, lifecycle_busy, provider_draining, provider_retiring, requires_verification): (
        i64,
        bool,
        bool,
        bool,
        bool,
    ) = conn.query_row(
        "SELECT
                (SELECT count(*) FROM leases WHERE worker=?1),
                EXISTS(SELECT 1 FROM gates WHERE name=?1),
                EXISTS(SELECT 1 FROM workers WHERE name=?1 AND draining),
                EXISTS(SELECT 1 FROM workers WHERE name=?1 AND retiring),
                EXISTS(SELECT 1 FROM worker_runtime_rollout AS runtime
                       JOIN worker_maintenance AS maintenance USING(worker,generation)
                       WHERE maintenance.worker=?1 AND maintenance.paused_ms IS NOT NULL
                         AND runtime.requires_drain_verification)",
        [worker],
        |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
            ))
        },
    )?;
    let (session_cooldowns, engine_cooldowns) = engine_faults::active(conn, worker, now_ms())?
        .into_iter()
        .partition(|cooldown| cooldown.fault == EngineFault::Occupied);
    Ok(WorkerMaintenance {
        worker: worker.into(),
        generation,
        paused_since_ms,
        leases,
        lifecycle_busy,
        provider_draining,
        provider_retiring,
        safe_to_stop: paused_since_ms.is_some()
            && leases == 0
            && !lifecycle_busy
            && !provider_draining
            && !provider_retiring
            && !requires_verification,
        engine_cooldowns,
        session_cooldowns,
    })
}

pub(super) fn pause_available(current: &WorkerMaintenance, generation: NonZeroU32) -> bool {
    current.generation < Some(generation)
        && current.paused_since_ms.is_none()
        && !current.lifecycle_busy
        && !current.provider_draining
        && !current.provider_retiring
}

pub(super) fn record_pause(
    conn: &Connection,
    worker: &str,
    generation: NonZeroU32,
    now: u64,
) -> Result<()> {
    conn.execute(
        "INSERT INTO worker_maintenance(worker,generation,paused_ms) VALUES (?1,?2,?3)
         ON CONFLICT(worker) DO UPDATE SET generation=excluded.generation,paused_ms=excluded.paused_ms",
        params![worker, generation.get(), timestamp_ms(now)],
    )?;
    Ok(())
}

impl Database {
    pub(crate) fn worker_maintenance(&self, worker: &str) -> Result<WorkerMaintenance> {
        self.read(|conn| status(conn, worker))
    }

    pub(crate) fn change_worker_maintenance(
        &self,
        worker: &str,
        generation: NonZeroU32,
        pause: bool,
        now: u64,
    ) -> Result<Option<WorkerMaintenance>> {
        let changed = self.transaction(|tx| {
            let current = status(tx, worker)?;
            if current.generation == Some(generation)
                && super::rollout::registered(tx, worker, generation)?
            {
                return Ok(None);
            }
            if pause {
                if current.generation == Some(generation) && current.paused_since_ms.is_some() {
                    return Ok(Some(current));
                }
                if !pause_available(&current, generation) {
                    return Ok(None);
                }
                record_pause(tx, worker, generation, now)?;
            } else {
                if current.generation != Some(generation) {
                    return Ok(None);
                }
                tx.execute(
                    "UPDATE worker_maintenance SET paused_ms=NULL WHERE worker=?1",
                    [worker],
                )?;
                // The operator says that the worker is fine.
                engine_faults::forget(tx, worker)?;
            }
            Ok(Some(status(tx, worker)?))
        })?;
        if changed.is_some() {
            self.notify().notify_waiters();
        }
        Ok(changed)
    }

    pub(crate) fn worker_maintenance_paused(&self, worker: &str) -> Result<bool> {
        self.read(|conn| {
            Ok(conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM worker_maintenance
                               WHERE worker=?1 AND paused_ms IS NOT NULL)",
                [worker],
                |row| row.get(0),
            )?)
        })
    }
}
