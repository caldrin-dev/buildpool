use super::{
    Database,
    maintenance::{pause_available, record_pause, status},
};
use crate::controller::{
    WorkerDrainVerification, WorkerRuntimeObservation, WorkerRuntimeOutcome, WorkerRuntimePlan,
    WorkerRuntimeRollout, engine_faults,
};
use anyhow::Result;
use rusqlite::{Connection, OptionalExtension, params};
use std::num::NonZeroU32;

pub(super) fn registered(conn: &Connection, worker: &str, generation: NonZeroU32) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM worker_runtime_rollout WHERE worker=?1 AND generation=?2)",
        params![worker, generation.get()],
        |row| row.get(0),
    )?)
}

fn rollout(
    conn: &Connection,
    worker: &str,
    generation: NonZeroU32,
) -> Result<Option<WorkerRuntimeRollout>> {
    let maintenance = status(conn, worker)?;
    if maintenance.generation != Some(generation) {
        return Ok(None);
    }
    let result = conn
        .query_row(
            "SELECT previous_runtime_sha256,expected_runtime_sha256,observed_runtime_sha256,
                    requires_drain_verification,drain_verification_id
             FROM worker_runtime_rollout WHERE worker=?1 AND generation=?2",
            params![worker, generation.get()],
            |row| {
                Ok(WorkerRuntimeRollout {
                    maintenance,
                    plan: WorkerRuntimePlan {
                        previous_runtime_sha256: row.get(0)?,
                        expected_runtime_sha256: row.get(1)?,
                    },
                    observed_runtime_sha256: row.get(2)?,
                    requires_drain_verification: row.get(3)?,
                    drain_verification_id: row.get(4)?,
                })
            },
        )
        .optional()?;
    Ok(result)
}

impl Database {
    pub(crate) fn worker_runtime_rollout(
        &self,
        worker: &str,
        generation: NonZeroU32,
    ) -> Result<Option<WorkerRuntimeRollout>> {
        self.read(|conn| rollout(conn, worker, generation))
    }

    pub(crate) fn begin_worker_runtime_rollout(
        &self,
        worker: &str,
        generation: NonZeroU32,
        plan: &WorkerRuntimePlan,
        now: u64,
    ) -> Result<Option<WorkerRuntimeRollout>> {
        let changed = self.transaction(|tx| {
            if let Some(current) = rollout(tx, worker, generation)? {
                return Ok((&current.plan == plan).then_some(current));
            }
            if !pause_available(&status(tx, worker)?, generation) {
                return Ok(None);
            }
            let last_observed: Option<String> = tx
                .query_row(
                    "SELECT observed_runtime_sha256 FROM worker_runtime_rollout
                     WHERE worker=?1 AND observed_runtime_sha256 IS NOT NULL",
                    [worker],
                    |row| row.get(0),
                )
                .optional()?;
            if last_observed.is_some_and(|known| known != plan.previous_runtime_sha256) {
                return Ok(None);
            }
            record_pause(tx, worker, generation, now)?;
            tx.execute(
                "INSERT INTO worker_runtime_rollout(worker,generation,previous_runtime_sha256,expected_runtime_sha256)
                 VALUES (?1,?2,?3,?4)
                 ON CONFLICT(worker) DO UPDATE SET
                    generation=excluded.generation,
                    previous_runtime_sha256=excluded.previous_runtime_sha256,
                    expected_runtime_sha256=excluded.expected_runtime_sha256,
                    observed_runtime_sha256=NULL,
                    requires_drain_verification=0,
                    drain_verification_id=NULL",
                params![
                    worker,
                    generation.get(),
                    plan.previous_runtime_sha256,
                    plan.expected_runtime_sha256
                ],
            )?;
            rollout(tx, worker, generation)
        })?;
        if changed.is_some() {
            self.notify().notify_waiters();
        }
        Ok(changed)
    }

    pub(crate) fn finish_worker_runtime_rollout(
        &self,
        worker: &str,
        generation: NonZeroU32,
        observation: &WorkerRuntimeObservation,
    ) -> Result<Option<WorkerRuntimeRollout>> {
        let changed = self.transaction(|tx| {
            let Some(current) = rollout(tx, worker, generation)? else {
                return Ok(None);
            };
            let expected = match observation.outcome {
                WorkerRuntimeOutcome::Activate => &current.plan.expected_runtime_sha256,
                WorkerRuntimeOutcome::Rollback => &current.plan.previous_runtime_sha256,
            };
            if expected != &observation.observed_runtime_sha256 {
                return Ok(None);
            }
            if let Some(observed) = &current.observed_runtime_sha256 {
                return Ok((observed == expected).then_some(current));
            }
            if !current.maintenance.safe_to_stop {
                return Ok(None);
            }
            tx.execute(
                "UPDATE worker_runtime_rollout SET observed_runtime_sha256=?2 WHERE worker=?1",
                params![worker, expected],
            )?;
            tx.execute(
                "UPDATE worker_maintenance SET paused_ms=NULL WHERE worker=?1",
                [worker],
            )?;
            // The verified runtime comes with new engines.
            engine_faults::forget(tx, worker)?;
            rollout(tx, worker, generation)
        })?;
        if changed.is_some() {
            self.notify().notify_waiters();
        }
        Ok(changed)
    }

    pub(crate) fn verify_worker_runtime_drain(
        &self,
        worker: &str,
        generation: NonZeroU32,
        verification: &WorkerDrainVerification,
    ) -> Result<Option<WorkerRuntimeRollout>> {
        self.transaction(|tx| {
            let Some(current) = rollout(tx, worker, generation)? else {
                return Ok(None);
            };
            let maintenance = &current.maintenance;
            if current.plan.previous_runtime_sha256 != verification.observed_runtime_sha256
                || maintenance.paused_since_ms.is_none()
                || maintenance.leases != 0
                || maintenance.lifecycle_busy
                || maintenance.provider_draining
                || maintenance.provider_retiring
            {
                return Ok(None);
            }
            if !current.requires_drain_verification {
                return Ok(
                    (current.drain_verification_id.as_ref() == Some(&verification.evidence_id))
                        .then_some(current),
                );
            }
            tx.execute(
                "UPDATE worker_runtime_rollout SET requires_drain_verification=0,drain_verification_id=?2
                 WHERE worker=?1",
                params![worker, verification.evidence_id],
            )?;
            rollout(tx, worker, generation)
        })
    }
}
