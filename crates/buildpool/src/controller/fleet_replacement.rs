use super::{Database, fleet_runtime};
use crate::{
    aws::{Group, Member},
    fleet::RECONCILE_GATE,
};
use anyhow::Result;
use rusqlite::{Connection, OptionalExtension, params};
use std::num::NonZeroU32;

pub(super) const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS fleet_capacity_reservation (
    fleet_group TEXT PRIMARY KEY REFERENCES fleet_runtime(fleet_group),
    generation INTEGER NOT NULL,
    desired_floor INTEGER NOT NULL CHECK (desired_floor > 0)
);
CREATE TABLE IF NOT EXISTS fleet_replacement_intent (
    fleet_group TEXT NOT NULL REFERENCES fleet_runtime(fleet_group),
    generation INTEGER NOT NULL,
    instance TEXT NOT NULL,
    worker_generation INTEGER NOT NULL,
    spare_instance TEXT NOT NULL,
    last_request_ms INTEGER,
    finished INTEGER NOT NULL DEFAULT 0 CHECK (finished IN (0,1)),
    PRIMARY KEY(fleet_group,instance)
);
CREATE UNIQUE INDEX IF NOT EXISTS one_fleet_replacement_intent
    ON fleet_replacement_intent(fleet_group) WHERE NOT finished;
CREATE TABLE IF NOT EXISTS fleet_replacement_rejection (
    fleet_group TEXT NOT NULL,
    instance TEXT NOT NULL,
    PRIMARY KEY(fleet_group,instance),
    FOREIGN KEY(fleet_group,instance) REFERENCES fleet_replacement_intent(fleet_group,instance) ON DELETE CASCADE
);
CREATE TRIGGER IF NOT EXISTS guard_worker_fleet_retirement
BEFORE UPDATE OF generation,paused_ms ON worker_maintenance
WHEN OLD.paused_ms IS NOT NULL AND (OLD.generation IS NOT NEW.generation OR NEW.paused_ms IS NULL)
    AND EXISTS (
        SELECT 1 FROM fleet_replacement_intent
        WHERE 'ec2-' || instance=OLD.worker AND worker_generation=OLD.generation
          AND NOT finished AND last_request_ms IS NOT NULL
    )
BEGIN
    SELECT RAISE(ABORT, 'worker retirement is in progress');
END;
CREATE TRIGGER IF NOT EXISTS abandon_unsent_worker_fleet_retirement
AFTER UPDATE OF generation,paused_ms ON worker_maintenance
WHEN OLD.paused_ms IS NOT NULL AND (OLD.generation IS NOT NEW.generation OR NEW.paused_ms IS NULL)
BEGIN
    DELETE FROM fleet_replacement_intent
    WHERE 'ec2-' || instance=OLD.worker AND worker_generation=OLD.generation
      AND NOT finished AND last_request_ms IS NULL;
END;
"#;

#[cfg(test)]
mod tests;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Retirement {
    pub instance: String,
    pub spare_instance: String,
    generation: NonZeroU32,
    worker_generation: NonZeroU32,
    pub definitively_rejected: bool,
}

#[derive(Clone, Copy)]
pub(crate) struct RetirementAttempt {
    at: i64,
    had_prior_request: bool,
}

#[derive(Default)]
pub(crate) struct Replacement {
    pub floor: u32,
    pub retirement: Option<Retirement>,
}

impl Replacement {
    pub(crate) fn minimum_desired(&self, maximum: u32) -> u32 {
        self.floor.min(maximum)
    }

    pub(crate) fn allows_idle_retirement(&self) -> bool {
        self.floor == 0 && self.retirement.is_none()
    }
}

fn approved(conn: &Connection, group: &str, member: &Member) -> Result<Option<String>> {
    let Some(template) = &member.launch_template else {
        return Ok(None);
    };
    if !member.in_service {
        return Ok(None);
    }
    Ok(conn
        .query_row(
            "SELECT approved_sha256 FROM fleet_runtime_members AS member WHERE fleet_group=?1
             AND worker=?2 AND launch_id=?3 AND launch_version=?4 AND approved_sha256 IS NOT NULL
             AND NOT EXISTS(SELECT 1 FROM worker_runtime_rollout
                 WHERE worker=member.worker AND observed_runtime_sha256 IS NOT NULL
                   AND observed_runtime_sha256 IS NOT member.approved_sha256)",
            params![
                group,
                format!("ec2-{}", member.id),
                template.id,
                template.version
            ],
            |row| row.get(0),
        )
        .optional()?)
}

fn can_retire(conn: &Connection, group: &str, actual: &Group, intent: &Retirement) -> Result<bool> {
    if !actual.counts_instances {
        return Ok(false);
    }
    let Some(policy) = fleet_runtime::policy(conn, group)? else {
        return Ok(false);
    };
    if policy.generation != intent.generation || policy.settled_runtime_sha256.is_some() {
        return Ok(false);
    }
    let retired = actual
        .members
        .iter()
        .find(|member| member.id == intent.instance);
    let spare = actual
        .members
        .iter()
        .find(|member| member.id == intent.spare_instance);
    let (Some(retired), Some(spare)) = (retired, spare) else {
        return Ok(false);
    };
    let (Some(previous), Some(replacement)) = (
        approved(conn, group, retired)?,
        approved(conn, group, spare)?,
    ) else {
        return Ok(false);
    };
    if previous == replacement || !policy.allows(&previous) || !policy.allows(&replacement) {
        return Ok(false);
    }
    let removed_worker = format!("ec2-{}", intent.instance);
    let spare_worker = format!("ec2-{}", intent.spare_instance);
    let safe: bool = conn.query_row(
        "SELECT EXISTS(
            SELECT 1 FROM worker_runtime_rollout AS runtime JOIN worker_maintenance AS maintenance USING(worker,generation)
            WHERE runtime.worker=?1 AND runtime.generation=?2 AND maintenance.paused_ms IS NOT NULL
              AND runtime.observed_runtime_sha256 IS NULL AND NOT runtime.requires_drain_verification
              AND runtime.previous_runtime_sha256=?3 AND runtime.expected_runtime_sha256=?4
         ) AND NOT EXISTS(SELECT 1 FROM leases WHERE worker=?1 OR worker=?5)
           AND NOT EXISTS(SELECT 1 FROM gates WHERE name=?1)
           AND NOT EXISTS(SELECT 1 FROM workers WHERE name IN (?1,?5) AND (draining OR retiring))
           AND NOT EXISTS(SELECT 1 FROM worker_maintenance WHERE worker=?5 AND paused_ms IS NOT NULL)",
        params![removed_worker, intent.worker_generation, previous, replacement, spare_worker],
        |row| row.get(0),
    )?;
    if !safe {
        return Ok(false);
    }
    let mut healthy = 0;
    for member in actual
        .members
        .iter()
        .filter(|member| member.id != intent.instance)
    {
        let worker = format!("ec2-{}", member.id);
        let serving: bool = conn.query_row(
            "SELECT NOT EXISTS(SELECT 1 FROM workers WHERE name=?1 AND (draining OR retiring))
             AND NOT EXISTS(SELECT 1 FROM worker_maintenance WHERE worker=?1 AND paused_ms IS NOT NULL)",
            [worker],
            |row| row.get(0),
        )?;
        if serving && approved(conn, group, member)?.is_some_and(|digest| policy.allows(&digest)) {
            healthy += 1;
        }
    }
    Ok(healthy >= actual.min.max(1))
}

fn reconciler_busy(conn: &Connection) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM gates WHERE name=?1)",
        [RECONCILE_GATE],
        |row| row.get(0),
    )?)
}

impl Database {
    pub(super) fn reserve_fleet_capacity(
        &self,
        group: &str,
        generation: NonZeroU32,
        reserve: bool,
        actual: &Group,
        configured_max: u32,
    ) -> Result<bool> {
        self.transaction(|tx| {
            let Some(policy) = fleet_runtime::policy(tx, group)? else {
                return Ok(false);
            };
            if policy.generation != generation {
                return Ok(false);
            }
            let prior: Option<u32> = tx.query_row(
                "SELECT desired_floor FROM fleet_capacity_reservation WHERE fleet_group=?1 AND generation=?2",
                params![group, generation],
                |row| row.get(0),
            ).optional()?;
            if !reserve {
                if reconciler_busy(tx)? {
                    return Ok(prior.is_some());
                }
                tx.execute("DELETE FROM fleet_capacity_reservation WHERE fleet_group=?1", [group])?;
                return Ok(false);
            }
            let ceiling = actual.max.min(configured_max);
            if !actual.counts_instances || policy.settled_runtime_sha256.is_some() || actual.min > ceiling {
                return Ok(false);
            }
            if let Some(floor) = prior {
                return Ok(floor <= ceiling);
            }
            if actual.desired >= ceiling || reconciler_busy(tx)? {
                return Ok(false);
            }
            tx.execute(
                "INSERT INTO fleet_capacity_reservation VALUES (?1,?2,?3)
                 ON CONFLICT(fleet_group) DO UPDATE SET generation=excluded.generation,desired_floor=excluded.desired_floor",
                params![group, generation, actual.desired + 1],
            )?;
            Ok(true)
        })
    }

    pub(super) fn request_fleet_retirement(
        &self,
        group: &str,
        generation: NonZeroU32,
        actual: &Group,
        instance: &str,
        worker_generation: NonZeroU32,
        spare_instance: &str,
    ) -> Result<bool> {
        if instance == spare_instance {
            return Ok(false);
        }
        let intent = Retirement {
            instance: instance.into(),
            spare_instance: spare_instance.into(),
            generation,
            worker_generation,
            definitively_rejected: false,
        };
        self.transaction(|tx| {
            if fleet_runtime::policy(tx, group)?.is_none_or(|policy| policy.generation != generation) {
                return Ok(false);
            }
            let recorded: Option<(NonZeroU32, NonZeroU32, String, bool)> = tx.query_row(
                "SELECT generation,worker_generation,spare_instance,finished FROM fleet_replacement_intent
                 WHERE fleet_group=?1 AND instance=?2",
                params![group, instance],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            ).optional()?;
            if let Some((recorded_generation, recorded_worker, recorded_spare, finished)) = recorded {
                if recorded_generation != generation || recorded_worker != worker_generation {
                    return Ok(false);
                }
                if recorded_spare == spare_instance {
                    return Ok(true);
                }
                if finished || reconciler_busy(tx)? || !can_retire(tx, group, actual, &intent)? {
                    return Ok(false);
                }
                return Ok(tx.execute(
                    "UPDATE fleet_replacement_intent SET spare_instance=?3 WHERE fleet_group=?1 AND instance=?2",
                    params![group, instance, spare_instance],
                )? == 1);
            }
            if reconciler_busy(tx)? || !can_retire(tx, group, actual, &intent)? {
                return Ok(false);
            }
            Ok(tx.execute(
                "INSERT OR IGNORE INTO fleet_replacement_intent
                 (fleet_group,generation,instance,worker_generation,spare_instance) VALUES (?1,?2,?3,?4,?5)",
                params![group, generation, instance, worker_generation, spare_instance],
            )? == 1)
        })
    }

    pub(super) fn fleet_retirement_rejected(
        &self,
        group: &str,
        generation: NonZeroU32,
        instance: &str,
        worker_generation: NonZeroU32,
    ) -> Result<bool> {
        self.read(|conn| {
            Ok(conn.query_row(
                "SELECT EXISTS(
                    SELECT 1 FROM fleet_replacement_intent AS intent
                    JOIN fleet_runtime AS policy USING(fleet_group,generation)
                    JOIN fleet_replacement_rejection AS rejection USING(fleet_group,instance)
                    WHERE intent.fleet_group=?1 AND intent.generation=?2 AND intent.instance=?3
                      AND intent.worker_generation=?4 AND NOT intent.finished
                      AND intent.last_request_ms IS NULL
                 )",
                params![group, generation, instance, worker_generation],
                |row| row.get(0),
            )?)
        })
    }

    pub(crate) fn fleet_replacement(&self, group: &str, actual: &Group) -> Result<Replacement> {
        self.transaction(|tx| {
            let floor: u32 = tx.query_row(
                "SELECT desired_floor FROM fleet_capacity_reservation WHERE fleet_group=?1",
                [group],
                |row| row.get(0),
            ).optional()?.unwrap_or(0);
            let retirement = tx.query_row(
                "SELECT instance,spare_instance,generation,worker_generation,
                        EXISTS(SELECT 1 FROM fleet_replacement_rejection AS rejected
                               WHERE rejected.fleet_group=intent.fleet_group AND rejected.instance=intent.instance)
                 FROM fleet_replacement_intent AS intent WHERE fleet_group=?1 AND NOT finished",
                [group],
                |row| Ok(Retirement {
                    instance: row.get(0)?,
                    spare_instance: row.get(1)?,
                    generation: row.get(2)?,
                    worker_generation: row.get(3)?,
                    definitively_rejected: row.get(4)?,
                }),
            ).optional()?;
            if let Some(intent) = &retirement
                && !actual.members.iter().any(|member| member.id == intent.instance)
            {
                tx.execute(
                    "UPDATE fleet_replacement_intent SET finished=1 WHERE fleet_group=?1 AND instance=?2",
                    params![group, intent.instance],
                )?;
                return Ok(Replacement { floor, retirement: None });
            }
            Ok(Replacement { floor, retirement })
        })
    }

    pub(crate) fn start_replacement_request(
        &self,
        group: &str,
        actual: &Group,
        intent: &Retirement,
        now: i64,
    ) -> Result<Option<RetirementAttempt>> {
        self.transaction(|tx| {
            if !can_retire(tx, group, actual, intent)? {
                return Ok(None);
            }
            let had_prior_request: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM fleet_replacement_intent WHERE fleet_group=?1
                               AND instance=?2 AND last_request_ms IS NOT NULL)",
                params![group, intent.instance],
                |row| row.get(0),
            )?;
            // A lost response is retried only for the same instance ID, without
            // decrementing desired capacity. Wait for provider inventory first.
            let marked = tx.execute(
                "UPDATE fleet_replacement_intent SET last_request_ms=?4
                 WHERE fleet_group=?1 AND instance=?2 AND generation=?3 AND NOT finished
                   AND (last_request_ms IS NULL OR last_request_ms<=?4-30000)
                   AND spare_instance=?5 AND worker_generation=?6
                   AND NOT EXISTS(SELECT 1 FROM fleet_replacement_rejection
                                  WHERE fleet_group=?1 AND instance=?2)",
                params![
                    group,
                    intent.instance,
                    intent.generation,
                    now,
                    intent.spare_instance,
                    intent.worker_generation,
                ],
            )? == 1;
            Ok(marked.then_some(RetirementAttempt {
                at: now,
                had_prior_request,
            }))
        })
    }

    pub(crate) fn reject_replacement_request(
        &self,
        group: &str,
        intent: &Retirement,
        attempt: RetirementAttempt,
    ) -> Result<()> {
        if attempt.had_prior_request {
            // This rejection cannot settle an older request with a lost reply.
            return Ok(());
        }
        self.transaction(|tx| {
            let changed = tx.execute(
                "UPDATE fleet_replacement_intent SET last_request_ms=NULL
                 WHERE fleet_group=?1 AND instance=?2 AND generation=?3 AND NOT finished
                   AND last_request_ms=?4 AND spare_instance=?5 AND worker_generation=?6",
                params![
                    group, intent.instance, intent.generation, attempt.at,
                    intent.spare_instance, intent.worker_generation,
                ],
            )?;
            if changed == 1 {
                tx.execute(
                    "INSERT OR IGNORE INTO fleet_replacement_rejection(fleet_group,instance) VALUES (?1,?2)",
                    params![group, intent.instance],
                )?;
            }
            Ok(())
        })
    }
}
