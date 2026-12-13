use super::Database;
use crate::{
    Config,
    aws::{LaunchTemplate, Member},
    fleet::FleetMembership,
};
use anyhow::Result;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use std::num::NonZeroU32;

#[cfg(test)]
mod tests;

pub(super) const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS fleet_runtime (
    fleet_group TEXT PRIMARY KEY,
    generation INTEGER NOT NULL CHECK (generation > 0),
    current_sha256 TEXT NOT NULL,
    candidate_sha256 TEXT,
    settled_sha256 TEXT
);
CREATE TABLE IF NOT EXISTS fleet_runtime_members (
    worker TEXT PRIMARY KEY,
    fleet_group TEXT NOT NULL REFERENCES fleet_runtime(fleet_group),
    launch_id TEXT,
    launch_version TEXT,
    approved_sha256 TEXT
);
CREATE INDEX IF NOT EXISTS fleet_runtime_members_by_group ON fleet_runtime_members(fleet_group);
"#;

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct FleetRuntimePlan {
    pub current_runtime_sha256: String,
    pub candidate_runtime_sha256: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(super) struct FleetRuntimeStatus {
    pub generation: NonZeroU32,
    pub plan: FleetRuntimePlan,
    pub settled_runtime_sha256: Option<String>,
}

impl FleetRuntimeStatus {
    pub(super) fn allows(&self, digest: &str) -> bool {
        if let Some(settled) = self.settled_runtime_sha256.as_deref() {
            return digest == settled;
        }
        digest == self.plan.current_runtime_sha256
            || self.plan.candidate_runtime_sha256.as_deref() == Some(digest)
    }
}

pub(super) fn policy(conn: &Connection, group: &str) -> Result<Option<FleetRuntimeStatus>> {
    Ok(conn
        .query_row(
            "SELECT generation,current_sha256,candidate_sha256,settled_sha256
             FROM fleet_runtime WHERE fleet_group=?1",
            [group],
            |row| {
                Ok(FleetRuntimeStatus {
                    generation: row.get(0)?,
                    plan: FleetRuntimePlan {
                        current_runtime_sha256: row.get(1)?,
                        candidate_runtime_sha256: row.get(2)?,
                    },
                    settled_runtime_sha256: row.get(3)?,
                })
            },
        )
        .optional()?)
}

fn member_is_known(conn: &Connection, worker: &str) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM fleet_runtime_members WHERE worker=?1)",
        [worker],
        |row| row.get(0),
    )?)
}

pub(super) fn preserves_enrolled_groups(conn: &Connection, contents: &str) -> Result<bool> {
    let mut stmt = conn.prepare("SELECT fleet_group FROM fleet_runtime")?;
    let groups = stmt
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if groups.is_empty() {
        return Ok(true);
    }
    let config = Config::parse(contents)?;
    Ok(config.aws.is_some_and(|aws| {
        groups
            .iter()
            .all(|group| aws.fleets.iter().any(|fleet| &fleet.group == group))
    }))
}

pub(super) fn eligible(
    conn: &Connection,
    worker: &str,
    membership: Option<&FleetMembership>,
) -> Result<bool> {
    let Some(membership) = membership else {
        return Ok(!worker.starts_with("ec2-") || !member_is_known(conn, worker)?);
    };
    let Some(policy) = policy(conn, &membership.group)? else {
        return Ok(!member_is_known(conn, worker)?);
    };
    let Some(launch) = &membership.launch_template else {
        return Ok(false);
    };
    let approved: Option<String> = conn
        .query_row(
            "SELECT approved_sha256 FROM fleet_runtime_members AS member
             WHERE worker=?1 AND fleet_group=?2 AND launch_id=?3 AND launch_version=?4
               AND approved_sha256 IS NOT NULL
               AND NOT EXISTS(SELECT 1 FROM worker_runtime_rollout
                   WHERE worker=member.worker AND observed_runtime_sha256 IS NOT NULL
                     AND observed_runtime_sha256 IS NOT member.approved_sha256)",
            params![worker, membership.group, launch.id, launch.version],
            |row| row.get(0),
        )
        .optional()?;
    Ok(approved.is_some_and(|digest| policy.allows(&digest)))
}

fn record_members(conn: &Connection, group: &str, members: &[Member]) -> Result<()> {
    for member in members {
        let worker = format!("ec2-{}", member.id);
        let launch = member.launch_template.as_ref();
        conn.execute(
            "INSERT INTO fleet_runtime_members(worker,fleet_group,launch_id,launch_version)
             VALUES (?1,?2,?3,?4)
             ON CONFLICT(worker) DO UPDATE SET launch_id=excluded.launch_id,
                launch_version=excluded.launch_version,approved_sha256=NULL
             WHERE fleet_group=excluded.fleet_group
                AND (launch_id IS NOT excluded.launch_id OR launch_version IS NOT excluded.launch_version)",
            params![
                worker,
                group,
                launch.map(|value| &value.id),
                launch.map(|value| &value.version),
            ],
        )?;
    }
    Ok(())
}

impl Database {
    pub(crate) fn fleet_runtime_ready(
        &self,
        worker: &str,
        membership: Option<&FleetMembership>,
    ) -> Result<bool> {
        self.read(|conn| eligible(conn, worker, membership))
    }

    pub(crate) fn observe_fleet_members(&self, group: &str, members: &[Member]) -> Result<()> {
        self.transaction(|tx| {
            if policy(tx, group)?.is_some() {
                record_members(tx, group, members)?;
            }
            Ok(())
        })
    }

    pub(super) fn fleet_runtime_status(&self, group: &str) -> Result<Option<FleetRuntimeStatus>> {
        self.read(|conn| policy(conn, group))
    }

    pub(super) fn start_fleet_runtime(
        &self,
        group: &str,
        generation: NonZeroU32,
        plan: &FleetRuntimePlan,
        members: &[Member],
    ) -> Result<Option<FleetRuntimeStatus>> {
        let changed = self.transaction(|tx| {
            let current = policy(tx, group)?;
            if let Some(current) = current {
                if current.generation == generation && &current.plan == plan {
                    return Ok(Some(current));
                }
                if generation <= current.generation
                    || current.settled_runtime_sha256.as_ref() != Some(&plan.current_runtime_sha256)
                    || plan.candidate_runtime_sha256.is_none()
                {
                    return Ok(None);
                }
            } else if plan.candidate_runtime_sha256.is_some() {
                return Ok(None);
            }
            let settled = plan.candidate_runtime_sha256.is_none().then_some(&plan.current_runtime_sha256);
            tx.execute(
                "INSERT INTO fleet_runtime(fleet_group,generation,current_sha256,candidate_sha256,settled_sha256)
                 VALUES (?1,?2,?3,?4,?5)
                 ON CONFLICT(fleet_group) DO UPDATE SET generation=excluded.generation,
                    current_sha256=excluded.current_sha256, candidate_sha256=excluded.candidate_sha256,
                    settled_sha256=excluded.settled_sha256",
                params![group, generation, plan.current_runtime_sha256, plan.candidate_runtime_sha256, settled],
            )?;
            record_members(tx, group, members)?;
            // Downlevel controllers do not enforce enrolled runtime admission.
            let version: i64 = tx.query_row("PRAGMA user_version", [], |row| row.get(0))?;
            if version < 2 {
                tx.pragma_update(None, "user_version", 2)?;
            }
            policy(tx, group)
        })?;
        self.notify().notify_waiters();
        Ok(changed)
    }

    pub(super) fn approve_fleet_member(
        &self,
        group: &str,
        generation: NonZeroU32,
        member: &Member,
        launch: &LaunchTemplate,
        observed: &str,
    ) -> Result<bool> {
        let changed = self.transaction(|tx| {
            let Some(current) = policy(tx, group)? else {
                return Ok(false);
            };
            if current.generation != generation
                || !current.allows(observed)
                || !member.in_service
                || member.launch_template.as_ref() != Some(launch)
            {
                return Ok(false);
            }
            record_members(tx, group, std::slice::from_ref(member))?;
            Ok(tx.execute(
                "UPDATE fleet_runtime_members SET approved_sha256=?5 WHERE worker=?1
                 AND fleet_group=?2 AND launch_id=?3 AND launch_version=?4
                 AND (approved_sha256 IS NULL OR approved_sha256=?5)",
                params![
                    format!("ec2-{}", member.id),
                    group,
                    launch.id,
                    launch.version,
                    observed
                ],
            )? == 1)
        })?;
        if changed {
            self.notify().notify_waiters();
        }
        Ok(changed)
    }

    pub(super) fn settle_fleet_runtime(
        &self,
        group: &str,
        generation: NonZeroU32,
        use_candidate: bool,
    ) -> Result<Option<FleetRuntimeStatus>> {
        let changed = self.transaction(|tx| {
            let Some(current) = policy(tx, group)? else {
                return Ok(None);
            };
            let Some(candidate) = &current.plan.candidate_runtime_sha256 else {
                return Ok(None);
            };
            let selected = if use_candidate {
                candidate
            } else {
                &current.plan.current_runtime_sha256
            };
            if generation != current.generation {
                return Ok(None);
            }
            if let Some(settled) = &current.settled_runtime_sha256 {
                return Ok((settled == selected).then_some(current));
            }
            let incompatible_leases: bool = tx.query_row(
                "SELECT EXISTS(
                    SELECT 1 FROM leases JOIN fleet_runtime_members USING(worker)
                    WHERE fleet_group=?1 AND approved_sha256 IS NOT ?2
                )",
                params![group, selected],
                |row| row.get(0),
            )?;
            let pending_retirements: bool = tx.query_row(
                "SELECT EXISTS(
                    SELECT 1 FROM fleet_replacement_intent WHERE fleet_group=?1 AND NOT finished
                )",
                [group],
                |row| row.get(0),
            )?;
            if incompatible_leases || pending_retirements {
                return Ok(None);
            }
            tx.execute(
                "UPDATE fleet_runtime SET settled_sha256=?2 WHERE fleet_group=?1",
                params![group, selected],
            )?;
            policy(tx, group)
        })?;
        if changed.is_some() {
            self.notify().notify_waiters();
        }
        Ok(changed)
    }
}
