//! Pull claims that lease an AWS slot. The EC2 lease row carries the job, so
//! scaling, idle-stop and fleet replacement see it as a controller-run job.
use super::{
    Admission, Clock, Database, LocalTicket, Market, Poll, Remote, blocked, event, expiry,
    finish_in, maintenance, now_ms, oldest, pull_has_room, record, replay, timestamp_ms,
};
use crate::{
    Outcome, Provider, Timing,
    controller::{
        engine_faults,
        pull::{LEASE_MS, Lease},
        worker_state,
    },
    fleet::Target,
    queue::Request,
};
use anyhow::{Result, anyhow, bail};
use rusqlite::{Connection, Transaction, params};
use serde_json::json;
use std::time::Duration;

#[cfg(test)]
mod tests;

/// Requires the EC2 slot lease of a remote placement to be intact.
pub(super) const HELD: &str = "(p.remote IS NULL OR EXISTS(
    SELECT 1 FROM leases r WHERE r.job_id=id
    AND r.worker=json_extract(p.remote,'$.worker') AND r.slot=json_extract(p.remote,'$.slot')
))";

/// An AWS identity's queued tickets count as demand only while one of its
/// agents polled within this window, so tickets nobody can claim never scale.
const POLL_FRESH_MS: u64 = 2 * LEASE_MS;

/// Additive to the version-3 schema, so an older controller still opens the
/// database. Each column is probed on its own, so a partly applied migration
/// completes on the next open.
pub(crate) fn migrate(conn: &Connection) -> Result<()> {
    for column in ["market", "remote"] {
        let present: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('pull_jobs') WHERE name=?1)",
            [column],
            |row| row.get(0),
        )?;
        if !present {
            conn.execute_batch(&format!("ALTER TABLE pull_jobs ADD COLUMN {column} TEXT"))?;
        }
    }
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS pull_identities (
            worker TEXT PRIMARY KEY,
            slots INTEGER NOT NULL,
            polled_ms INTEGER NOT NULL
        );",
    )?;
    Ok(())
}

pub(super) fn market_name(market: Market) -> &'static str {
    match market {
        Market::Spot => "spot",
        Market::OnDemand => "on-demand",
    }
}

pub(super) fn parse_market(name: &str) -> Result<Market> {
    match name {
        "spot" => Ok(Market::Spot),
        "on-demand" => Ok(Market::OnDemand),
        _ => bail!("unknown pull market {name}"),
    }
}

/// A ready AWS worker that may host a claim, in preference order.
#[derive(Clone, Debug)]
pub(crate) struct Offer {
    pub worker: String,
    pub slots: u16,
    /// `buildpool-<instance id>.<tailscale_dns_suffix>`
    pub host: String,
    pub target: Target,
}

impl Offer {
    /// Every slot of the worker has an engine port. A misconfigured offer is
    /// skipped instead of failing the claim.
    fn usable(&self) -> bool {
        self.slots > 0 && self.target.engine_port(self.slots).is_ok()
    }

    pub(crate) fn endpoint(&self, slot: u16) -> Result<Remote> {
        let port = self.target.engine_port(slot)?;
        Ok(Remote {
            worker: self.worker.clone(),
            slot,
            endpoint: format!("tcp://{}:{port}", self.host),
            market: self.target.market,
            slot_resources: self.target.slot_resources,
        })
    }
}

fn request(platform: String, market: &str, submitted: i64) -> Result<Request> {
    Ok(Request {
        platform,
        provider: Some(Provider::Aws),
        spot: parse_market(market)? == Market::Spot,
        submitted_ms: u64::try_from(submitted)?,
        pull: true,
    })
}

/// Queued AWS pull tickets are AWS demand for their platform, capped per
/// identity at its free agent slots and counted only while it polls.
pub(crate) fn pending_remote(conn: &Connection, paused: bool, now: u64) -> Result<Vec<Request>> {
    if paused {
        return Ok(Vec::new());
    }
    let mut identities = conn.prepare(
        "SELECT worker,slots-(SELECT count(*) FROM leases l WHERE l.worker=i.worker)
         FROM pull_identities i WHERE polled_ms>?1 ORDER BY worker",
    )?;
    let identities = identities
        .query_map([timestamp_ms(now.saturating_sub(POLL_FRESH_MS))], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut stmt = conn.prepare(
        "SELECT request,p.market,submitted_ms FROM jobs JOIN pull_jobs p ON p.job_id=jobs.id
         WHERE status='queued' AND p.worker=?1 AND p.market IS NOT NULL ORDER BY id LIMIT ?2",
    )?;
    let mut requests = Vec::new();
    for (worker, free) in identities {
        if free <= 0 {
            continue;
        }
        let rows = stmt.query_map(params![worker, free], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
            ))
        })?;
        for row in rows {
            let (ticket, market, submitted) = row?;
            let Ok(ticket) = serde_json::from_str::<LocalTicket>(&ticket) else {
                continue;
            };
            requests.push(request(ticket.platform, &market, submitted)?);
        }
    }
    Ok(requests)
}

/// Delete the leases of a released job. A completion the agent reported is a
/// normal release: a paused worker under runtime rollout then needs no drain
/// verification. Expiry, interruption and restart stay unconfirmed.
pub(super) fn release_leases(tx: &Transaction<'_>, id: i64, normal: bool) -> Result<()> {
    let mut stmt = tx.prepare("SELECT worker,slot FROM leases WHERE job_id=?1")?;
    let leases = stmt
        .query_map([id], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (worker, slot) in &leases {
        if worker.starts_with("ec2-") {
            worker_state::activity(tx, worker)?;
        }
        if normal {
            tx.execute(
                "INSERT OR IGNORE INTO worker_runtime_normal_release(worker,slot) SELECT ?1,?2
                 WHERE EXISTS (SELECT 1 FROM worker_runtime_rollout
                     WHERE worker=?1 AND observed_runtime_sha256 IS NULL)",
                params![worker, slot],
            )?;
        }
    }
    tx.execute("DELETE FROM leases WHERE job_id=?1", [id])?;
    for (worker, slot) in &leases {
        tx.execute(
            "DELETE FROM worker_runtime_normal_release WHERE worker=?1 AND slot=?2",
            params![worker, slot],
        )?;
    }
    Ok(())
}

/// Ends the matching leases. A deadline of zero has passed whatever the clock
/// says, so setting the clock back cannot revive the lease. `filter` compares
/// with `?1`.
fn fence(tx: &Transaction<'_>, filter: &str, value: &str) -> Result<()> {
    tx.execute(
        &format!(
            "UPDATE pull_jobs SET expires_ms=0
             WHERE expires_ms IS NOT NULL AND remote IS NOT NULL AND {filter}"
        ),
        [value],
    )?;
    Ok(())
}

impl Database {
    /// The job ID and demand of the oldest ticket a claim could take, with its
    /// stored market and real submission time, so On-Demand fallback ages
    /// exactly as it does for scaling. Checked before reading the AWS
    /// inventory, so idle agents cause no AWS work. The flag says whether the
    /// ticket asks for egress, which only a controller with a signer can grant.
    pub(crate) fn pull_waiting(
        &self,
        worker: &str,
        platform: &str,
    ) -> Result<Option<(i64, Request, bool)>> {
        self.read(|conn| {
            let Some((id, ticket)) = oldest(conn, worker, platform, now_ms(), true)? else {
                return Ok(None);
            };
            let (market, submitted): (String, i64) = conn.query_row(
                "SELECT p.market,submitted_ms FROM jobs JOIN pull_jobs p ON p.job_id=jobs.id
                 WHERE jobs.id=?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            let egress = ticket.egress.is_some();
            Ok(Some((
                id,
                request(ticket.platform, &market, submitted)?,
                egress,
            )))
        })
    }

    /// Fails a queued ticket that this controller can never lease, such as one
    /// asking for egress when no signer is left. Returns whether it did. It
    /// leaves alone a ticket that is no longer queued, and any ticket while
    /// maintenance pauses admission, when queued jobs outlive their deadline too.
    pub(crate) fn refuse_pull(&self, id: i64, reason: &str, clock: impl Clock) -> Result<bool> {
        let refused = self.timed_transaction(clock, |tx, now, _| {
            let queued: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM jobs JOIN pull_jobs p ON p.job_id=jobs.id
                 WHERE jobs.id=?1 AND status='queued')",
                [id],
                |row| row.get(0),
            )?;
            if !queued || maintenance::admission_paused(tx)? {
                return Ok(false);
            }
            record(tx, id, now, Outcome::InfrastructureError, Timing::default())?;
            finish_in(tx, id, &Err(anyhow!("{reason}")), false, now)?;
            Ok(true)
        })?;
        if refused {
            self.notify().notify_waiters();
        }
        Ok(refused)
    }

    /// `slots` is the identity's configured agent slots. Every poll records
    /// it, so demand follows the policy and stops when agents stop polling.
    /// `waiting` is the job `pull_waiting` returned with the offers made for
    /// it. The claim takes only that job while it is still the oldest eligible
    /// one, so offers made for one ticket's market and age never place another.
    pub(crate) fn claim_remote_pull(
        &self,
        worker: &str,
        slots: u16,
        poll: &Poll,
        admission: Admission,
        waiting: Option<(i64, &[Offer])>,
        clock: impl Clock,
    ) -> Result<Option<Lease>> {
        let (lease, changed) = self.timed_transaction(clock, |tx, now, lease_now| {
            if admission.caller_gone.is_cancelled() {
                return Ok((None, false));
            }
            tx.execute(
                "INSERT INTO pull_identities(worker,slots,polled_ms) VALUES(?1,?2,?3)
                 ON CONFLICT(worker) DO UPDATE SET slots=excluded.slots,polled_ms=excluded.polled_ms",
                params![worker, slots, timestamp_ms(now)],
            )?;
            let seen: bool = tx.query_row(
                "SELECT EXISTS (SELECT 1 FROM pull_jobs WHERE worker=?1 AND session=?2)",
                params![worker, poll.session],
                |row| row.get(0),
            )?;
            if seen {
                // A lost reply. Replay requires the agent-slot lease, and
                // renewal and completion require the EC2 lease too, so a
                // replay after the EC2 slot was lost fails its first renewal.
                return Ok((replay(tx, worker, poll, lease_now)?, false));
            }
            if admission.stopping {
                return Ok((None, false));
            }
            if !pull_has_room(tx, admission.limit)? || blocked(tx, worker, poll.slot)? {
                return Ok((None, false));
            }
            let Some((id, ticket)) = oldest(tx, worker, &poll.platform, now, true)? else {
                return Ok((None, false));
            };
            let Some(offers) = waiting.and_then(|(job, offers)| (job == id).then_some(offers))
            else {
                return Ok((None, false));
            };
            // A worker found dead is the last choice, even after its cool-down,
            // until a job has worked there again. So is one that has only slots
            // left whose own engine was dead or had an earlier session.
            engine_faults::prune(tx, now)?;
            let mut ranked = offers
                .iter()
                .filter(|offer| offer.usable())
                .map(|offer| {
                    let name = &offer.worker;
                    let slot = worker_state::free_slot(tx, name, offer.slots, &[], now)?;
                    Ok((engine_faults::suspect(tx, name, slot)?, offer))
                })
                .collect::<Result<Vec<_>>>()?;
            ranked.sort_by_key(|(suspect, _)| *suspect);
            let mut placement = None;
            for (_, offer) in ranked {
                if let Some(slot) = worker_state::take_slot(
                    tx,
                    &offer.worker,
                    offer.slots,
                    &[],
                    offer.target.fleet.as_ref(),
                    (Some(id), now),
                )? {
                    placement = Some(offer.endpoint(slot)?);
                    break;
                }
            }
            let Some(remote) = placement else {
                return Ok((None, false));
            };
            let token = tx.query_row(
                "UPDATE pull_jobs SET session=?1,nonce=?2,expires_ms=?3,remote=?4,
                 token=lower(hex(randomblob(32))) WHERE job_id=?5 RETURNING token",
                params![
                    poll.session,
                    poll.nonce,
                    expiry(lease_now),
                    serde_json::to_string(&remote)?,
                    id
                ],
                |row| row.get(0),
            )?;
            tx.execute(
                "INSERT INTO leases(worker,slot,job_id) VALUES(?1,?2,?3)",
                params![worker, poll.slot, id],
            )?;
            // jobs.worker and jobs.slot name the agent slot that holds the
            // lease. The attempt records the EC2 worker that executed it.
            tx.execute(
                "UPDATE jobs SET status='running',worker=?1,slot=?2,started_ms=?3 WHERE id=?4",
                params![worker, poll.slot, timestamp_ms(now), id],
            )?;
            event(tx, id, "scheduling", &json!({}))?;
            event(
                tx,
                id,
                "running",
                &json!({"worker":worker,"slot":poll.slot,"remote_worker":remote.worker,"remote_slot":remote.slot}),
            )?;
            Ok((
                Some(Lease {
                    job_id: id,
                    token,
                    session: poll.session.clone(),
                    slot: poll.slot,
                    ticket,
                    remote: Some(remote),
                    egress: None,
                }),
                true,
            ))
        })?;
        if changed {
            self.notify().notify_waiters();
        }
        Ok(lease)
    }

    /// When a leased job was claimed, as time since the Unix epoch.
    pub(crate) fn pull_claimed(&self, id: i64) -> Result<Duration> {
        let ms: i64 = self.read(|conn| {
            Ok(
                conn.query_row("SELECT started_ms FROM jobs WHERE id=?1", [id], |row| {
                    row.get(0)
                })?,
            )
        })?;
        Ok(Duration::from_millis(u64::try_from(ms)?))
    }

    /// An interrupted or lost EC2 worker fails every renewal on it at once.
    /// Expiry then interrupts the job and frees both slots.
    pub(crate) fn fence_remote_pull(&self, ec2_worker: &str) -> Result<()> {
        self.transaction(|tx| fence(tx, "json_extract(remote,'$.worker')=?1", ec2_worker))
    }

    /// Fence every pull lease on an EC2 worker that is no longer running in
    /// the AWS inventory, such as an instance stopped outside Buildpool.
    pub(crate) fn fence_departed_pull(&self, present: &[String]) -> Result<()> {
        let present = serde_json::to_string(present)?;
        self.transaction(|tx| {
            fence(
                tx,
                "json_extract(remote,'$.worker') NOT IN (SELECT value FROM json_each(?1))",
                &present,
            )
        })
    }
}
