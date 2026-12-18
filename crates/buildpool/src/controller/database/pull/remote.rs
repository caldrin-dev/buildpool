//! Pull claims that lease an AWS slot. The EC2 lease row carries the job, so
//! scaling, idle-stop and fleet replacement see it as a controller-run job.
use super::{
    Database, LocalTicket, Market, Poll, Remote, admission_available, blocked, event, expiry,
    now_ms, oldest, replay, timestamp_ms,
};
use crate::{
    controller::{pull::Lease, worker_state},
    fleet::FleetMembership,
    queue::Request,
};
use anyhow::{Context, Result};
use rusqlite::{Connection, Transaction, params};
use serde_json::json;

#[cfg(test)]
mod tests;

/// Requires the EC2 slot lease of a remote placement to be intact.
pub(super) const HELD: &str = "(p.remote IS NULL OR EXISTS(
    SELECT 1 FROM leases r WHERE r.job_id=id
    AND r.worker=json_extract(p.remote,'$.worker') AND r.slot=json_extract(p.remote,'$.slot')
))";

pub(crate) fn migrate(conn: &Connection) -> Result<()> {
    let present: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('pull_jobs') WHERE name='remote')",
        [],
        |row| row.get(0),
    )?;
    if !present {
        conn.execute_batch(
            "ALTER TABLE pull_jobs ADD COLUMN market TEXT;
             ALTER TABLE pull_jobs ADD COLUMN remote TEXT;",
        )?;
    }
    Ok(())
}

pub(super) fn market_name(market: Market) -> &'static str {
    match market {
        Market::Spot => "spot",
        Market::OnDemand => "on-demand",
    }
}

/// A ready AWS worker that may host a claim, in preference order.
#[derive(Clone, Debug)]
pub(crate) struct Offer {
    pub worker: String,
    pub slots: u16,
    pub fleet: Option<FleetMembership>,
    /// `buildpool-<instance id>.<tailscale_dns_suffix>`
    pub host: String,
    pub port: u16,
    pub per_slot_ports: bool,
    pub market: Market,
    pub slot_resources: Option<crate::SlotResources>,
}

impl Offer {
    pub(crate) fn endpoint(&self, slot: u16) -> Result<Remote> {
        let port = if self.per_slot_ports {
            self.port
                .checked_add(slot - 1)
                .context("resource slot port is out of range")?
        } else {
            self.port
        };
        Ok(Remote {
            worker: self.worker.clone(),
            slot,
            endpoint: format!("tcp://{}:{port}", self.host),
            market: self.market,
            slot_resources: self.slot_resources,
        })
    }
}

/// Queued AWS pull tickets are AWS demand for their platform.
pub(crate) fn pending_remote(conn: &Connection, paused: bool) -> Result<Vec<Request>> {
    if paused {
        return Ok(Vec::new());
    }
    let mut stmt = conn.prepare(
        "SELECT request,p.market,submitted_ms FROM jobs JOIN pull_jobs p ON p.job_id=jobs.id
         WHERE status='queued' AND p.market IS NOT NULL ORDER BY id",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, i64>(2)?,
        ))
    })?;
    let mut requests = Vec::new();
    for row in rows {
        let (request, market, submitted) = row?;
        let Ok(ticket) = serde_json::from_str::<LocalTicket>(&request) else {
            continue;
        };
        requests.push(Request {
            platform: ticket.platform,
            provider: Some(crate::Provider::Aws),
            spot: market == "spot",
            submitted_ms: u64::try_from(submitted)?,
        });
    }
    Ok(requests)
}

/// Record activity on the EC2 worker so idle-stop counts from the release.
pub(super) fn touch(tx: &Transaction<'_>, id: i64) -> Result<()> {
    let mut stmt = tx.prepare(
        "SELECT r.worker FROM leases r JOIN pull_jobs p ON p.job_id=r.job_id
         WHERE r.job_id=?1 AND r.worker=json_extract(p.remote,'$.worker')",
    )?;
    let workers = stmt
        .query_map([id], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for worker in workers {
        worker_state::activity(tx, &worker)?;
    }
    Ok(())
}

impl Database {
    /// Whether an AWS identity has a ticket a claim could take. Checked before
    /// reading the AWS inventory so idle agents cause no AWS calls.
    pub(crate) fn pull_waiting(&self, worker: &str, platform: &str) -> Result<bool> {
        self.read(|conn| Ok(oldest(conn, worker, platform, now_ms(), true)?.is_some()))
    }

    pub(crate) fn claim_remote_pull(
        &self,
        worker: &str,
        poll: &Poll,
        limit: usize,
        offers: &[Offer],
        clock: impl FnOnce() -> u64,
    ) -> Result<Option<Lease>> {
        let (lease, changed) = self.timed_transaction(clock, |tx, now| {
            let seen: bool = tx.query_row(
                "SELECT EXISTS (SELECT 1 FROM pull_jobs WHERE worker=?1 AND session=?2)",
                params![worker, poll.session],
                |row| row.get(0),
            )?;
            if seen {
                return Ok((replay(tx, worker, poll, now)?, false));
            }
            if !admission_available(tx, limit)? || blocked(tx, worker, poll.slot)? {
                return Ok((None, false));
            }
            let Some((id, ticket)) = oldest(tx, worker, &poll.platform, now, true)? else {
                return Ok((None, false));
            };
            let mut placement = None;
            for offer in offers {
                if let Some(slot) = worker_state::take_slot(
                    tx,
                    &offer.worker,
                    offer.slots,
                    &[],
                    offer.fleet.as_ref(),
                    Some(id),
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
                    expiry(now),
                    serde_json::to_string(&remote)?,
                    id
                ],
                |row| row.get(0),
            )?;
            tx.execute(
                "INSERT INTO leases(worker,slot,job_id) VALUES(?1,?2,?3)",
                params![worker, poll.slot, id],
            )?;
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
                }),
                true,
            ))
        })?;
        if changed {
            self.notify().notify_waiters();
        }
        Ok(lease)
    }

    /// An interrupted or lost EC2 worker fails every renewal on it at once.
    /// Expiry then interrupts the job and frees both slots.
    pub(crate) fn fence_remote_pull(&self, ec2_worker: &str) -> Result<()> {
        self.transaction(|tx| {
            tx.execute(
                "UPDATE pull_jobs SET expires_ms=min(expires_ms,?1)
                 WHERE expires_ms IS NOT NULL AND json_extract(remote,'$.worker')=?2",
                params![timestamp_ms(now_ms()), ec2_worker],
            )?;
            Ok(())
        })
    }
}
