//! A local ticket has no remote execution authority. Only its originating
//! worker can claim it. Local work is never implicitly retryable.
use super::{
    Database, JOB_FIELDS, LocalConflict, event, finish_in,
    in_flight::{pull_has_room, room},
    is_locked, job_row, maintenance, now_ms, record_in, submission, timestamp_ms,
};
use crate::{
    Attempt, JobResult, Market, Outcome, Provider, Timing,
    controller::{
        JobView, StorageResult, engine_faults,
        pull::{
            Completion, Cut, LEASE_MS, Lease, LocalStatus, LocalTicket, Poll, PullTiming, Remote,
        },
    },
};
use anyhow::{Result, anyhow, ensure};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde_json::json;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

mod clock;
mod remote;
mod restart;
#[cfg(test)]
mod tests;
mod unsaved;

pub(crate) use clock::SystemClock;
use clock::{Clock, Now};
pub(crate) use remote::Offer;
pub(super) use remote::{migrate, pending_remote};
pub(super) use restart::{LEASED, restart};
pub(super) use unsaved::Unsaved;

/// What a poll must still satisfy once it holds the database.
pub(crate) struct Admission {
    /// The most jobs the controller runs at once.
    pub(crate) limit: usize,
    /// The waiting controller jobs have just got every slot they can use, and room was left, so
    /// the job may take room that is otherwise kept for them. The caller has held the lock on
    /// the limit since then, so nobody else took that room.
    pub(crate) served: bool,
    /// The controller leases no more jobs. A repeated poll still gets the lease whose answer
    /// was lost: an empty answer is final, and the job would end interrupted without running.
    pub(crate) stopping: bool,
    /// Cancelled once nobody waits for the poll's answer. A job claimed for such a poll would
    /// hold its slot until the lease expired and then end interrupted, so the poll does nothing.
    pub(crate) caller_gone: CancellationToken,
}

#[cfg(test)]
impl Admission {
    /// A poll whose caller waits for the answer.
    pub(crate) fn open(limit: usize) -> Self {
        Self {
            limit,
            served: false,
            stopping: false,
            caller_gone: CancellationToken::new(),
        }
    }
}

// Keep the lease identity after release. A fresh, authenticated poll with a
// new session attests that the agent has cleaned and locked the physical slot.
// No old session can be awarded a second job, even after controller restart.
pub(super) const SCHEMA: &str = r"
CREATE TABLE IF NOT EXISTS pull_jobs (
    job_id INTEGER PRIMARY KEY REFERENCES jobs(id),
    worker TEXT NOT NULL,
    handle TEXT NOT NULL,
    session TEXT,
    nonce TEXT,
    token TEXT,
    expires_ms INTEGER,
    receipt BLOB,
    UNIQUE(worker,handle),
    UNIQUE(worker,session)
);
CREATE INDEX IF NOT EXISTS pull_expiry ON pull_jobs(expires_ms) WHERE expires_ms IS NOT NULL;
";

fn by_handle(
    conn: &Connection,
    worker: &str,
    ticket: &LocalTicket,
) -> Result<Option<(i64, String)>> {
    Ok(conn
        .query_row(
            "SELECT id,request FROM pull_jobs p JOIN jobs ON id=p.job_id
             WHERE p.worker=?1 AND p.handle=?2",
            params![worker, ticket.handle],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?)
}

impl Database {
    /// `market` marks a ticket of an AWS identity: its demand scales AWS capacity.
    pub(crate) fn submit_local(
        &self,
        worker: &str,
        ticket: &LocalTicket,
        market: Option<Market>,
    ) -> Result<i64> {
        self.transaction(|tx| {
            let request = serde_json::to_string(ticket)?;
            if let Some((id, original)) = by_handle(tx, worker, ticket)? {
                ensure!(original == request, LocalConflict);
                return Ok(id);
            }
            // Older schedulers attempt to deserialize every queued row as a push job.
            tx.pragma_update(None, "user_version", 3)?;
            let spec = json!({"options":{"wait_for_slot":Duration::from_millis(ticket.wait_ms)}});
            tx.execute(
                "INSERT INTO jobs(status,config_version,submitted_ms,spec,request)
                 SELECT 'queued',version,?1,?2,?3 FROM config WHERE id=1",
                params![timestamp_ms(now_ms()), spec.to_string(), request],
            )?;
            let id = tx.last_insert_rowid();
            tx.execute(
                "INSERT INTO pull_jobs(job_id,worker,handle,market) VALUES(?1,?2,?3,?4)",
                params![id, worker, ticket.handle, market.map(remote::market_name)],
            )?;
            event(tx, id, "queued", &json!({}))?;
            Ok(id)
        })
    }

    pub(crate) fn local_job(
        &self,
        worker: &str,
        ticket: &LocalTicket,
        cancel: bool,
    ) -> Result<Option<JobView>> {
        let find = |conn: &Connection| -> Result<Option<i64>> {
            let found = by_handle(conn, worker, ticket)?;
            let request = serde_json::to_string(ticket)?;
            Ok(found.and_then(|(id, original)| (original == request).then_some(id)))
        };
        if !cancel {
            // A submitter asks for the status all the time and gives up after a while without
            // an answer, so this must work while the database is locked.
            return self.read(|conn| {
                let Some(id) = find(conn)? else {
                    return Ok(None);
                };
                Ok(Some(conn.query_row(
                    &format!("SELECT {JOB_FIELDS} FROM jobs WHERE id=?1"),
                    [id],
                    job_row,
                )?))
            });
        }
        let view = self.transaction(|tx| match find(tx)? {
            Some(id) => submission::cancel_in(tx, id),
            None => Ok(None),
        })?;
        if view.is_some() {
            self.notify().notify_waiters();
        }
        Ok(view)
    }

    /// The job's state and, once it is terminal, the outcome and error the
    /// controller recorded for it.
    pub(crate) fn local_status(
        &self,
        worker: &str,
        ticket: &LocalTicket,
    ) -> Result<Option<LocalStatus>> {
        let Some(job) = self.local_job(worker, ticket, false)? else {
            return Ok(None);
        };
        if !job.is_terminal() {
            return Ok(Some(LocalStatus {
                status: job.status,
                outcome: None,
                error: None,
                timing: None,
            }));
        }
        // The transaction that ended the job also recorded its one attempt.
        let (outcome, queue_ms, source_sync_ms) = self.read(|conn| {
            Ok(conn
                .query_row(
                    "SELECT outcome,queue_ms,source_sync_ms FROM attempts
                     WHERE job_id=?1 ORDER BY number DESC LIMIT 1",
                    [job.id],
                    |row| {
                        Ok((
                            row.get::<_, Option<String>>(0)?,
                            row.get::<_, Option<i64>>(1)?,
                            row.get::<_, Option<i64>>(2)?,
                        ))
                    },
                )
                .optional()?
                .unwrap_or_default())
        })?;
        let known = |ms: Option<i64>| ms.and_then(|ms| u64::try_from(ms).ok());
        let timing = PullTiming {
            queue_ms: known(queue_ms),
            source_sync_ms: known(source_sync_ms),
        };
        Ok(Some(LocalStatus {
            status: job.status,
            outcome: outcome.and_then(|outcome| {
                serde_json::from_value(serde_json::Value::String(outcome)).ok()
            }),
            error: job.error,
            timing: Some(timing),
        }))
    }

    // The lock and SQLite write transaction may both block. Evaluate the
    // deadline only once we hold both, so contention cannot revive a lease.
    // `operation` gets the wall-clock time and the time leases are judged by.
    fn timed_transaction<T>(
        &self,
        clock: impl Clock,
        operation: impl FnOnce(&Transaction<'_>, u64, u64) -> Result<T>,
    ) -> Result<T> {
        self.transaction(|tx| {
            let Now { wall, lease_now } = clock::read(tx, clock)?;
            operation(tx, wall, lease_now)
        })
    }

    /// The room under `limit` if only the room kept for waiting controller jobs keeps `poll`
    /// from a queued job, and otherwise 0. It changes nothing, so polls that find no job or
    /// have room anyway cost those jobs no look for a slot.
    pub(crate) fn kept_room(&self, worker: &str, poll: &Poll, limit: usize) -> Result<usize> {
        self.read(|conn| {
            let kept = !pull_has_room(conn, limit, false)?
                && pull_has_room(conn, limit, true)?
                && !blocked(conn, worker, poll.slot)?
                && oldest(conn, worker, &poll.platform, now_ms(), poll.remote)?.is_some();
            if kept { room(conn, limit) } else { Ok(0) }
        })
    }

    pub(crate) fn claim_pull(
        &self,
        worker: &str,
        poll: &Poll,
        admission: Admission,
        clock: impl Clock,
    ) -> Result<Option<Lease>> {
        let (lease, changed) = self.timed_transaction(clock, |tx, now, lease_now| {
            if admission.caller_gone.is_cancelled() {
                return Ok((None, false));
            }
            let seen: bool = tx.query_row(
                "SELECT EXISTS (SELECT 1 FROM pull_jobs WHERE worker=?1 AND session=?2)",
                params![worker, poll.session],
                |row| row.get(0),
            )?;
            if seen {
                return Ok((replay(tx, worker, poll, lease_now)?, false));
            }
            if admission.stopping {
                return Ok((None, false));
            }
            if !pull_has_room(tx, admission.limit, admission.served)?
                || blocked(tx, worker, poll.slot)?
            {
                return Ok((None, false));
            }
            let Some((id, ticket)) = oldest(tx, worker, &poll.platform, now, false)? else {
                return Ok((None, false));
            };
            let token = tx.query_row(
                "UPDATE pull_jobs SET session=?1,nonce=?2,expires_ms=?3,token=lower(hex(randomblob(32)))
                 WHERE job_id=?4 RETURNING token",
                params![poll.session, poll.nonce, expiry(lease_now), id],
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
            event(tx, id, "running", &json!({"worker":worker,"slot":poll.slot}))?;
            Ok((Some(Lease {
                job_id: id,
                token,
                session: poll.session.clone(),
                slot: poll.slot,
                ticket,
                remote: None,
                egress: None,
            }), true))
        })?;
        if changed {
            self.notify().notify_waiters();
        }
        Ok(lease)
    }

    pub(crate) fn renew_pull(
        &self,
        worker: &str,
        lease: &Lease,
        clock: impl Clock + Copy,
    ) -> Result<bool> {
        let renewed = self.timed_transaction(clock, |tx, _, lease_now| {
            if !matches!(lookup(tx, worker, lease, lease_now)?, State::Active) {
                return Ok(false);
            }
            renew(tx, lease.job_id, lease_now)?;
            Ok(true)
        });
        match renewed {
            Err(error) if is_locked(&error) => self.renew_unsaved(worker, lease, clock),
            renewed => renewed,
        }
    }

    /// Fails a job the controller claimed but cannot hand out, such as a
    /// leased job it can no longer sign egress for, and frees its slots at
    /// once. Returns whether the lease was still active.
    pub(crate) fn fail_pull(
        &self,
        worker: &str,
        lease: &Lease,
        reason: &str,
        clock: impl Clock,
    ) -> Result<bool> {
        let failed = self.timed_transaction(clock, |tx, now, lease_now| {
            if !matches!(lookup(tx, worker, lease, lease_now)?, State::Active) {
                return Ok(false);
            }
            let id = lease.job_id;
            record(tx, id, now, Outcome::InfrastructureError, Timing::default())?;
            release(tx, id, None, false)?;
            finish_in(tx, id, &Err(anyhow!("{reason}")), false, now)?;
            Ok(true)
        })?;
        if failed {
            self.notify().notify_waiters();
        }
        Ok(failed)
    }

    pub(crate) fn complete_pull(
        &self,
        worker: &str,
        completion: &Completion,
        clock: impl Clock,
    ) -> Result<bool> {
        let (accepted, changed, noted) = self.timed_transaction(clock, |tx, now, lease_now| {
            let lease = &completion.lease;
            let receipt = serde_json::to_vec(completion)?;
            let accepted = match lookup(tx, worker, lease, lease_now)? {
                State::Unknown => return Ok((false, false, None)),
                State::Complete(original) => return Ok((original == receipt, false, None)),
                State::Cancelling => false,
                State::Active => true,
            };
            // A cancellation, a result and an engine fault each say more than
            // that the agent ended the job.
            let cut = completion
                .cut
                .filter(|_| accepted && completion.exit_code.is_none())
                .filter(|_| completion.engine.is_none())
                .map(Cut::recorded);
            let outcome = match (accepted, completion.exit_code, cut) {
                (false, ..) => Outcome::Cancelled,
                (true, Some(0), _) => Outcome::Passed,
                (true, Some(_), _) => Outcome::ExitNonzero,
                (true, None, Some((_, outcome, _))) => outcome,
                (true, None, None) => Outcome::InfrastructureError,
            };
            let id = lease.job_id;
            let timing = record(tx, id, now, outcome, completion.timing.clone())?;
            release(tx, id, accepted.then_some(receipt), true)?;
            // The lookup matched the lease, so `remote` is the slot that this
            // agent was given. A cancelled job says nothing about its engine.
            let noted = match (&lease.remote, completion.engine) {
                (Some(remote), Some(fault)) if outcome == Outcome::InfrastructureError => {
                    Some(engine_faults::report(tx, worker, id, remote, fault, now)?)
                }
                _ => None,
            };
            let result = completion.exit_code.map(|exit_code| StorageResult {
                command: JobResult {
                    worker: lease
                        .remote
                        .as_ref()
                        .map_or(worker, |remote| &remote.worker)
                        .to_owned(),
                    slot: lease
                        .remote
                        .as_ref()
                        .map_or(lease.slot, |remote| remote.slot),
                    exit_code,
                    stdout: String::new(),
                    stderr: String::new(),
                    attempts: 1,
                    wall_ms: timing.total_ms,
                    timing,
                },
                storage_output_key: None,
            });
            if let Some((status, _, reason)) = cut {
                end(tx, id, now, status, reason)?;
            } else {
                let result = result.ok_or_else(|| anyhow!("local execution failed"));
                finish_in(tx, id, &result, false, now)?;
            }
            Ok((accepted, true, noted))
        })?;
        if let Some(noted) = noted {
            crate::log_line!("buildpool: {noted}");
        }
        if changed {
            self.notify().notify_waiters();
        }
        Ok(accepted)
    }

    pub(crate) fn expire_pull(&self, clock: impl Clock) -> Result<()> {
        let changed = self.timed_transaction(clock, |tx, now, lease_now| {
            let interrupted = interrupt(tx, now, lease_now)?;
            if maintenance::admission_paused(tx)? {
                return Ok(interrupted);
            }
            // SQLite can otherwise evaluate JSON expressions on unrelated
            // push rows before checking the join, including invalid old rows.
            let mut stmt = tx.prepare(&format!(
                "SELECT id,p.market IS NOT NULL FROM jobs JOIN pull_jobs p ON p.job_id=jobs.id
                 WHERE status='queued' AND CASE WHEN json_valid(request) THEN
                    ?1-submitted_ms-({}) >= json_extract(request,'$.wait_ms') END",
                maintenance::QUEUE_CREDIT
            ))?;
            let expired = stmt
                .query_map([timestamp_ms(now)], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, bool>(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            for &(id, leases_aws) in &expired {
                let mut reason = "job exceeded its queue deadline".to_owned();
                if leases_aws && let Some(paused) = engine_faults::paused(tx, now)? {
                    reason = format!(
                        "{reason}; meanwhile paused after an engine fault, for any job: {paused}"
                    );
                }
                record(tx, id, now, Outcome::QueueDeadline, Timing::default())?;
                finish_in(tx, id, &Err(anyhow!(reason)), false, now)?;
            }
            Ok(interrupted || !expired.is_empty())
        })?;
        if changed {
            self.notify().notify_waiters();
        }
        Ok(())
    }
}

fn blocked(conn: &Connection, worker: &str, slot: u16) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM gates WHERE name=?1)
         OR EXISTS(SELECT 1 FROM workers WHERE name=?1 AND (draining OR retiring))
         OR EXISTS(SELECT 1 FROM worker_maintenance WHERE worker=?1 AND paused_ms IS NOT NULL)
         OR EXISTS(SELECT 1 FROM leases WHERE worker=?1 AND slot=?2)",
        params![worker, slot],
        |row| row.get(0),
    )?)
}

fn oldest(
    conn: &Connection,
    worker: &str,
    platform: &str,
    now: u64,
    remote: bool,
) -> Result<Option<(i64, LocalTicket)>> {
    let row = conn
        .query_row(
            &format!(
                "SELECT id,request FROM jobs JOIN pull_jobs p ON p.job_id=jobs.id
                 WHERE status='queued' AND (p.market IS NOT NULL)=?4
                 AND CASE WHEN p.worker=?2 AND json_valid(request) THEN
                    json_extract(request,'$.platform')=?3
                    AND ?1-submitted_ms-({}) < json_extract(request,'$.wait_ms') END
                 ORDER BY id LIMIT 1",
                maintenance::QUEUE_CREDIT
            ),
            params![timestamp_ms(now), worker, platform, remote],
            |row| Ok((row.get(0)?, row.get::<_, String>(1)?)),
        )
        .optional()?;
    row.map(|(id, request)| Ok((id, serde_json::from_str(&request)?)))
        .transpose()
}

fn expiry(now: u64) -> i64 {
    timestamp_ms(now.saturating_add(LEASE_MS))
}

/// A fenced lease stays at zero, so that nothing revives it.
fn renew(tx: &Transaction<'_>, id: i64, now: u64) -> Result<()> {
    tx.execute(
        "UPDATE pull_jobs SET expires_ms=max(expires_ms,?1) WHERE job_id=?2 AND expires_ms>0",
        params![expiry(now), id],
    )?;
    restart::clear(tx, id)
}

fn replay(tx: &Transaction<'_>, worker: &str, poll: &Poll, now: u64) -> Result<Option<Lease>> {
    let row = tx
        .query_row(
            "SELECT id,token,request,p.remote FROM pull_jobs p JOIN jobs ON id=p.job_id
         JOIN leases l ON l.job_id=id AND l.worker=p.worker AND l.slot=jobs.slot
         WHERE p.worker=?1 AND p.session=?2 AND p.nonce=?3 AND jobs.slot=?4 AND p.expires_ms>?5
         AND status='running' AND json_extract(request,'$.platform')=?6 AND (p.remote IS NOT NULL)=?7",
            params![
                worker,
                poll.session,
                poll.nonce,
                poll.slot,
                timestamp_ms(now),
                poll.platform,
                poll.remote,
            ],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, Option<String>>(3)?,
                ))
            },
        )
        .optional()?;
    let Some((job_id, token, request, remote)) = row else {
        return Ok(None);
    };
    renew(tx, job_id, now)?;
    Ok(Some(Lease {
        job_id,
        token,
        ticket: serde_json::from_str(&request)?,
        session: poll.session.clone(),
        slot: poll.slot,
        remote: remote.as_deref().map(serde_json::from_str).transpose()?,
        // The server signs a remote lease's egress after the claim.
        egress: None,
    }))
}

enum State {
    Unknown,
    Active,
    Cancelling,
    Complete(Vec<u8>),
}

fn lookup(conn: &Connection, worker: &str, lease: &Lease, now: u64) -> Result<State> {
    Ok(conn.query_row(
        &format!("SELECT status,p.receipt,p.expires_ms>?1 AND EXISTS(
            SELECT 1 FROM leases l WHERE l.worker=p.worker AND l.slot=jobs.slot AND l.job_id=id
         ) AND {} FROM pull_jobs p JOIN jobs ON id=p.job_id
         WHERE p.worker=?2 AND p.job_id=?3 AND p.session=?4 AND jobs.slot=?5 AND p.token=?6 AND request=?7
         AND p.remote IS ?8", remote::HELD),
        params![
            timestamp_ms(now), worker, lease.job_id, lease.session, lease.slot,
            lease.token, serde_json::to_string(&lease.ticket)?,
            lease.remote.as_ref().map(serde_json::to_string).transpose()?,
        ],
        |row| {
            if let Some(receipt) = row.get(1)? {
                return Ok(State::Complete(receipt));
            }
            if row.get::<_,Option<bool>>(2)? != Some(true) {
                return Ok(State::Unknown);
            }
            Ok(match row.get::<_,String>(0)?.as_str() {
                "running" => State::Active,
                "cancelling" => State::Cancelling,
                _ => State::Unknown,
            })
        },
    ).optional()?.unwrap_or(State::Unknown))
}

/// `normal`: the agent reported completion, so its slots were released cleanly.
fn release(tx: &Transaction<'_>, id: i64, receipt: Option<Vec<u8>>, normal: bool) -> Result<()> {
    remote::release_leases(tx, id, normal)?;
    tx.execute(
        "UPDATE pull_jobs SET expires_ms=NULL, receipt=?1 WHERE job_id=?2",
        params![receipt, id],
    )?;
    restart::clear(tx, id)
}

fn record(
    tx: &Transaction<'_>,
    id: i64,
    now: u64,
    outcome: Outcome,
    mut timing: Timing,
) -> Result<Timing> {
    let (submitted, started, worker, platform, remote) = tx.query_row(
        "SELECT submitted_ms,started_ms,jobs.worker,json_extract(request,'$.platform'),p.remote
         FROM jobs JOIN pull_jobs p ON p.job_id=id WHERE id=?1",
        [id],
        |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, Option<i64>>(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get::<_, Option<String>>(4)?,
            ))
        },
    )?;
    let remote: Option<Remote> = remote.as_deref().map(serde_json::from_str).transpose()?;
    let submitted_ms = u64::try_from(submitted)?;
    let started_ms = started.map(u64::try_from).transpose()?;
    timing.queue_ms = started_ms
        .unwrap_or(now)
        .saturating_sub(submitted_ms)
        .saturating_add(timing.queue_ms);
    timing.total_ms = now.saturating_sub(submitted_ms);
    let attempt = Attempt {
        job: id.to_string(),
        attempt: 1,
        submitted_ms,
        finished_ms: now,
        platform,
        worker: remote
            .as_ref()
            .map(|remote| remote.worker.clone())
            .or(worker),
        provider: started.map(|_| {
            if remote.is_some() {
                Provider::Aws
            } else {
                Provider::Mac
            }
        }),
        market: remote.map(|remote| remote.market),
        outcome,
        timing,
    };
    record_in(tx, id, &attempt)?;
    Ok(attempt.timing)
}

fn interrupt(tx: &Transaction<'_>, now: u64, lease_now: u64) -> Result<bool> {
    let mut stmt = tx.prepare(
        "SELECT id,status,expires_ms=0 FROM pull_jobs p JOIN jobs ON id=p.job_id
         WHERE expires_ms<=?1",
    )?;
    let active = stmt
        .query_map([timestamp_ms(lease_now)], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, bool>(2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (id, status, fenced) in &active {
        let outcome = if status == "cancelling" {
            Outcome::Cancelled
        } else {
            Outcome::Interrupted
        };
        let reason = if *fenced {
            "worker lease ended: its AWS instance was reclaimed or is no longer running"
        } else if restart::held(tx, *id)? {
            "worker lease expired: not renewed since the controller restarted"
        } else {
            "worker lease expired"
        };
        record(tx, *id, now, outcome, Timing::default())?;
        release(tx, *id, None, false)?;
        if outcome == Outcome::Cancelled {
            finish_in(tx, *id, &Err(anyhow!(reason)), false, now)?;
        } else {
            end(tx, *id, now, "interrupted", reason)?;
        }
    }
    Ok(!active.is_empty())
}

/// Ends a job that has no result, for a reason other than a failure.
fn end(tx: &Transaction<'_>, id: i64, now: u64, status: &str, reason: &str) -> Result<()> {
    tx.execute(
        "UPDATE jobs SET status=?1,finished_ms=?2,error=?3 WHERE id=?4",
        params![status, timestamp_ms(now), reason, id],
    )?;
    event(tx, id, status, &json!({"reason":reason}))
}
