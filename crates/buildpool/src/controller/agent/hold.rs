//! How long an agent may keep running the job it leased, and how it reports
//! the end of that job.
//!
//! The controller frees a lease `Terms::lease` after the last renewal it
//! accepted. The agent counts from before it sent that renewal, so a slow
//! answer never makes the lease look longer than it is, and stops
//! `Terms::margin` earlier.
use super::super::pull::{
    Completion, LEASE_MS, Lease, Poll, PullClient, REQUEST_LIMIT, denied, unanswered, unavailable,
};
use super::{link::LONGEST_PAUSE, outage::Outage, pause};
use crate::{boot_clock::since_boot_ms, engine::SESSION_STOP, queue::now_ms};
use anyhow::Result;
use std::{
    path::Path,
    pin::pin,
    sync::{Mutex, PoisonError},
    time::Duration,
};
use tokio::time::{sleep, timeout};
use tokio_util::sync::CancellationToken;

#[cfg(test)]
mod tests;

/// The timing of a lease.
#[derive(Clone, Copy)]
pub(in crate::controller) struct Terms {
    /// How often an agent renews the lease of the job it runs.
    pub renewal: Duration,
    /// The pause after a request that got no answer.
    pub retry: Duration,
    /// How long the controller keeps a lease after it accepted a renewal.
    pub lease: Duration,
    /// What is left of the lease when the agent gives up on it, to stop the
    /// job in.
    pub margin: Duration,
    /// How long a leased job may wait for its submitter to learn the job's
    /// number. The answer to the submission may be lost in an outage that this
    /// lease survives, and the submitter then asks again.
    pub binding: Duration,
}

pub(super) const TERMS: Terms = Terms {
    renewal: Duration::from_millis(LEASE_MS / 6),
    retry: Duration::from_secs(1),
    lease: Duration::from_millis(LEASE_MS),
    margin: Duration::from_secs(10),
    binding: Duration::from_millis(LEASE_MS),
};
// Stopping a job's engine session may take all of its own limit.
const _: () = assert!(TERMS.margin.as_millis() >= 2 * SESSION_STOP.as_millis());
const _: () = assert!(
    TERMS.binding.as_millis()
        >= TERMS.limit().as_millis() + REQUEST_LIMIT.as_millis() + LONGEST_PAUSE.as_millis()
);

impl Terms {
    /// How long a job may run past the start of its last accepted renewal.
    const fn limit(&self) -> Duration {
        self.lease.saturating_sub(self.margin)
    }
}

/// A moment on two clocks. The time since boot counts the sleep of a Mac, which
/// Tokio's clock may leave out, and nobody can set it. Linux leaves out time
/// spent suspended, so the wall clock must agree.
#[derive(Clone, Copy)]
pub(super) struct Moment {
    /// None if the clock could not be read. No lease is held then.
    boot_ms: Option<u64>,
    wall_ms: u64,
}

impl Moment {
    fn now() -> Self {
        Self {
            boot_ms: since_boot_ms().ok(),
            wall_ms: now_ms(),
        }
    }

    /// A moment that a lease can count from. Fails if the clock cannot be read.
    pub(super) fn read() -> Result<Self> {
        Ok(Self {
            boot_ms: Some(since_boot_ms()?),
            wall_ms: now_ms(),
        })
    }

    /// The time left at `now` of a `limit` that started at this moment. None
    /// once it is over, or after a wall-clock jump in either direction.
    fn left(self, limit: Duration, now: Self) -> Option<Duration> {
        now.wall_ms.checked_sub(self.wall_ms)?;
        limit
            .checked_sub(self.elapsed(now))
            .filter(|left| !left.is_zero())
    }

    /// The longer of the times that passed on the two clocks until `now`.
    fn elapsed(self, now: Self) -> Duration {
        let wall = Duration::from_millis(now.wall_ms.saturating_sub(self.wall_ms));
        let boot = self
            .boot_ms
            .zip(now.boot_ms)
            .map_or(Duration::MAX, |(then, now)| {
                Duration::from_millis(now.saturating_sub(then))
            });
        wall.max(boot)
    }
}

/// Polls for work, twice if the first try fails. A lease comes with a moment
/// before the request that got it, from which its time counts. `now` reads that
/// moment. Without one no job could run, so it fails before it asks for one.
pub(super) async fn claim(
    client: &PullClient,
    poll: &Poll,
    now: impl Fn() -> Result<Moment>,
) -> Result<Option<(Lease, Moment)>> {
    let mut sent = now()?;
    let lease = match client.poll(poll).await {
        Ok(lease) => lease,
        Err(_) => {
            // A repeated poll also renews the lease it returns.
            sent = now()?;
            client.poll(poll).await?
        }
    };
    Ok(lease.map(|lease| (lease, sent)))
}

/// What a hold needs from the world around it.
pub(super) trait Holder {
    /// Asks the controller once to renew the lease.
    fn renew(&self) -> impl Future<Output = Result<bool>> + Send;
    /// Tells the controller once how the job ended.
    fn complete(&self, completion: &Completion) -> impl Future<Output = Result<bool>> + Send;
    /// Whether the submitter still waits for the job.
    fn wanted(&self) -> bool;
    fn now(&self) -> Moment;
}

/// A lease on the controller, for the job spooled in `dir`.
pub(super) struct Leased<'a> {
    pub client: &'a PullClient,
    pub lease: &'a Lease,
    pub dir: &'a Path,
}

impl Holder for Leased<'_> {
    fn renew(&self) -> impl Future<Output = Result<bool>> + Send {
        self.client.renew(self.lease)
    }

    fn complete(&self, completion: &Completion) -> impl Future<Output = Result<bool>> + Send {
        self.client.complete(completion)
    }

    fn wanted(&self) -> bool {
        super::spool::alive(self.dir)
    }

    fn now(&self) -> Moment {
        Moment::now()
    }
}

pub(super) struct Hold<'a, H> {
    holder: H,
    terms: Terms,
    /// When the last request the controller accepted was about to be sent.
    renewed: Mutex<Moment>,
    outage: &'a Outage,
}

impl<'a, H: Holder> Hold<'a, H> {
    /// `claimed` is a moment before the request that leased the job.
    pub(super) fn new(holder: H, terms: Terms, claimed: Moment, outage: &'a Outage) -> Self {
        Self {
            holder,
            terms,
            renewed: Mutex::new(claimed),
            outage,
        }
    }

    fn renewed(&self) -> Moment {
        *self.renewed.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The controller accepted a renewal that was about to be sent at `sent`.
    fn accepted(&self, sent: Moment) {
        let mut renewed = self.renewed.lock().unwrap_or_else(PoisonError::into_inner);
        if sent.boot_ms > renewed.boot_ms {
            *renewed = sent;
        }
    }

    fn left(&self) -> Option<Duration> {
        self.renewed().left(self.terms.limit(), self.holder.now())
    }

    /// Whether the job may still run.
    fn valid(&self) -> bool {
        self.left().is_some()
    }

    /// Renews the lease once. A request without an answer says nothing about
    /// the lease, so it is repeated for as long as the job may run. False once
    /// the job must stop.
    pub(super) async fn renew(&self) -> bool {
        loop {
            if !self.holder.wanted() {
                return false;
            }
            let sent = self.holder.now();
            let Some(left) = self.left() else {
                crate::log_line!("buildpool: could not renew a lease in time, stopping its job");
                return false;
            };
            let answer = timeout(left, self.holder.renew()).await;
            if let Ok(answer) = &answer {
                self.outage.note("renewing a lease", answer);
            }
            match answer {
                // An answer that took until after the deadline is too late.
                Ok(Ok(true)) if self.valid() => {
                    self.accepted(sent);
                    return true;
                }
                Ok(Err(error)) if !unanswered(&error) => {
                    crate::log_line!(
                        "buildpool: the controller refused to renew a lease: {error:#}"
                    );
                    return false;
                }
                Ok(Ok(_)) => return false,
                // No answer, or the time was up while the request still waited.
                Ok(Err(_)) | Err(_) => {}
            }
            sleep(self.terms.retry.min(self.left().unwrap_or_default())).await;
        }
    }

    /// Keeps the lease renewed. Returns once the job must stop.
    async fn keep(&self) {
        loop {
            sleep(self.terms.renewal).await;
            if !self.renew().await {
                return;
            }
        }
    }

    /// Runs `job` with its lease kept renewed, and returns once it has ended.
    /// Cancels `stop` when the job must stop.
    pub(super) async fn guard<T>(
        &self,
        stop: &CancellationToken,
        job: impl Future<Output = T>,
    ) -> T {
        let mut job = pin!(job);
        // macOS monotonic timers may pause during sleep. Fence execution
        // on the first poll after a wall-clock jump in either direction.
        let guarded = std::future::poll_fn(|cx| {
            if !self.valid() {
                stop.cancel();
            }
            job.as_mut().poll(cx)
        });
        tokio::select! {
            biased;
            () = self.keep() => stop.cancel(),
            output = guarded => return output,
        }
        job.await
    }

    /// Tells the controller how the job ended, and returns whether it accepted
    /// that. Call this only once the job has stopped. Repeating it is safe:
    /// the controller refuses it for an expired lease and recognizes one that
    /// it already accepted.
    ///
    /// A request without an answer is repeated until the lease expires, but
    /// only once if that time is over or the agent is stopping. The controller
    /// ends a job it never hears about when the lease expires. This fails only
    /// if the controller denies the agent's credential.
    ///
    /// A controller whose database is locked replies that it cannot save the
    /// end now, but it still accepts renewals. The lease is renewed for as long
    /// as it does. The slot loses nothing by that, because such a controller
    /// leases nothing either. No other failure keeps the lease alive, so a
    /// report that the controller can never save does not hold the slot.
    pub(super) async fn complete(
        &self,
        completion: &Completion,
        stopping: &CancellationToken,
    ) -> Result<bool> {
        let id = completion.lease.job_id;
        let reporting = format!("reporting the end of job {id}");
        let mut repeated = false;
        loop {
            let answer = self.holder.complete(completion).await;
            self.outage.note(&reporting, &answer);
            let error = match answer {
                Ok(accepted) => return Ok(accepted),
                Err(error) if denied(&error) => return Err(error),
                Err(error) => error,
            };
            let passed = || self.renewed().elapsed(self.holder.now());
            if unavailable(&error) && passed() >= self.terms.renewal {
                let sent = self.holder.now();
                // Any other answer leaves the lease as it is. The next report
                // finds out what became of it. No answer is logged here: this
                // is still the outage that the report was logged for.
                if let Some(Ok(true)) = stopping.run_until_cancelled(self.holder.renew()).await {
                    self.accepted(sent);
                }
            }
            let left = self.terms.lease.saturating_sub(passed());
            let last = left.is_zero() || stopping.is_cancelled();
            if !unanswered(&error) || (repeated && last) {
                crate::log_line!("buildpool: could not report the end of job {id}: {error:#}");
                return Ok(false);
            }
            repeated = true;
            pause(self.terms.retry.min(left), stopping).await;
        }
    }
}
