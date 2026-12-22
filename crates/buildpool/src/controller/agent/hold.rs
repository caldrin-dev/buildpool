//! How long an agent may keep running the job it leased.
//!
//! The controller frees a lease `LEASE_MS` after the last renewal it accepted.
//! The agent counts from before it sent that renewal, so a slow answer never
//! makes the lease look longer than it is, and stops `MARGIN` earlier.
use super::super::pull::{LEASE_MS, Lease, PullClient, unanswered};
use crate::{engine::SESSION_STOP, queue::now_ms};
use anyhow::Result;
use std::{
    path::Path,
    sync::{Mutex, PoisonError},
    time::Duration,
};
use tokio::time::{Instant, sleep, timeout};

#[cfg(test)]
mod tests;

const LEASE: Duration = Duration::from_millis(LEASE_MS);
/// How often an agent renews the lease of the job it runs.
pub(super) const RENEWAL: Duration = Duration::from_millis(LEASE_MS / 6);
/// The pause after a renewal that got no answer.
const RETRY: Duration = Duration::from_secs(1);
/// What is left of the lease when the agent gives up on it, to stop the job in.
const MARGIN: Duration = Duration::from_secs(10);
/// How long a job may run past the start of its last accepted renewal.
const LIMIT: Duration = LEASE.saturating_sub(MARGIN);
// Stopping a job's engine session may take all of its own limit.
const _: () = assert!(MARGIN.as_millis() >= 2 * SESSION_STOP.as_millis());

/// A moment on both clocks. macOS monotonic time may pause during sleep, and
/// wall-clock time may be set, so a lease is held only while both agree.
#[derive(Clone, Copy)]
pub(super) struct Moment {
    monotonic: Instant,
    wall_ms: u64,
}

impl Moment {
    pub(super) fn now() -> Self {
        Self {
            monotonic: Instant::now(),
            wall_ms: now_ms(),
        }
    }

    /// The time left at `now` for a lease last renewed at this moment. None
    /// once it is over, or after a wall-clock jump in either direction.
    fn left(self, now: Self) -> Option<Duration> {
        let wall = Duration::from_millis(now.wall_ms.checked_sub(self.wall_ms)?);
        let elapsed = wall.max(now.monotonic.duration_since(self.monotonic));
        LIMIT.checked_sub(elapsed).filter(|left| !left.is_zero())
    }
}

/// What a hold needs from the world around it.
pub(super) trait Holder {
    /// Asks the controller once to renew the lease.
    fn renew(&self) -> impl Future<Output = Result<bool>> + Send;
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

    fn wanted(&self) -> bool {
        super::spool::alive(self.dir)
    }

    fn now(&self) -> Moment {
        Moment::now()
    }
}

pub(super) struct Hold<H> {
    holder: H,
    /// When the last request the controller accepted was about to be sent.
    renewed: Mutex<Moment>,
}

impl<H: Holder> Hold<H> {
    /// `claimed` is a moment before the request that leased the job.
    pub(super) fn new(holder: H, claimed: Moment) -> Self {
        Self {
            holder,
            renewed: Mutex::new(claimed),
        }
    }

    fn left(&self) -> Option<Duration> {
        let renewed = *self.renewed.lock().unwrap_or_else(PoisonError::into_inner);
        renewed.left(self.holder.now())
    }

    /// Whether the job may still run.
    pub(super) fn valid(&self) -> bool {
        self.left().is_some()
    }

    /// Renews the lease once. A request without an answer says nothing about
    /// the lease, so it is repeated for as long as the job may run. False once
    /// the job must stop.
    pub(super) async fn renew(&self) -> bool {
        let mut reported = false;
        loop {
            if !self.holder.wanted() {
                return false;
            }
            let sent = self.holder.now();
            let Some(left) = self.left() else {
                eprintln!("buildpool: could not renew a lease in time, stopping its job");
                return false;
            };
            match timeout(left, self.holder.renew()).await {
                // An answer that took until after the deadline is too late.
                Ok(Ok(true)) if self.valid() => {
                    let mut renewed = self.renewed.lock().unwrap_or_else(PoisonError::into_inner);
                    if sent.monotonic > renewed.monotonic {
                        *renewed = sent;
                    }
                    return true;
                }
                Ok(Err(error)) if unanswered(&error) => {
                    if !reported {
                        eprintln!("buildpool: renewing a lease failed, retrying: {error:#}");
                        reported = true;
                    }
                }
                Ok(Err(error)) => {
                    eprintln!("buildpool: the controller refused to renew a lease: {error:#}");
                    return false;
                }
                Ok(Ok(_)) => return false,
                // The time was up while the request was still waiting.
                Err(_) => {}
            }
            sleep(RETRY.min(self.left().unwrap_or_default())).await;
        }
    }

    /// Keeps the lease renewed. Returns once the job must stop.
    pub(super) async fn keep(&self, period: Duration) {
        loop {
            sleep(period).await;
            if !self.renew().await {
                return;
            }
        }
    }
}
