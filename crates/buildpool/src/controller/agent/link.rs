//! A submitter's requests to its controller, repeated while it is away.
//!
//! A controller that restarts keeps the leases of running jobs, and an agent
//! keeps its job going meanwhile. The submitter must be as patient, because a
//! foreground job ends with it. The commands for jobs that the controller runs
//! itself wait as long, so an outage looks the same to every caller.
use super::super::{
    Client, JobView, LogPage, Submission,
    pull::{LEASE_MS, LocalStatus, LocalTicket, PullClient, not_found, unanswered},
};
use super::engine_gate::Sink;
use crate::JobResult;
use anyhow::{Context, Result};
use std::{
    sync::{Mutex, PoisonError},
    time::Duration,
};
use tokio::time::{Instant, sleep};

#[cfg(test)]
mod tests;

/// How long the controller may stay away before a submitter gives up.
///
/// An agent that gets no answer has stopped its job, and stopped reporting its
/// end, one lease period after its last accepted renewal. The second period
/// covers what the submitter cannot see: that renewal may have been accepted
/// after the submitter's first failed request, and the agent's last report may
/// still wait for its answer. After that, no job that ran when the outage
/// began can still end with a result.
pub(super) const OUTAGE_LIMIT: Duration = Duration::from_millis(2 * LEASE_MS);

/// The pause after the first request without an answer. It doubles with each
/// further one, up to [`LONGEST_PAUSE`].
const FIRST_PAUSE: Duration = Duration::from_millis(250);
pub(super) const LONGEST_PAUSE: Duration = Duration::from_secs(1);

struct Silence {
    /// When the first request of the current outage failed.
    since: Option<Instant>,
    log: Sink,
}

/// A client whose requests are repeated for up to 60 seconds while the
/// controller does not answer or fails. It tells on standard error when an
/// outage begins and ends. A refusal ends a request at once.
pub struct Link<'a, C = PullClient> {
    client: &'a C,
    silence: Mutex<Silence>,
}

/// The requests about jobs that the controller runs itself.
impl Link<'_, Client> {
    /// See [`Client::supports_submission_replay`].
    pub async fn supports_submission_replay(&self) -> Result<bool> {
        self.ask(|| self.client.supports_submission_replay()).await
    }

    /// See [`Client::submit_with_key`]. The key makes repeating it safe.
    pub async fn submit_with_key(&self, job: &Submission, key: &str) -> Result<JobView> {
        self.ask(|| self.client.submit_with_key(job, key)).await
    }

    pub async fn job(&self, id: i64) -> Result<JobView> {
        self.ask(|| self.client.job(id)).await
    }

    /// The entries after a cursor. A page arrives whole or not at all, so
    /// repeating the request neither loses nor repeats an entry.
    pub async fn logs(&self, id: i64, after: i64) -> Result<LogPage> {
        self.ask(|| self.client.logs(id, after)).await
    }

    pub async fn result(&self, id: i64) -> Result<JobResult> {
        self.ask(|| self.client.result(id)).await
    }

    pub async fn cancel(&self, id: i64) -> Result<JobView> {
        self.ask(|| self.client.cancel(id)).await
    }
}

impl Link<'_> {
    /// Queues the ticket and returns its job number. Repeating it is safe: the
    /// controller stores one job per ticket handle, before it answers.
    pub(super) async fn submit(&self, ticket: &LocalTicket) -> Result<i64> {
        self.ask(|| self.client.submit(ticket)).await
    }

    pub(super) async fn status(&self, ticket: &LocalTicket) -> Result<String> {
        self.ask(|| self.client.status(ticket)).await
    }

    pub(super) async fn local_status(&self, ticket: &LocalTicket) -> Result<LocalStatus> {
        self.ask(|| self.client.local_status(ticket)).await
    }

    pub(super) async fn cancel(&self, ticket: &LocalTicket) -> Result<bool> {
        self.ask(|| self.client.cancel(ticket)).await
    }

    /// Cancels the job of an interrupted submitter. If the controller stays
    /// away, a foreground job and one that is not bound to its number end all
    /// the same, because no agent starts such a job, or keeps it going, without
    /// the submitter. `outlives` returns the number of a job that does not, and
    /// it is then an error that the job was not cancelled.
    pub(super) async fn withdraw(
        &self,
        ticket: &LocalTicket,
        outlives: impl FnOnce() -> Result<Option<i64>>,
    ) -> Result<()> {
        let error = match self.cancel(ticket).await {
            Ok(_) => return Ok(()),
            // The submission never reached the controller. If it is still on
            // its way, no agent starts its job without the submitter.
            Err(error) if not_found(&error) => return Ok(()),
            Err(error) => error,
        };
        if let Some(id) = outlives()? {
            return Err(error)
                .with_context(|| format!("job {id} was not cancelled and may still run"));
        }
        if !unanswered(&error) {
            return Err(error);
        }
        self.say(&format!(
            "buildpool: could not tell the controller to cancel the job, \
             which ends without its submitter: {error:#}"
        ));
        Ok(())
    }
}

impl<'a, C> Link<'a, C> {
    pub fn new(client: &'a C) -> Self {
        Self::with_sink(client, Box::new(|line| eprintln!("{line}")))
    }

    fn with_sink(client: &'a C, log: Sink) -> Self {
        let silence = Mutex::new(Silence { since: None, log });
        Self { client, silence }
    }

    /// Repeats `request` until the controller answers it, if only to refuse
    /// it, or has been away for [`OUTAGE_LIMIT`]. An outage counts across
    /// requests, so once it is over the limit each one is tried only once.
    async fn ask<T, F>(&self, request: impl Fn() -> F) -> Result<T>
    where
        F: Future<Output = Result<T>>,
    {
        let mut pause = FIRST_PAUSE;
        loop {
            let error = match request().await {
                Err(error) if unanswered(&error) => error,
                answer => {
                    self.answered();
                    return answer;
                }
            };
            let left = OUTAGE_LIMIT.saturating_sub(self.failed(&error));
            if left.is_zero() {
                return Err(error).with_context(|| {
                    format!(
                        "the controller did not answer for {} seconds",
                        OUTAGE_LIMIT.as_secs()
                    )
                });
            }
            sleep(pause.min(left)).await;
            pause = LONGEST_PAUSE.min(pause * 2);
        }
    }

    /// Notes a request without an answer and returns how long the outage has
    /// lasted.
    fn failed(&self, error: &anyhow::Error) -> Duration {
        let mut silence = self.silence.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(since) = silence.since {
            return since.elapsed();
        }
        silence.since = Some(Instant::now());
        (silence.log)(&format!(
            "buildpool: the controller does not answer, retrying: {error:#}"
        ));
        Duration::ZERO
    }

    fn answered(&self) {
        let mut silence = self.silence.lock().unwrap_or_else(PoisonError::into_inner);
        if silence.since.take().is_some() {
            (silence.log)("buildpool: the controller answers again");
        }
    }

    fn say(&self, line: &str) {
        let mut silence = self.silence.lock().unwrap_or_else(PoisonError::into_inner);
        (silence.log)(line);
    }
}
