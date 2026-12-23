//! A submitter's requests to its controller, repeated while it is away.
//!
//! A controller that restarts keeps the leases of running jobs, and an agent
//! keeps its job going meanwhile. The submitter must be as patient, because a
//! foreground job ends with it. The commands for jobs that the controller runs
//! itself wait as long, so an outage looks the same to every caller.
use super::super::{
    Client, JobView, LogPage, Submission,
    client::conflict,
    pull::{LEASE_MS, LocalStatus, LocalTicket, PullClient, REQUEST_LIMIT, not_found, unanswered},
};
use super::engine_gate::Sink;
use crate::JobResult;
use anyhow::{Context, Result};
use std::{
    sync::{Mutex, PoisonError},
    time::Duration,
};
use tokio::time::{Instant, sleep, timeout};

#[cfg(test)]
mod tests;

/// How long the controller may stay away before a submitter gives up, from the
/// start of the first request that got no answer.
///
/// An agent that gets no answer has stopped its job, and stopped reporting its
/// end, one lease period after its last accepted renewal. The second period
/// covers what the submitter cannot see: that renewal may have been accepted
/// while the submitter's first failed request was open, which is
/// [`REQUEST_LIMIT`] at most for a pull job, and the agent's last report may
/// wait as long for its answer. After that, no job that ran when the outage
/// began can still end with a result. A controller whose database is locked is
/// not away: it answers, and an agent goes on reporting to it.
pub(super) const OUTAGE_LIMIT: Duration = Duration::from_millis(2 * LEASE_MS);

/// The pause after the first request without an answer. It doubles with each
/// further one, up to [`LONGEST_PAUSE`].
const FIRST_PAUSE: Duration = Duration::from_millis(250);
pub(super) const LONGEST_PAUSE: Duration = Duration::from_secs(1);

struct Silence {
    /// When the first request without an answer so far began. It may still be
    /// open, or have been given up for another one.
    since: Option<Instant>,
    /// Whether the user knows that the controller does not answer.
    told: bool,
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
        let cancelled = self.ask(|| self.client.cancel(id)).await;
        cancelled.map_err(|error| not_cancelled(id, error))
    }

    /// Cancels the job of an interrupted [`submit_with_key`](Self::submit_with_key)
    /// whose key nobody else has. The controller never accepts a submission
    /// with that key after this, so one that is still on its way starts no job.
    pub async fn withdraw(&self, key: &str) -> Result<()> {
        let cancelled = self.ask(|| self.client.cancel_submission(key)).await;
        cancelled.map(drop).with_context(|| uncancelled(key))
    }

    /// Like [`withdraw`](Self::withdraw), for a key that its user chose. It may
    /// name a job from before. That one is cancelled if `job` is a replay of
    /// it. If it is another job, this fails like the submission, and that job
    /// goes on.
    pub async fn withdraw_replay(&self, job: &Submission, key: &str) -> Result<()> {
        let named = self.ask(|| self.client.submission(key)).await;
        if named.with_context(|| uncancelled(key))?.is_none() {
            return self.withdraw(key).await;
        }
        // The key has its job, so this only asks whether it is the same one.
        let id = match self.submit_with_key(job, key).await {
            Ok(replayed) => replayed.id,
            Err(error) if conflict(&error) => return Err(error),
            Err(error) => return Err(error.context(uncancelled(key))),
        };
        self.cancel(id).await.map(drop)
    }
}

/// Adds to the `error` of a cancellation what it means for the job.
pub(super) fn not_cancelled(id: i64, error: anyhow::Error) -> anyhow::Error {
    // There is no such job to run on.
    let rest = if not_found(&error) {
        ""
    } else {
        " and may still run"
    };
    error.context(format!("job {id} was not cancelled{rest}"))
}

fn uncancelled(key: &str) -> String {
    format!("the job with key {key} was not cancelled and may still run")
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

    /// Asks for the status only once, for a caller that can go on without it.
    /// No answer counts as the start of an outage for the requests after it.
    pub(super) async fn status_now(&self, ticket: &LocalTicket) -> Result<String> {
        self.once(self.client.status(ticket)).await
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
            return Err(not_cancelled(id, error));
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
        let silence = Mutex::new(Silence {
            since: None,
            told: false,
            log,
        });
        Self { client, silence }
    }

    pub(super) fn client(&self) -> &'a C {
        self.client
    }

    /// Repeats `request` until the controller answers it, if only to refuse
    /// it, or has been away for [`OUTAGE_LIMIT`]. No try is left open past that,
    /// except that the first one gets at least [`REQUEST_LIMIT`]: a cancel sent
    /// late in an outage still reaches a controller that is just back. An outage
    /// counts across requests, so once it is over the limit each one is tried
    /// only once. A request that the caller drops before its answer counts too.
    async fn ask<T, F>(&self, request: impl Fn() -> F) -> Result<T>
    where
        F: Future<Output = Result<T>>,
    {
        let mut pause = FIRST_PAUSE;
        let mut least = REQUEST_LIMIT;
        loop {
            let started = Instant::now();
            self.opened(started);
            let limit = self.left().max(least);
            least = Duration::ZERO;
            let answer = timeout(limit, self.once(request())).await;
            let error = match answer.context("waiting for its reply") {
                Ok(Err(error)) if unanswered(&error) => error,
                Ok(answer) => return answer,
                Err(cut_short) => cut_short,
            };
            self.failed(started, &error);
            sleep(pause.min(self.left())).await;
            if self.left().is_zero() {
                return Err(error).with_context(|| {
                    format!(
                        "the controller did not answer for {} seconds",
                        OUTAGE_LIMIT.as_secs()
                    )
                });
            }
            pause = LONGEST_PAUSE.min(pause * 2);
        }
    }

    /// Makes a request and notes when it began, or that it was answered.
    async fn once<T>(&self, request: impl Future<Output = Result<T>>) -> Result<T> {
        self.opened(Instant::now());
        let answer = request.await;
        if !answer.as_ref().is_err_and(unanswered) {
            self.answered();
        }
        answer
    }

    /// Lets the next request without an answer begin a new outage, for a caller
    /// that asks nothing for a while. That time says nothing about the
    /// controller.
    pub(super) fn rest(&self) {
        let mut silence = self.silence.lock().unwrap_or_else(PoisonError::into_inner);
        silence.since = None;
    }

    fn opened(&self, now: Instant) {
        let mut silence = self.silence.lock().unwrap_or_else(PoisonError::into_inner);
        silence.since.get_or_insert(now);
    }

    /// How long the current outage, or one that begins now, may still last.
    pub(super) fn left(&self) -> Duration {
        let silence = self.silence.lock().unwrap_or_else(PoisonError::into_inner);
        let lasted = silence.since.map(|since| since.elapsed());
        OUTAGE_LIMIT.saturating_sub(lasted.unwrap_or_default())
    }

    /// Notes that a request which `started` then got no answer.
    fn failed(&self, started: Instant, error: &anyhow::Error) {
        let mut silence = self.silence.lock().unwrap_or_else(PoisonError::into_inner);
        silence.since.get_or_insert(started);
        if std::mem::replace(&mut silence.told, true) {
            return;
        }
        (silence.log)(&format!(
            "buildpool: the controller does not answer, retrying: {error:#}"
        ));
    }

    fn answered(&self) {
        let mut silence = self.silence.lock().unwrap_or_else(PoisonError::into_inner);
        silence.since = None;
        if std::mem::take(&mut silence.told) {
            (silence.log)("buildpool: the controller answers again");
        }
    }

    fn say(&self, line: &str) {
        let mut silence = self.silence.lock().unwrap_or_else(PoisonError::into_inner);
        (silence.log)(line);
    }
}
