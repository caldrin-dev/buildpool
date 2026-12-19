//! The machine-readable end of a pull job, printed by `jobs watch --pull --json`.
use super::{
    PullJob,
    durable::{JobInterrupted, Settled},
    spool,
};
use crate::{
    JobResult, Outcome,
    controller::pull::{PullClient, PullTiming},
};
use serde::{Deserialize, Serialize};
use std::path::Path;

#[cfg(test)]
mod tests;

/// How a pull job ended. Only `interrupted` is worth resubmitting: the
/// controller never runs a pull job a second time.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PullOutcome {
    /// The command exited with status 0.
    Succeeded,
    /// The command ran and exited with a nonzero status.
    Failed,
    /// The command exceeded its execution timeout.
    Timeout,
    /// No slot was ready before the queue deadline.
    QueueDeadline,
    /// The worker was lost or fenced the attempt, or the controller gave up
    /// on it. Safe to resubmit.
    Interrupted,
    /// The job was cancelled.
    Cancelled,
    /// Buildpool failed to run the job, or its end could not be established.
    Infrastructure,
}

impl From<Outcome> for PullOutcome {
    fn from(outcome: Outcome) -> Self {
        match outcome {
            Outcome::Passed => Self::Succeeded,
            Outcome::ExitNonzero => Self::Failed,
            Outcome::Timeout => Self::Timeout,
            Outcome::QueueDeadline => Self::QueueDeadline,
            Outcome::Interrupted => Self::Interrupted,
            Outcome::Cancelled => Self::Cancelled,
            Outcome::InfrastructureError => Self::Infrastructure,
        }
    }
}

/// The controller's final state for the job, as the watcher read it.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PullStatus {
    Succeeded,
    Failed,
    Cancelled,
    Interrupted,
    /// The wait failed before the controller's final state was read.
    Unknown,
}

impl PullStatus {
    fn of(status: &str) -> Self {
        match status {
            "succeeded" => Self::Succeeded,
            "failed" => Self::Failed,
            "cancelled" => Self::Cancelled,
            "interrupted" => Self::Interrupted,
            _ => Self::Unknown,
        }
    }
}

/// The one JSON object that ends a watched pull job. Absent facts are null.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PullReport {
    pub id: i64,
    pub status: PullStatus,
    /// The command's exit status; null when the command produced none.
    pub exit_code: Option<u8>,
    pub outcome: PullOutcome,
    pub error: Option<String>,
    pub worker: Option<String>,
    pub attempt: Option<u16>,
    /// The job's queue wait and source sync; null when the controller
    /// recorded neither.
    pub timing: Option<PullTiming>,
}

impl PullReport {
    fn ended(id: i64, status: PullStatus, outcome: PullOutcome, error: Option<String>) -> Self {
        Self {
            id,
            status,
            exit_code: None,
            outcome,
            error,
            worker: None,
            attempt: None,
            timing: None,
        }
    }

    fn finished(id: i64, status: PullStatus, result: &JobResult) -> Self {
        let outcome = if result.exit_code == 0 {
            PullOutcome::Succeeded
        } else {
            PullOutcome::Failed
        };
        Self {
            exit_code: Some(result.exit_code),
            worker: Some(result.worker.clone()),
            attempt: Some(result.attempts),
            ..Self::ended(id, status, outcome, None)
        }
    }
}

impl PullJob {
    /// Wait for the job and describe how it ended. Unlike [`PullJob::wait`]
    /// this never fails: whatever stops the wait is classified.
    pub async fn report(&self, client: &PullClient) -> PullReport {
        let mut report = self.describe(client).await;
        if report.status != PullStatus::Unknown {
            // The job is terminal, so its timing no longer changes. A failed
            // read leaves it null rather than failing the report.
            report.timing = self
                .timing(client)
                .await
                .filter(|timing| *timing != PullTiming::default());
        }
        report
    }

    async fn describe(&self, client: &PullClient) -> PullReport {
        let id = self.id();
        let settled = match self.settle(client).await {
            Ok(settled) => settled,
            Err(error) => {
                let error = Some(format!("{error:#}"));
                return PullReport::ended(
                    id,
                    PullStatus::Unknown,
                    PullOutcome::Infrastructure,
                    error,
                );
            }
        };
        match settled {
            Settled::Cancelled => {
                PullReport::ended(id, PullStatus::Cancelled, PullOutcome::Cancelled, None)
            }
            Settled::Interrupted(reason) => PullReport::ended(
                id,
                PullStatus::Interrupted,
                PullOutcome::Interrupted,
                Some(JobInterrupted(reason).to_string()),
            ),
            Settled::Finished(succeeded) => {
                let status = if succeeded {
                    PullStatus::Succeeded
                } else {
                    PullStatus::Failed
                };
                match self.collect(succeeded).await {
                    Ok(result) => PullReport::finished(id, status, &result),
                    Err(error) => {
                        let (outcome, error) = unfinished(&self.dir, None, &error);
                        PullReport::ended(id, status, outcome, Some(error))
                    }
                }
            }
            Settled::Unfinished(job) => {
                let (outcome, error) = unfinished(&self.dir, job.outcome, &job.error);
                PullReport::ended(id, PullStatus::of(&job.status), outcome, Some(error))
            }
        }
    }
}

/// Classify a job the controller ended as succeeded or failed, but whose
/// command result this machine cannot collect. `controller` is the outcome
/// the controller recorded, if it reports one.
fn unfinished(
    dir: &Path,
    controller: Option<Outcome>,
    error: &anyhow::Error,
) -> (PullOutcome, String) {
    if let Ok(Some(message)) = spool::failure(dir) {
        // A result recorded by an agent that predates outcome tags carries
        // none: it was an infrastructure failure. The controller did not
        // cancel this job, or it would say so: an attempt cancelled here was
        // fenced by its worker (a failed lease renewal, a clock jump or the
        // agent stopping), which is an interruption.
        return match spool::failure_outcome(dir) {
            Outcome::Cancelled => (
                PullOutcome::Interrupted,
                format!("the worker fenced the attempt: {message}"),
            ),
            outcome => (outcome.into(), message),
        };
    }
    match controller {
        // The command ran, but its worker fenced the attempt before it
        // reported the result, so the controller recorded no exit status.
        Some(Outcome::InfrastructureError) if spool::has_result(dir) => (
            PullOutcome::Interrupted,
            "the worker fenced the attempt after its command ran, so its result is withheld".into(),
        ),
        // The controller ended the job without a run, such as at its queue
        // deadline or when it could not hand the job to a worker.
        Some(outcome) if !matches!(outcome, Outcome::Passed | Outcome::ExitNonzero) => {
            (outcome.into(), format!("{error:#}"))
        }
        // The command ran, but its result was not collected here, or the
        // controller is too old to say how the job ended.
        _ => (PullOutcome::Infrastructure, format!("{error:#}")),
    }
}
