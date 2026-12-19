//! The machine-readable end of a pull job, printed by `jobs watch --pull --json`.
use super::{PullJob, durable::JobInterrupted, spool};
use crate::{JobResult, Outcome, controller::pull::PullClient};
use serde::{Deserialize, Serialize};

#[cfg(test)]
mod tests;

/// How a pull job ended. Only `interrupted` is worth resubmitting: the
/// controller never retries a pull job itself.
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
    /// The worker was lost or the controller gave up on the job. Safe to resubmit.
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

/// The one JSON object that ends a watched pull job. Absent facts are null.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PullReport {
    pub id: i64,
    /// `succeeded`, `failed`, `cancelled`, `interrupted`, or `unknown` when
    /// the controller's final state was not established.
    pub status: String,
    /// The command's exit status; null when the command produced none.
    pub exit_code: Option<u8>,
    pub outcome: PullOutcome,
    pub error: Option<String>,
    pub worker: Option<String>,
    pub attempt: Option<u16>,
}

impl PullReport {
    fn ended(id: i64, outcome: PullOutcome, error: Option<String>) -> Self {
        let status = match outcome {
            PullOutcome::Succeeded => "succeeded",
            PullOutcome::Cancelled => "cancelled",
            PullOutcome::Interrupted => "interrupted",
            _ => "failed",
        };
        Self {
            id,
            status: status.into(),
            exit_code: None,
            outcome,
            error,
            worker: None,
            attempt: None,
        }
    }

    /// The wait failed before the controller's final state was established.
    fn unknown(id: i64, error: String) -> Self {
        Self {
            status: "unknown".into(),
            ..Self::ended(id, PullOutcome::Infrastructure, Some(error))
        }
    }

    fn finished(id: i64, result: &JobResult) -> Self {
        let outcome = if result.exit_code == 0 {
            PullOutcome::Succeeded
        } else {
            PullOutcome::Failed
        };
        Self {
            exit_code: Some(result.exit_code),
            worker: Some(result.worker.clone()),
            attempt: Some(result.attempts),
            ..Self::ended(id, outcome, None)
        }
    }
}

impl PullJob {
    /// Wait for the job and describe how it ended. Unlike [`PullJob::wait`]
    /// this never fails: whatever stops the wait is classified.
    pub async fn report(&self, client: &PullClient) -> PullReport {
        let id = self.id();
        match self.wait(client).await {
            Ok(Some(result)) => PullReport::finished(id, &result),
            Ok(None) => PullReport::ended(id, PullOutcome::Cancelled, None),
            Err(error) if error.is::<JobInterrupted>() => {
                PullReport::ended(id, PullOutcome::Interrupted, Some(format!("{error:#}")))
            }
            Err(error) => match spool::failure(&self.dir) {
                Ok(Some(message)) => {
                    // A result recorded by an agent that predates outcome
                    // tags carries none: it was an infrastructure failure.
                    let outcome = spool::failure_outcome(&self.dir);
                    PullReport::ended(id, outcome.into(), Some(message))
                }
                _ => PullReport::unknown(id, format!("{error:#}")),
            },
        }
    }
}
