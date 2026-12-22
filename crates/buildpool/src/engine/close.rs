//! How long a job's engine session may take to close.
use anyhow::{Result, bail};
use std::time::Duration;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;

#[cfg(test)]
mod tests;

/// How long a session may take to close if its job must stop, or ended without
/// a command result.
pub(crate) const SESSION_STOP: Duration = Duration::from_secs(5);

pub(super) struct Closing {
    /// The limit for a job that must stop, or ended without a command result.
    pub stop: Duration,
    /// The limit for a pull job whose command has returned its result.
    pub finished: Duration,
}

impl Default for Closing {
    fn default() -> Self {
        Self {
            stop: SESSION_STOP,
            // The Dagger client gives its own shutdown request 10 seconds. The
            // submitter allows a minute on top of the job's own limits.
            finished: Duration::from_secs(20),
        }
    }
}

impl Closing {
    /// Waits for `shutdown` to close the session of a job. `finished` says
    /// whether its command has returned a result that waits to be reported.
    /// Once `cancel` fires the lease may be about to expire, and the result
    /// must still be reported before that, so only the short limit is left.
    pub(super) async fn close(
        &self,
        shutdown: impl Future<Output = Result<()>>,
        finished: bool,
        cancel: &CancellationToken,
    ) -> Result<()> {
        let limit = async {
            if finished {
                tokio::select! {
                    () = sleep(self.finished.saturating_sub(self.stop)) => {}
                    () = cancel.cancelled() => {}
                }
            }
            sleep(self.stop).await;
        };
        tokio::select! {
            biased;
            closed = shutdown => closed,
            () = limit => bail!("worker cleanup timed out"),
        }
    }
}
