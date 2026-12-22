//! Waits for the engine of a leased AWS slot to start.
//!
//! The controller may lease a slot as soon as AWS runs its instance. It has no
//! route to the engine, so it cannot tell whether the engine serves yet. Only
//! the agent can, and until then the instance's name may not resolve, or its
//! Tailscale forward may accept connections that nothing answers. The agent
//! therefore probes the engine before it opens a session. The wait runs inside
//! the job's one attempt while the agent renews the lease, so a cancellation,
//! an interruption notice or the agent stopping ends it early.
//!
//! A job that fails before its command started may have lost its engine, or
//! have failed on this side, for example without a Dagger client. The agent
//! asks the engine again to tell the two apart. Whether an engine is dead is
//! only ever read from a probe, never from another error.
use crate::{
    Worker,
    controller::EngineFault,
    egress::LEASED_SETUP,
    ended::EngineSilent,
    engine_probe::{Silence, probe},
};
use anyhow::{Context, Result};
use std::time::Duration;
use tokio::{
    net::TcpStream,
    time::{Instant, sleep},
};

/// Covers the first boot of a fleet member, whose bootstrap installs and pulls
/// the engine. An engine silent for longer is taken for dead.
const LIMIT: Duration = Duration::from_secs(10 * 60);
// The lease's egress credentials outlast the job's timeout by the setup
// budget. Leave part of it for the session and network checks after the wait.
const _: () = assert!(LIMIT.as_secs() + 2 * 60 <= LEASED_SETUP.as_secs());

#[cfg(test)]
mod fault_tests;
#[cfg(test)]
mod tests;

pub(super) struct Start {
    limit: Duration,
    probe: Duration,
    pause: Duration,
    /// How long an engine that had answered may take to do so again, for
    /// example while its service restarts.
    again: Duration,
    /// Where tests dial instead of the leased name, so they need no network.
    #[cfg(test)]
    pub(super) dial: Option<String>,
}

impl Default for Start {
    fn default() -> Self {
        Self {
            limit: LIMIT,
            probe: Duration::from_secs(5),
            pause: Duration::from_secs(1),
            again: Duration::from_secs(15),
            #[cfg(test)]
            dial: None,
        }
    }
}

fn silent(silence: &Silence, detail: String) -> EngineSilent {
    let fault = if silence.refused {
        EngineFault::Refused
    } else {
        EngineFault::Unanswered
    };
    EngineSilent { fault, detail }
}

impl Start {
    #[cfg(test)]
    pub(super) fn quick(limit: Duration) -> Self {
        Self {
            limit,
            probe: Duration::from_millis(100),
            pause: Duration::from_millis(10),
            again: Duration::from_millis(50),
            dial: None,
        }
    }

    fn address<'a>(&'a self, worker: &'a Worker) -> Result<&'a str> {
        let address = worker
            .engine
            .as_deref()
            .and_then(|engine| engine.strip_prefix("tcp://"))
            .context("a leased engine must use TCP")?;
        #[cfg(test)]
        let address = self.dial.as_deref().unwrap_or(address);
        Ok(address)
    }

    /// Returns once the engine answers: `None` if it did at once, otherwise
    /// the end of the setup time that a cold start may still use. Fails with
    /// [`EngineSilent`] when the engine stays silent for the whole limit.
    pub(super) async fn answered(&self, worker: &Worker, job: &str) -> Result<Option<Instant>> {
        let address = self.address(worker)?;
        let name = &worker.name;
        let started = Instant::now();
        let deadline = started + self.limit;
        let mut cold = false;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let Err(error) = probe(TcpStream::connect(address), self.probe.min(left)).await else {
                if cold {
                    let waited = started.elapsed().as_secs();
                    crate::log_line!(
                        "buildpool: job {job}: the engine of {name} answers after {waited}s"
                    );
                }
                return Ok(cold.then_some(deadline));
            };
            if !cold {
                crate::log_line!(
                    "buildpool: job {job}: waiting for the engine of {name} ({error})"
                );
                cold = true;
            }
            if Instant::now() + self.pause >= deadline {
                let detail = format!(
                    "the engine of leased worker {name} did not start within {:?} ({error}); \
                     check that worker's bootstrap and Tailscale connection",
                    self.limit
                );
                return Err(silent(&error, detail).into());
            }
            sleep(self.pause).await;
        }
    }

    /// `error` ended a job before its command started, after the engine had
    /// answered. Adds [`EngineSilent`] if the engine no longer does.
    pub(super) async fn explain(&self, error: anyhow::Error, worker: &Worker) -> anyhow::Error {
        if error.is::<EngineSilent>() {
            return error;
        }
        let Ok(address) = self.address(worker) else {
            return error;
        };
        let deadline = Instant::now() + self.again;
        loop {
            let Err(silence) = probe(TcpStream::connect(address), self.probe).await else {
                return error;
            };
            if Instant::now() + self.pause >= deadline {
                let name = &worker.name;
                let detail =
                    format!("the engine of leased worker {name} stopped answering ({silence})");
                return error.context(silent(&silence, detail));
            }
            sleep(self.pause).await;
        }
    }
}
