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
//! Only a wait that ran to its end calls an engine dead. A job that fails later
//! says nothing about its engine: the next job's own wait finds out.
use crate::{
    Worker, controller::EngineFault, egress::LEASED_SETUP, ended::EngineSilent, engine_probe::probe,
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
mod tests;

pub(super) struct Start {
    limit: Duration,
    probe: Duration,
    pause: Duration,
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
            #[cfg(test)]
            dial: None,
        }
    }
}

impl Start {
    #[cfg(test)]
    pub(super) fn quick(limit: Duration) -> Self {
        Self {
            limit,
            probe: Duration::from_millis(100),
            pause: Duration::from_millis(10),
            dial: None,
        }
    }

    /// Gives a leased engine no time to start: one probe of this length decides.
    #[cfg(test)]
    pub(super) fn probe_once(&mut self, probe: Duration) {
        self.limit = Duration::ZERO;
        self.probe = probe;
    }

    /// Returns once the engine answers: `None` if it did at once, otherwise
    /// the end of the setup time that a cold start may still use. Fails with
    /// [`EngineSilent`] when the engine stays silent for the whole limit. The
    /// last probe starts within the limit or one pause later, and gets its full
    /// time, because it decides what is said about the engine.
    pub(super) async fn answered(&self, worker: &Worker, job: &str) -> Result<Option<Instant>> {
        let address = worker
            .engine
            .as_deref()
            .and_then(|engine| engine.strip_prefix("tcp://"))
            .context("a leased engine must use TCP")?;
        #[cfg(test)]
        let address = self.dial.as_deref().unwrap_or(address);
        let name = &worker.name;
        let started = Instant::now();
        let deadline = started + self.limit;
        let mut cold = false;
        loop {
            let Err(silence) = probe(TcpStream::connect(address), self.probe).await else {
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
                    "buildpool: job {job}: waiting for the engine of {name} ({silence})"
                );
                cold = true;
            }
            if Instant::now() >= deadline {
                let fault = if silence.refused {
                    EngineFault::Refused
                } else {
                    EngineFault::Unanswered
                };
                let detail = format!(
                    "the engine of leased worker {name} did not start within {:?} ({silence}); \
                     check that worker's bootstrap and Tailscale connection",
                    self.limit
                );
                return Err(EngineSilent { fault, detail }.into());
            }
            sleep(self.pause).await;
        }
    }
}
