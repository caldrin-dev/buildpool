//! Keeps a job off an engine slot that still runs an earlier one.
//!
//! A client that vanished without closing its connection leaves its session, and
//! the command in it, on the engine until the engine or the network gives the
//! connection up. The slot's lease may end long before that. An engine that
//! serves one slot lists the sessions it has, whoever opened them, so a job asks
//! it and starts nothing until its own session is the only one.
//!
//! A session leaves the list when its last connection is gone. By then the
//! engine has cancelled its commands and kills their processes. A session that
//! is closing in order is therefore never waited for.
use crate::{
    controller::EngineFault, dagger::Session, ended::EngineUnusable, queue::milliseconds,
    slots::Slot,
};
use anyhow::{Context, Result, bail};
use std::time::Duration;
use tokio::time::{Instant, sleep_until, timeout_at};

/// An engine drops a client that stopped answering its health checks after
/// about 80 seconds, unless one of the client's queries stays connected.
pub(super) const LIMIT: Duration = Duration::from_secs(120);

#[cfg(test)]
mod tests;

pub(super) struct Occupancy {
    limit: Duration,
    pause: Duration,
}

impl Default for Occupancy {
    fn default() -> Self {
        Self {
            limit: LIMIT,
            pause: Duration::from_secs(1),
        }
    }
}

impl Occupancy {
    #[cfg(test)]
    pub(super) fn quick(limit: Duration) -> Self {
        Self {
            limit,
            pause: Duration::from_millis(10),
        }
    }

    /// Returns once `session` is the only one on the engine of `slot`, which
    /// must serve no other slot. Fails when the engine does not say so within
    /// the limit, or `until` if that is earlier, with [`EngineUnusable`] if it
    /// listed another session: the next job on the slot would most likely wait
    /// in vain too.
    pub(super) async fn ended(
        &self,
        session: &Session,
        slot: &Slot,
        job: &str,
        until: Option<Instant>,
    ) -> Result<()> {
        let place = format!("slot {} of {}", slot.number, slot.worker.name);
        let started = Instant::now();
        let limit = until.map_or(self.limit, |until| {
            self.limit.min(until.saturating_duration_since(started))
        });
        let deadline = started + limit;
        let mut waiting = false;
        while let Ok(clients) = timeout_at(deadline, session.clients()).await {
            let clients = clients
                .with_context(|| format!("asking the engine of {place} for its sessions"))?;
            match clients.len() {
                0 => bail!("the engine of {place} does not list this job's own session"),
                1 => {
                    if waiting {
                        crate::log_line!(
                            "buildpool: job {job}: {place} is free after {}s",
                            started.elapsed().as_secs()
                        );
                    }
                    return Ok(());
                }
                _ => {}
            }
            if !waiting {
                crate::log_line!(
                    "buildpool: job {job}: waiting for an earlier session on {place} to end"
                );
                waiting = true;
            }
            // A caller that ends at `until` must get the reason below first.
            sleep_until(deadline.min(Instant::now() + self.pause)).await;
        }
        let limit = Duration::from_millis(milliseconds(limit));
        if waiting {
            let detail = format!(
                "{place} still has an earlier session after {limit:?}, whose command may still \
                 run; this job did not start"
            );
            let fault = EngineFault::Occupied;
            return Err(EngineUnusable { fault, detail }.into());
        }
        bail!("the engine of {place} did not list its sessions within {limit:?}")
    }
}
