//! Giving back slots and gates, also when the database fails at that moment.
//!
//! A slot is given back while its owner is dropped, which cannot wait for a database that stays
//! locked. A release that failed is therefore kept here, and the scheduler repeats it. The list
//! lives only in memory: the next controller clears these rows when it opens the database.
use super::{Database, activity};
use crate::dagger::retry_pause;
use anyhow::Result;
use rusqlite::{Connection, params};
use std::time::{Duration, Instant};

#[cfg(test)]
mod tests;

#[derive(PartialEq)]
pub(super) enum Hold {
    Slot { worker: String, number: u16 },
    Gate(String),
}

impl Hold {
    fn release(&self, tx: &Connection) -> Result<()> {
        match self {
            Self::Slot { worker, number } => {
                tx.execute(
                    "INSERT INTO worker_runtime_normal_release(worker,slot) SELECT ?1,?2 WHERE EXISTS (
                        SELECT 1 FROM worker_runtime_rollout WHERE worker=?1 AND observed_runtime_sha256 IS NULL
                    )",
                    params![worker, number],
                )?;
                tx.execute(
                    "DELETE FROM leases WHERE worker=?1 AND slot=?2",
                    params![worker, number],
                )?;
                tx.execute(
                    "DELETE FROM worker_runtime_normal_release WHERE worker=?1 AND slot=?2",
                    params![worker, number],
                )?;
                activity(tx, worker)
            }
            Self::Gate(name) => {
                tx.execute("DELETE FROM gates WHERE name=?1", [name])?;
                Ok(())
            }
        }
    }

    /// Whether a pull job has the slot, which is never the lease that was to be released.
    fn is_pull_lease(&self, tx: &Connection) -> Result<bool> {
        let Self::Slot { worker, number } = self else {
            return Ok(false);
        };
        Ok(tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM leases JOIN pull_jobs USING(job_id)
             WHERE leases.worker=?1 AND leases.slot=?2)",
            params![worker, number],
            |row| row.get(0),
        )?)
    }
}

/// The releases that failed.
///
/// A failed release leaves its row in place, and the row keeps everyone else out. Should a
/// release fail and yet be committed, someone else can take the slot or gate before the repeat.
/// Taking it as the controller drops the entry, and a repeat passes over a pull job's lease.
#[derive(Default)]
pub(in crate::controller) struct Unreleased {
    holds: Vec<Hold>,
    /// When to try again after a repeat that failed, and the pause that led to it.
    retry: Option<(Instant, Duration)>,
}

impl Unreleased {
    /// The controller took `hold` anew, so its earlier release was committed after all.
    pub(super) fn taken(&mut self, hold: &Hold) {
        self.holds.retain(|kept| kept != hold);
    }
}

impl Database {
    pub(crate) fn release_gate(&self, name: &str) -> Result<()> {
        self.release(Hold::Gate(name.into()))
    }

    pub(crate) fn release_slot(&self, name: &str, slot: u16) -> Result<()> {
        self.release(Hold::Slot {
            worker: name.into(),
            number: slot,
        })
    }

    /// Tries once. After an error, [`Self::repeat_releases`] goes on.
    fn release(&self, hold: Hold) -> Result<()> {
        let mut unreleased = self.unreleased()?;
        let released = self.transaction(|tx| hold.release(tx));
        if released.is_err() {
            unreleased.holds.push(hold);
        }
        released
    }

    /// Repeats the releases that failed, all in one transaction. Returns `None` if there are
    /// none or the pause after the last failure is not over at `now`. Without `now` the pause
    /// does not count, for a controller that stops and does not come back to this.
    pub(crate) fn repeat_releases(&self, now: Option<Instant>) -> Option<Result<()>> {
        let mut unreleased = match self.unreleased() {
            Ok(unreleased) => unreleased,
            Err(error) => return Some(Err(error)),
        };
        let pausing = now
            .zip(unreleased.retry)
            .is_some_and(|(now, (at, _))| now < at);
        if unreleased.holds.is_empty() || pausing {
            return None;
        }
        let started = Instant::now();
        let released = self.transaction(|tx| {
            for hold in &unreleased.holds {
                if !hold.is_pull_lease(tx)? {
                    hold.release(tx)?;
                }
            }
            Ok(())
        });
        if released.is_ok() {
            *unreleased = Unreleased::default();
        } else {
            let took = started.elapsed();
            let pause = retry_pause(unreleased.retry.map(|(_, pause)| pause), took);
            unreleased.retry = Some((now.unwrap_or(started) + took + pause, pause));
        }
        Some(released)
    }
}
