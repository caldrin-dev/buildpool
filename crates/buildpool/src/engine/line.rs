//! The jobs of this process that wait for a slot, the longest wait first.
//!
//! Whichever job looks for a slot serves the whole line, so a free slot goes to
//! the first job that can use it, even while that job is busy with something
//! else, such as an AWS inventory refresh. A job that cannot use the slot is
//! passed over and holds nobody back.
use crate::fleet::{Candidate, FleetMembership};
use crate::slots::{Slot, Slots};
use anyhow::Result;
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio::sync::Notify;

/// A worker that a job can use now, except for the `excluded` slots.
pub(super) struct Want {
    pub candidate: Candidate,
    pub excluded: Vec<u16>,
}

/// The slot a job was given. `rest` is what it wanted less.
pub(super) struct Grant {
    pub want: Want,
    pub rest: Vec<Want>,
    pub slot: Slot,
}

#[derive(Default)]
struct Waiter {
    /// In order of preference. Empty while the job holds a slot.
    wants: Vec<Want>,
    grant: Option<Grant>,
    wake: Arc<Notify>,
}

/// The job's own order, then its arrival for jobs that share one.
type Key = (i64, u64);

#[derive(Default)]
pub(super) struct Line {
    waiters: Mutex<BTreeMap<Key, Waiter>>,
    arrivals: AtomicU64,
}

impl Line {
    /// Takes the place `order` gives a job. The job leaves the line, and gives
    /// back a slot it has not taken yet, when the place is dropped.
    pub(super) fn join(&self, order: i64) -> Place<'_> {
        let key = (order, self.arrivals.fetch_add(1, Ordering::Relaxed));
        let waiter = Waiter::default();
        let wake = waiter.wake.clone();
        self.waiters().insert(key, waiter);
        Place {
            line: self,
            key,
            wake,
        }
    }

    /// Every update leaves the map consistent, so a panic elsewhere does not spoil it.
    fn waiters(&self) -> MutexGuard<'_, BTreeMap<Key, Waiter>> {
        self.waiters.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

pub(super) struct Place<'a> {
    line: &'a Line,
    key: Key,
    wake: Arc<Notify>,
}

impl Place<'_> {
    /// Replaces what this job wants, gives every free slot to the first job in
    /// line that can use it, and returns the slot this job got, if any. A slot
    /// it was given earlier comes first.
    pub(super) fn ask(&self, wants: Vec<Want>, slots: &Slots) -> Result<Option<Grant>> {
        let mut waiters = self.line.waiters();
        let own = waiters.entry(self.key).or_default();
        if own.grant.is_none() {
            own.wants = wants;
            serve(&mut waiters, self.key, slots)?;
        }
        Ok(waiters
            .get_mut(&self.key)
            .and_then(|waiter| waiter.grant.take()))
    }

    /// Returns once another job's look gave this job a slot, which `ask` then returns.
    pub(super) async fn granted(&self) {
        while !self
            .line
            .waiters()
            .get(&self.key)
            .is_some_and(|waiter| waiter.grant.is_some())
        {
            self.wake.notified().await;
        }
    }
}

impl Drop for Place<'_> {
    fn drop(&mut self) {
        // The lock is free again before an unused slot is released.
        let left = self.line.waiters().remove(&self.key);
        drop(left);
    }
}

fn serve(waiters: &mut BTreeMap<Key, Waiter>, own: Key, slots: &Slots) -> Result<()> {
    // Workers with nothing to give in this round, so that a long line asks
    // about each of them once.
    let mut refused: Vec<(String, Option<FleetMembership>)> = Vec::new();
    for (key, waiter) in waiters {
        for index in 0..waiter.wants.len() {
            let Want {
                candidate,
                excluded,
            } = &waiter.wants[index];
            let name = &candidate.worker.name;
            let fleet = candidate
                .target
                .as_ref()
                .and_then(|target| target.fleet.as_ref());
            if refused
                .iter()
                .any(|(worker, member)| worker == name && member.as_ref() == fleet)
            {
                continue;
            }
            match slots.try_acquire_for_worker(&candidate.worker, excluded, fleet) {
                Ok(Some(slot)) => {
                    let mut wants = std::mem::take(&mut waiter.wants).into_iter().skip(index);
                    waiter.grant = wants.next().map(|want| Grant {
                        want,
                        rest: wants.collect(),
                        slot,
                    });
                    waiter.wake.notify_one();
                    break;
                }
                Ok(None) if excluded.is_empty() => refused.push((name.clone(), fleet.cloned())),
                Ok(None) => {}
                Err(error) if *key == own => return Err(error),
                // It fails the job that wants this worker when that job looks itself.
                Err(_) => {}
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
