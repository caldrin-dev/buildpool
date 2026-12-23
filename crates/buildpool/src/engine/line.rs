//! The jobs of this process that wait for a slot, the longest wait first.
//!
//! Whichever job looks for a slot serves the whole line, so a free slot goes to
//! the first job that can use it, even while that job is busy with something
//! else, such as an AWS inventory refresh. A job that cannot use the slot is
//! passed over and holds nobody back.
use super::admission::{admits, is_spot, matches_request};
use crate::{
    config::AwsConfig,
    fleet::{Candidate, FleetMembership},
    queue::Request,
    slots::{Slot, Slots},
};
use anyhow::Result;
use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio::{sync::Notify, time::Instant};

/// What a job can run on. It stays the same while the job waits.
pub(super) struct Need {
    pub request: Request,
    /// It prefers Spot to every other slot.
    pub spot_first: bool,
    /// The configured workers it can use. AWS workers come from the inventory.
    pub workers: Vec<Candidate>,
}

/// What a job leaves out after its own attempts.
#[derive(Default)]
pub(super) struct Avoid {
    /// Workers, until a time or else until the job looks again.
    pub workers: HashMap<String, Option<Instant>>,
    pub slots: HashMap<String, Vec<u16>>,
}

/// The slot a job was given, and the workers it liked less.
pub(super) struct Grant {
    pub candidate: Candidate,
    pub rest: Vec<Candidate>,
    pub slot: Slot,
}

struct Waiter {
    need: Need,
    /// None until the job first looks, and while it holds a slot.
    avoid: Option<Avoid>,
    /// Whether the inventory was renewed since the job joined. An older one may
    /// name workers that are long gone.
    inventoried: bool,
    grant: Option<Grant>,
    wake: Arc<Notify>,
}

/// The job's own order, then its arrival for jobs that share one.
type Key = (i64, u64);

#[derive(Default)]
struct Waiting {
    jobs: BTreeMap<Key, Waiter>,
    /// The AWS workers found by the last job that renewed them.
    inventory: Vec<Candidate>,
}

#[derive(Default)]
pub(super) struct Line {
    waiting: Mutex<Waiting>,
    arrivals: AtomicU64,
}

impl Line {
    /// Takes the place `order` gives a job. The job leaves the line, and gives
    /// back a slot it has not taken yet, when the place is dropped.
    pub(super) fn join(&self, order: i64, need: Need) -> Place<'_> {
        let key = (order, self.arrivals.fetch_add(1, Ordering::Relaxed));
        let wake = Arc::new(Notify::new());
        let waiter = Waiter {
            need,
            avoid: None,
            inventoried: false,
            grant: None,
            wake: wake.clone(),
        };
        self.waiting().jobs.insert(key, waiter);
        Place {
            line: self,
            key,
            wake,
        }
    }

    /// Every update leaves the line consistent, so a panic elsewhere does not spoil it.
    fn waiting(&self) -> MutexGuard<'_, Waiting> {
        self.waiting.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

pub(super) struct Place<'a> {
    line: &'a Line,
    key: Key,
    wake: Arc<Notify>,
}

impl Place<'_> {
    /// Tells the whole line which AWS workers there are now.
    pub(super) fn renew(&self, inventory: Vec<Candidate>) {
        let mut waiting = self.line.waiting();
        waiting.inventory = inventory;
        for waiter in waiting.jobs.values_mut() {
            waiter.inventoried = true;
        }
    }

    /// Replaces what this job leaves out, gives every free slot to the first
    /// job in line that can use it, and returns the slot this job got, if any.
    /// A slot it was given earlier comes first.
    pub(super) fn ask(
        &self,
        avoid: Avoid,
        aws: Option<&AwsConfig>,
        slots: &Slots,
    ) -> Result<Option<Grant>> {
        let mut waiting = self.line.waiting();
        let mut served = Ok(());
        if let Some(own) = waiting.jobs.get_mut(&self.key)
            && own.grant.is_none()
        {
            own.avoid = Some(avoid);
            served = waiting.serve(aws, slots);
        }
        let own = waiting.jobs.get_mut(&self.key);
        match own.and_then(|own| own.grant.take()) {
            // An error further down the line does not cost this job its slot.
            Some(grant) => Ok(Some(grant)),
            None => served.map(|()| None),
        }
    }

    /// Returns once another job's look gave this job a slot, which `ask` then returns.
    pub(super) async fn granted(&self) {
        while !self
            .line
            .waiting()
            .jobs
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
        let left = self.line.waiting().jobs.remove(&self.key);
        drop(left);
    }
}

impl Waiting {
    /// Stops at the first error: the next question would likely fail too, after
    /// another wait for the database.
    fn serve(&mut self, aws: Option<&AwsConfig>, slots: &Slots) -> Result<()> {
        let now = Instant::now();
        let mut refusals = Refusals::default();
        for waiter in self.jobs.values_mut() {
            let Some(avoid) = &waiter.avoid else {
                continue;
            };
            let inventory: &[_] = if waiter.inventoried {
                &self.inventory
            } else {
                &[]
            };
            let choices = waiter.need.choices(avoid, inventory, aws, now);
            for (index, candidate) in choices.iter().copied().enumerate() {
                let worker = &candidate.worker;
                let excluded = avoid.slots.get(&worker.name).map_or(&[][..], Vec::as_slice);
                if refusals.cover(candidate, excluded) {
                    continue;
                }
                let fleet = membership(candidate);
                let Some(slot) = slots.try_acquire_for_worker(worker, excluded, fleet)? else {
                    refusals.0.push((candidate.clone(), excluded.into()));
                    continue;
                };
                waiter.grant = Some(Grant {
                    candidate: candidate.clone(),
                    rest: choices[index + 1..].iter().copied().cloned().collect(),
                    slot,
                });
                waiter.avoid = None;
                waiter.wake.notify_one();
                break;
            }
        }
        Ok(())
    }
}

impl Need {
    /// The workers the job can use at `now`, in order of preference.
    fn choices<'a>(
        &'a self,
        avoid: &Avoid,
        inventory: &'a [Candidate],
        aws: Option<&AwsConfig>,
        now: Instant,
    ) -> Vec<&'a Candidate> {
        let mut choices: Vec<_> = self
            .workers
            .iter()
            .chain(inventory)
            .filter(|candidate| {
                let left_out = avoid.workers.get(&candidate.worker.name);
                matches_request(candidate, &self.request, self.spot_first)
                    && admits(aws, candidate, &self.request)
                    && left_out.is_none_or(|until| until.is_some_and(|until| now >= until))
            })
            .collect();
        if self.spot_first {
            choices.sort_by_key(|candidate| !is_spot(candidate));
        }
        choices
    }
}

fn membership(candidate: &Candidate) -> Option<&FleetMembership> {
    candidate.target.as_ref()?.fleet.as_ref()
}

/// Workers that had no slot to give in this round, each with the slots that the
/// question left out, so that a long line does not ask the same again.
#[derive(Default)]
struct Refusals(Vec<(Candidate, Vec<u16>)>);

impl Refusals {
    /// Whether `candidate` has nothing to give a job that leaves out `excluded`.
    fn cover(&self, candidate: &Candidate, excluded: &[u16]) -> bool {
        (1..=candidate.worker.slots.get()).all(|slot| excluded.contains(&slot))
            || self.0.iter().any(|(refused, without)| {
                refused.worker.name == candidate.worker.name
                    && membership(refused) == membership(candidate)
                    && without.iter().all(|slot| excluded.contains(slot))
            })
    }
}

#[cfg(test)]
mod tests;
