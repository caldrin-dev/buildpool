//! The jobs of this process that wait for a slot, the longest wait first.
//!
//! Whichever job looks for a slot serves the whole line, so a free slot goes to
//! the first job that can use it, even while that job is busy with something
//! else, such as an AWS inventory refresh. A job that cannot use the slot is
//! passed over and holds nobody back. A pull claim serves the line too before it
//! takes room that is kept for these jobs.
use super::admission::{admits, is_spot, matches_request};
use crate::controller::is_locked;
use crate::{
    config::AwsConfig,
    fleet::{Candidate, FleetMembership},
    log::Failures,
    queue::Request,
    slots::{Slot, Slots},
};
use anyhow::{Error, Result};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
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
    /// Workers, for this look only.
    pub tried: HashSet<String>,
    /// Workers, until a time.
    pub workers: HashMap<String, Instant>,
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
    /// Whether the last round had no room for another job when it came to this one.
    held_back: bool,
    grant: Option<Grant>,
    wake: Arc<Notify>,
}

/// The job's own order, then its arrival for jobs that share one.
type Key = (i64, u64);

struct Waiting {
    jobs: BTreeMap<Key, Waiter>,
    /// The AWS workers found by the last job that renewed them.
    inventory: Vec<Candidate>,
    /// Rounds that ended at the question of a job other than the one that looked.
    failures: Failures,
}

impl Default for Waiting {
    fn default() -> Self {
        Self {
            jobs: BTreeMap::new(),
            inventory: Vec::new(),
            failures: Failures::new(
                "buildpool: finding a slot for another waiting job",
                "failed",
            ),
        }
    }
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
            held_back: false,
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

    /// Gives every free slot to the first job in line that can use it, at most `room` slots,
    /// and returns the room that is left. An error leaves none: what the rest of the line can
    /// use is not known then. It is logged, and the job it is about meets it when it looks.
    pub(super) fn serve(&self, aws: Option<&AwsConfig>, slots: &Slots, room: usize) -> usize {
        let mut waiting = self.waiting();
        let served = waiting.serve(aws, slots, room).map_err(|(_, error)| error);
        // The database logs a lockout itself.
        if !served.as_ref().is_err_and(is_locked) {
            waiting.failures.report(&served);
        }
        served.unwrap_or_default()
    }

    /// How many jobs have looked for a slot and wait for one.
    #[cfg(test)]
    pub(super) fn looked(&self) -> usize {
        let waiting = self.waiting();
        let looked = waiting.jobs.values().filter(|job| job.avoid.is_some());
        looked.count()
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
    /// A slot it was given earlier comes first. The jobs together get at most
    /// `room` slots. An error is about this job's own question: one about
    /// another job's is logged, and that job meets it when it looks itself.
    pub(super) fn ask(
        &self,
        avoid: Avoid,
        aws: Option<&AwsConfig>,
        slots: &Slots,
        room: usize,
    ) -> Result<Option<Grant>> {
        let mut waiting = self.line.waiting();
        if let Some(own) = waiting.jobs.get_mut(&self.key)
            && own.grant.is_none()
        {
            own.avoid = Some(avoid);
            let served = match waiting.serve(aws, slots, room) {
                Err((key, error)) if key == self.key || is_locked(&error) => return Err(error),
                served => served.map_err(|(_, error)| error),
            };
            waiting.failures.report(&served);
        }
        Ok(waiting.jobs.get_mut(&self.key).and_then(|own| {
            // Another job may look before this one does, and can then give it
            // another slot of a worker it tried.
            if let Some(avoid) = &mut own.avoid {
                avoid.tried.clear();
            }
            own.grant.take()
        }))
    }

    /// Whether the last look came to nothing because there was no room for
    /// another job, so that it says nothing about the slots.
    pub(super) fn held_back(&self) -> bool {
        let waiting = self.line.waiting();
        waiting.jobs.get(&self.key).is_some_and(|own| own.held_back)
    }

    /// Whether someone else's look gave this job a slot, which `ask` then returns.
    pub(super) fn has_grant(&self) -> bool {
        let waiting = self.line.waiting();
        waiting
            .jobs
            .get(&self.key)
            .is_some_and(|own| own.grant.is_some())
    }

    /// Returns once [`Self::has_grant`] is true.
    pub(super) async fn granted(&self) {
        while !self.has_grant() {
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
    /// Returns the room that is left. Stops at the first error, and says whose
    /// question it was: the next one would likely fail too, after another wait
    /// for the database.
    fn serve(
        &mut self,
        aws: Option<&AwsConfig>,
        slots: &Slots,
        mut room: usize,
    ) -> Result<usize, (Key, Error)> {
        let now = Instant::now();
        let mut refusals = Refusals::default();
        for (key, waiter) in &mut self.jobs {
            let Some(avoid) = &waiter.avoid else {
                continue;
            };
            waiter.held_back = room == 0;
            if waiter.held_back {
                continue;
            }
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
                let answer = slots.try_acquire_for_worker(worker, excluded, fleet);
                let Some(slot) = answer.map_err(|error| (*key, error))? else {
                    refusals.0.push((candidate.clone(), excluded.into()));
                    continue;
                };
                waiter.grant = Some(Grant {
                    candidate: candidate.clone(),
                    rest: choices[index + 1..].iter().copied().cloned().collect(),
                    slot,
                });
                waiter.avoid = None;
                room -= 1;
                waiter.wake.notify_one();
                break;
            }
        }
        Ok(room)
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
                let name = &candidate.worker.name;
                matches_request(candidate, &self.request, self.spot_first)
                    && admits(aws, candidate, &self.request)
                    && !avoid.tried.contains(name)
                    && avoid.workers.get(name).is_none_or(|until| now >= *until)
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
