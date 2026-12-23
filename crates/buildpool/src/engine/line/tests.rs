use super::*;
use crate::{Provider, config::Worker};
use std::{num::NonZeroU16, path::Path, time::Duration};
use tempfile::TempDir;

fn worker(name: &str, slots: u16) -> Worker {
    Worker {
        name: name.into(),
        provider: Provider::Mac,
        platform: "linux/amd64".into(),
        slots: NonZeroU16::new(slots).unwrap(),
        engine: None,
    }
}

fn candidate(worker: &Worker) -> Candidate {
    Candidate {
        worker: worker.clone(),
        target: None,
    }
}

/// A job that can use `workers`, the best one first.
fn need(workers: &[&Worker]) -> Need {
    Need {
        request: Request {
            platform: "linux/amd64".into(),
            provider: None,
            spot: false,
            submitted_ms: 0,
            pull: false,
        },
        spot_first: false,
        workers: workers.iter().map(|worker| candidate(worker)).collect(),
    }
}

fn slot(grant: Option<Grant>) -> Option<(String, u16)> {
    grant.map(|grant| (grant.slot.worker.name.clone(), grant.slot.number))
}

struct Scene {
    dir: TempDir,
    slots: Slots,
    line: Line,
}

impl Scene {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let slots = Slots::open(dir.path()).unwrap();
        let line = Line::default();
        Self { dir, slots, line }
    }

    /// `place` looks for a slot and leaves nothing out.
    fn look(&self, place: &Place) -> Result<Option<Grant>> {
        self.look_within(place, usize::MAX)
    }

    /// The same, when only `room` more jobs may get a slot.
    fn look_within(&self, place: &Place, room: usize) -> Result<Option<Grant>> {
        place.ask(Avoid::default(), None, &self.slots, room)
    }

    /// Takes every slot of `worker`.
    fn fill(&self, worker: &Worker) -> Vec<Slot> {
        std::iter::from_fn(|| self.slots.try_acquire(worker).unwrap()).collect()
    }
}

/// Makes every question about `worker` fail.
fn break_worker(state: &Path, worker: &Worker) {
    std::fs::create_dir(state.join(format!("{}.gate", worker.name))).unwrap();
}

#[test]
fn an_older_job_does_not_hold_back_a_slot_it_cannot_use() {
    let scene = Scene::new();
    let (failed, paused, pair) = (worker("failed", 1), worker("paused", 1), worker("pair", 2));
    scene.slots.mark_draining("paused").unwrap();
    let busy = scene.slots.try_acquire(&pair).unwrap().unwrap();
    assert_eq!(busy.number, 1);

    // The older job failed on slot 2 and on another worker, and may still use a paused one.
    let old = scene.line.join(1, need(&[&failed, &paused, &pair]));
    let avoid = Avoid {
        workers: HashMap::from([("failed".into(), Instant::now() + Duration::from_secs(3600))]),
        slots: HashMap::from([("pair".into(), vec![2])]),
        ..Avoid::default()
    };
    let looked = old.ask(avoid, None, &scene.slots, usize::MAX).unwrap();
    assert!(looked.is_none());
    let new = |worker| {
        let place = scene.line.join(2, need(&[worker]));
        slot(scene.look(&place).unwrap())
    };
    assert_eq!(new(&paused), None);
    assert_eq!(new(&failed), Some(("failed".into(), 1)));
    assert_eq!(new(&pair), Some(("pair".into(), 2)));

    // The slot the older job can use goes to it.
    let other = scene.slots.try_acquire(&pair).unwrap().unwrap();
    assert_eq!(other.number, 2);
    drop(busy);
    assert_eq!(new(&pair), None);
    let given = scene.look(&old).unwrap();
    assert_eq!(slot(given), Some(("pair".into(), 1)));
}

#[test]
fn a_job_gets_one_slot_by_its_own_preference() {
    let scene = Scene::new();
    let (one, two) = (worker("one", 1), worker("two", 1));
    let busy = [&one, &two].map(|worker| scene.fill(worker));
    // Two direct jobs can be submitted in the same millisecond.
    let [old, new] = [(); 2].map(|()| scene.line.join(1, need(&[&two, &one])));
    assert!(scene.look(&old).unwrap().is_none());
    drop(busy);

    let last = scene.look(&new).unwrap().unwrap();
    assert_eq!(last.slot.worker.name, "one");
    assert!(last.rest.is_empty());
    let first = scene.look(&old).unwrap().unwrap();
    assert_eq!(first.candidate.worker.name, "two");
    assert_eq!(first.slot.worker.name, "two");
    assert_eq!(first.rest.len(), 1);
}

#[test]
fn a_look_gives_the_oldest_jobs_no_more_slots_than_there_is_room_for() {
    let scene = Scene::new();
    let (one, two) = (worker("one", 1), worker("two", 1));
    let busy = [&one, &two].map(|worker| scene.fill(worker));
    let [old, new] = [(1, &one), (2, &two)].map(|(order, w)| scene.line.join(order, need(&[w])));
    assert!(scene.look(&old).unwrap().is_none());
    assert!(!old.held_back(), "it had room but no free slot");
    drop(busy);

    // Both slots are free. The older job gets the only room, although the newer one looks.
    assert!(scene.look_within(&new, 1).unwrap().is_none());
    assert!(new.held_back());
    assert_eq!(scene.slots.occupied(&two).unwrap(), 0);
    let given = scene.look_within(&old, 0).unwrap();
    assert_eq!(slot(given), Some(("one".into(), 1)), "it was given earlier");

    let given = scene.look_within(&new, 1).unwrap();
    assert_eq!(slot(given), Some(("two".into(), 1)));
    assert!(!new.held_back());
}

#[test]
fn a_pull_claim_gets_the_room_that_the_line_cannot_use() {
    let scene = Scene::new();
    let (one, two) = (worker("one", 1), worker("two", 1));
    let busy = [&one, &two].map(|worker| scene.fill(worker));
    let [old, new] = [(1, &one), (2, &two)].map(|(order, w)| scene.line.join(order, need(&[w])));
    for place in [&old, &new] {
        assert!(scene.look_within(place, 0).unwrap().is_none());
    }
    let serve = |room| scene.line.serve(None, &scene.slots, room);
    assert_eq!(serve(2), 2, "no slot is free");
    assert!(!old.has_grant() && !new.has_grant());

    drop(busy);
    assert_eq!(serve(1), 0);
    assert!(old.has_grant() && !new.has_grant());
    assert_eq!(serve(3), 2);
    assert!(new.has_grant());
    assert_eq!(slot(scene.look(&old).unwrap()), Some(("one".into(), 1)));
    assert_eq!(slot(scene.look(&new).unwrap()), Some(("two".into(), 1)));
}

#[test]
fn a_pull_claim_gets_no_room_if_it_is_not_known_what_the_line_can_use() {
    let scene = Scene::new();
    let broken = worker("broken", 1);
    let place = scene.line.join(1, need(&[&broken]));
    assert!(scene.look_within(&place, 0).unwrap().is_none());
    break_worker(scene.dir.path(), &broken);
    assert_eq!(scene.line.serve(None, &scene.slots, 2), 0);
}

#[tokio::test]
async fn a_job_that_leaves_gives_back_the_slot_it_did_not_take() {
    let scene = Scene::new();
    let only = worker("only", 1);
    let busy = scene.fill(&only);
    let [old, new] = [1, 2].map(|order| scene.line.join(order, need(&[&only])));
    assert!(scene.look(&old).unwrap().is_none());
    assert!(futures::poll!(std::pin::pin!(old.granted())).is_pending());
    drop(busy);

    assert!(scene.look(&new).unwrap().is_none());
    old.granted().await;
    assert_eq!(scene.slots.occupied(&only).unwrap(), 1);
    drop(old);
    assert_eq!(scene.slots.occupied(&only).unwrap(), 0);
    assert_eq!(slot(scene.look(&new).unwrap()), Some(("only".into(), 1)));
}

#[tokio::test(start_paused = true)]
async fn a_job_that_failed_on_a_worker_is_served_again_once_that_has_cooled() {
    let scene = Scene::new();
    let only = worker("only", 1);
    let [old, new] = [1, 2].map(|order| scene.line.join(order, need(&[&only])));
    let until = Instant::now() + Duration::from_secs(5);
    let avoid = Avoid {
        workers: HashMap::from([("only".into(), until)]),
        ..Avoid::default()
    };
    let looked = old.ask(avoid, None, &scene.slots, usize::MAX).unwrap();
    assert!(looked.is_none());

    assert!(scene.look(&new).unwrap().is_some());
    tokio::time::advance(Duration::from_secs(5)).await;
    assert!(scene.look(&new).unwrap().is_none());
    assert!(scene.look(&old).unwrap().is_some());
}

#[test]
fn a_job_that_failed_on_a_slot_keeps_its_turn_for_the_workers_other_slots() {
    let scene = Scene::new();
    let pair = worker("pair", 2);
    let [first, second] = [(); 2].map(|()| scene.slots.try_acquire(&pair).unwrap().unwrap());
    let [old, new] = [1, 2].map(|order| scene.line.join(order, need(&[&pair])));
    drop(first);
    let avoid = Avoid {
        tried: HashSet::from(["pair".into()]),
        slots: HashMap::from([("pair".into(), vec![1])]),
        ..Avoid::default()
    };
    let looked = old.ask(avoid, None, &scene.slots, usize::MAX).unwrap();
    assert!(looked.is_none());

    // The older job is busy, for example with an AWS inventory refresh.
    drop(second);
    let given = scene.look(&new).unwrap().unwrap();
    assert_eq!(given.slot.number, 1);
    assert_eq!(scene.slots.occupied(&pair).unwrap(), 2);
    let given = scene.look(&old).unwrap();
    assert_eq!(slot(given), Some(("pair".into(), 2)));
}

#[test]
fn an_error_ends_the_round_and_reaches_only_the_job_it_is_about() {
    let scene = Scene::new();
    let (one, two, broken) = (worker("one", 1), worker("two", 1), worker("broken", 1));
    break_worker(scene.dir.path(), &broken);
    let first = scene.line.join(1, need(&[&one]));
    let second = scene.line.join(2, need(&[&broken]));
    let third = scene.line.join(3, need(&[&two]));
    let error = scene.look(&second).err().unwrap();
    assert!(scene.look(&third).unwrap().is_none());
    assert_eq!(scene.slots.occupied(&two).unwrap(), 0);
    let now = std::time::Instant::now();
    let again = Err::<(), _>(error);
    let logged = scene.line.waiting().failures.next_line(&again, now);
    assert_eq!(logged, None, "the third job's look did not log the error");

    // The slot the first job got before the error is still its own.
    assert_eq!(slot(scene.look(&first).unwrap()), Some(("one".into(), 1)));
    drop(second);
    assert_eq!(slot(scene.look(&third).unwrap()), Some(("two".into(), 1)));
}

#[test]
fn a_worker_is_not_asked_again_for_what_it_refused() {
    let (pair, other) = (
        candidate(&worker("pair", 2)),
        candidate(&worker("other", 2)),
    );
    let mut refusals = Refusals::default();
    assert!(!refusals.cover(&pair, &[]) && !refusals.cover(&pair, &[1]));
    assert!(refusals.cover(&pair, &[2, 1]), "no slot is left to ask for");

    refusals.0.push((pair.clone(), vec![1]));
    assert!(refusals.cover(&pair, &[1]));
    assert!(!refusals.cover(&pair, &[]) && !refusals.cover(&pair, &[2]));
    assert!(!refusals.cover(&other, &[1]));
    refusals.0.push((pair.clone(), Vec::new()));
    assert!(refusals.cover(&pair, &[]) && refusals.cover(&pair, &[2]));
}
