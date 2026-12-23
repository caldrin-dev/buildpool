use super::*;
use crate::{Provider, config::Worker};
use std::num::NonZeroU16;

fn worker(name: &str, slots: u16) -> Worker {
    Worker {
        name: name.into(),
        provider: Provider::Mac,
        platform: "linux/amd64".into(),
        slots: NonZeroU16::new(slots).unwrap(),
        engine: None,
    }
}

fn wants(worker: &Worker, excluded: &[u16]) -> Want {
    Want {
        candidate: Candidate {
            worker: worker.clone(),
            target: None,
        },
        excluded: excluded.into(),
    }
}

fn slot(grant: Option<Grant>) -> Option<(String, u16)> {
    grant.map(|grant| (grant.slot.worker.name.clone(), grant.slot.number))
}

#[test]
fn an_older_job_does_not_hold_back_a_slot_it_cannot_use() {
    let dir = tempfile::tempdir().unwrap();
    let slots = Slots::open(dir.path()).unwrap();
    let line = Line::default();
    let (failed, paused, pair) = (worker("failed", 1), worker("paused", 1), worker("pair", 2));
    slots.mark_draining("paused").unwrap();
    let busy = slots.try_acquire(&pair).unwrap().unwrap();
    assert_eq!(busy.number, 1);

    // The older job failed on slot 2 and on the other worker, and may still use a paused one.
    let old = line.join(1);
    let first = old
        .ask(vec![wants(&paused, &[]), wants(&pair, &[2])], &slots)
        .unwrap();
    assert!(first.is_none());
    let new = line.join(2);
    let ask = |want| slot(new.ask(vec![want], &slots).unwrap());
    assert_eq!(ask(wants(&paused, &[])), None);
    assert_eq!(ask(wants(&failed, &[])), Some(("failed".into(), 1)));
    assert_eq!(ask(wants(&pair, &[])), Some(("pair".into(), 2)));

    // The slot the older job can use goes to it.
    drop(busy);
    assert_eq!(ask(wants(&pair, &[2])), None);
    let given = old.ask(Vec::new(), &slots).unwrap();
    assert_eq!(slot(given), Some(("pair".into(), 1)));
}

#[test]
fn a_job_gets_one_slot_by_its_own_preference() {
    let dir = tempfile::tempdir().unwrap();
    let slots = Slots::open(dir.path()).unwrap();
    let line = Line::default();
    let (one, two) = (worker("one", 1), worker("two", 1));
    let busy = [&one, &two].map(|worker| slots.try_acquire(worker).unwrap().unwrap());
    let both = || vec![wants(&two, &[]), wants(&one, &[])];
    // Two direct jobs can be submitted in the same millisecond.
    let (old, new) = (line.join(1), line.join(1));
    assert!(old.ask(both(), &slots).unwrap().is_none());
    drop(busy);

    let last = new.ask(both(), &slots).unwrap().unwrap();
    assert_eq!(last.slot.worker.name, "one");
    assert!(last.rest.is_empty());
    let first = old.ask(both(), &slots).unwrap().unwrap();
    assert_eq!(first.want.candidate.worker.name, "two");
    assert_eq!(first.slot.worker.name, "two");
    assert_eq!(first.rest.len(), 1);
}

#[tokio::test]
async fn a_job_that_leaves_gives_back_the_slot_it_did_not_take() {
    let dir = tempfile::tempdir().unwrap();
    let slots = Slots::open(dir.path()).unwrap();
    let line = Line::default();
    let only = worker("only", 1);
    let busy = slots.try_acquire(&only).unwrap().unwrap();
    let (old, new) = (line.join(1), line.join(2));
    assert!(old.ask(vec![wants(&only, &[])], &slots).unwrap().is_none());
    assert!(futures::poll!(std::pin::pin!(old.granted())).is_pending());
    drop(busy);

    let ask = || slot(new.ask(vec![wants(&only, &[])], &slots).unwrap());
    assert_eq!(ask(), None);
    old.granted().await;
    assert_eq!(slots.occupied(&only).unwrap(), 1);
    drop(old);
    assert_eq!(slots.occupied(&only).unwrap(), 0);
    assert_eq!(ask(), Some(("only".into(), 1)));
}
