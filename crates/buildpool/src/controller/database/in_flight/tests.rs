use super::*;
use crate::{
    ContainerSource, Job, Network, Networks, Provider,
    controller::{StoredSubmission, database::tests::CONFIG},
    queue::{Request, now_ms},
};
use std::path::Path;

fn open(dir: &Path) -> Database {
    Database::open(&dir.join("controller.sqlite"), CONFIG).unwrap()
}

/// A job's platform, provider, whether it may use Spot, and its image.
type Kind = (&'static str, Option<Provider>, bool, &'static str);

const AMD: Kind = ("linux/amd64", None, false, "alpine");
const ARM: Kind = ("linux/arm64", None, false, "alpine");

fn enqueue(db: &Database, (platform, provider, spot, image): Kind) -> i64 {
    let job = Job {
        source: ".".into(),
        container: ContainerSource::Image(image.into()),
        argv: vec!["true".into()],
        env: Default::default(),
        exclude: vec![],
        caches: Default::default(),
        output: None,
        fresh: false,
        network: Networks {
            run: Network::None {},
            build: Network::None {},
        },
    };
    let spec = StoredSubmission {
        job,
        options: Default::default(),
        storage: None,
    };
    let request = Request {
        platform: platform.into(),
        provider,
        spot,
        submitted_ms: now_ms(),
        pull: false,
    };
    db.enqueue(&spec, &request).unwrap().id
}

/// Claims all that `limit` allows.
fn claim_all(db: &Database, limit: usize) -> Vec<i64> {
    std::iter::from_fn(|| db.claim_limited(limit).unwrap())
        .map(|claimed| claimed.id)
        .collect()
}

fn pull_has_room(db: &Database, limit: usize) -> bool {
    db.transaction(|tx| super::pull_has_room(tx, limit))
        .unwrap()
}

#[test]
fn a_long_queue_for_one_platform_leaves_room_for_another_and_stays_bounded() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let amd: Vec<_> = (0..200).map(|_| enqueue(&db, AMD)).collect();
    assert_eq!(claim_all(&db, 8), amd[..8]);
    let arm: Vec<_> = (0..200).map(|_| enqueue(&db, ARM)).collect();
    assert_eq!(claim_all(&db, 8), arm[..8]);

    // A job that runs takes the place of a waiting one, for every kind: with it, amd64 now
    // has 8 jobs in flight and arm64 has 9.
    assert_eq!(db.lease("engine", 1, &[]).unwrap(), Some(1));
    db.running(amd[0], "engine", 1).unwrap();
    assert!(claim_all(&db, 8).is_empty());
    assert_eq!(claim_all(&db, 9), amd[8..9]);
    assert_eq!(claim_all(&db, 10), [amd[9], arm[8]]);
}

#[test]
fn the_oldest_job_of_each_kind_is_in_line_even_while_the_limit_is_reached() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let arm = [ARM; 4].map(|kind| enqueue(&db, kind));
    let amd = [AMD; 2].map(|kind| enqueue(&db, kind));
    assert_eq!(claim_all(&db, 2), [arm[0], arm[1], amd[0], amd[1]]);
    for (id, worker) in [(arm[0], "one"), (arm[1], "two")] {
        assert_eq!(db.lease(worker, 1, &[]).unwrap(), Some(1));
        db.running(id, worker, 1).unwrap();
    }
    // The amd64 jobs are younger and already wait for the next room.
    assert_eq!(claim_all(&db, 2), arm[2..3]);
    assert_eq!(db.room(2).unwrap(), 0);
}

#[test]
fn a_restart_with_many_waiting_jobs_claims_the_same_ones_again() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let mut ids: Vec<_> = [AMD; 20].map(|kind| enqueue(&db, kind)).into();
    ids.truncate(8);
    ids.extend(&[ARM; 20].map(|kind| enqueue(&db, kind))[..8]);
    assert_eq!(claim_all(&db, 8), ids);
    // A planned stop returns one kind, and a kill leaves the other to the next start.
    for id in &ids[..8] {
        assert!(db.requeue(*id).unwrap());
    }
    drop(db);

    let db = open(dir.path());
    let status = db.maintenance().unwrap();
    assert_eq!((status.queued, status.scheduling), (40, 0));
    assert_eq!(claim_all(&db, 8), ids);
}

#[test]
fn jobs_are_of_one_kind_only_if_they_can_use_the_same_slots() {
    const MAC: &str = "darwin/arm64";
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let kinds = [
        AMD,
        ARM,
        ("linux/amd64", Some(Provider::Aws), false, "alpine"),
        ("linux/amd64", None, true, "alpine"),
        (MAC, None, false, "tahoe"),
        (MAC, None, false, "sequoia"),
    ];
    let first = kinds.map(|kind| enqueue(&db, kind));
    for kind in kinds {
        enqueue(&db, kind);
    }
    // Every Linux worker of a kind runs any image.
    enqueue(&db, ("linux/amd64", None, false, "debian"));
    assert_eq!(claim_all(&db, 1), first);
}

#[test]
fn a_row_that_does_not_parse_holds_up_no_kind() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let [bad, good] = [enqueue(&db, AMD), enqueue(&db, AMD)];
    db.transaction(|tx| Ok(tx.execute("UPDATE jobs SET request='{' WHERE id=?1", [bad])?))
        .unwrap();
    assert_eq!(claim_all(&db, 1), [good]);
    assert_eq!(db.job(bad).unwrap().unwrap().status, "failed");
}

#[test]
fn only_jobs_with_a_slot_use_up_the_room_and_pull_jobs_leave_some_to_waiting_ones() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    for kind in [AMD, AMD, ARM] {
        enqueue(&db, kind);
    }
    let ids = claim_all(&db, 4);
    assert_eq!(ids.len(), 3);
    assert_eq!(db.room(4).unwrap(), 4);
    // Three jobs wait, and one place is kept for all of them.
    assert!(!pull_has_room(&db, 1) && pull_has_room(&db, 2));

    assert_eq!(db.lease("engine", 1, &[]).unwrap(), Some(1));
    assert_eq!(db.room(4).unwrap(), 3);
    db.running(ids[0], "engine", 1).unwrap();
    assert_eq!(db.room(4).unwrap(), 3);
    assert!(!pull_has_room(&db, 2) && pull_has_room(&db, 3));

    // The other two may both be connecting. One place more is kept all the same.
    for worker in ["one", "two"] {
        assert_eq!(db.lease(worker, 1, &[]).unwrap(), Some(1));
    }
    assert_eq!(db.room(4).unwrap(), 1);
    assert!(!pull_has_room(&db, 4) && pull_has_room(&db, 5));
    assert_eq!(db.room(1).unwrap(), 0, "a lowered limit leaves no room");

    for (id, worker) in ids[1..].iter().zip(["one", "two"]) {
        db.running(*id, worker, 1).unwrap();
    }
    assert!(!pull_has_room(&db, 3) && pull_has_room(&db, 4));
}

#[test]
fn a_waiting_job_keeps_its_place_next_to_a_slot_that_no_waiting_job_has() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let cancelled = enqueue(&db, AMD);
    let waiting = enqueue(&db, AMD);
    assert_eq!(claim_all(&db, 4), [cancelled, waiting]);
    // The job is cancelled while it connects, and ends before its slot is released.
    assert_eq!(db.lease("engine", 1, &[]).unwrap(), Some(1));
    db.cancel(cancelled).unwrap();
    let result = Err(anyhow::anyhow!("cancelled"));
    db.finish(cancelled, &result, false).unwrap();
    assert_eq!(db.job(cancelled).unwrap().unwrap().status, "cancelled");
    assert_eq!(db.room(2).unwrap(), 1);
    assert!(!pull_has_room(&db, 2) && pull_has_room(&db, 3));

    db.release_slot("engine", 1).unwrap();
    assert!(!pull_has_room(&db, 1) && pull_has_room(&db, 2));
}
