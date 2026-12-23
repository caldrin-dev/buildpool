//! Pull leases across a controller restart (bp-0jo.44).
use super::*;
use crate::controller::StartupPause;
use std::{os::unix::fs::MetadataExt, path::Path};

mod clock;
mod repeated;
mod stopping;

pub(super) const EC2: &str = "ec2-i-0123456789abcdef0";

#[derive(Clone, Copy, Debug)]
pub(super) enum Place {
    Local,
    Aws,
}
use Place::{Aws, Local};

fn open(dir: &Path) -> Database {
    Database::open(&dir.join("db"), CONFIG).unwrap()
}

/// Reopens the database as a new controller would. Its leases must last until
/// the first of the returned times and be over at the second.
fn restart(db: Database, dir: &Path) -> (Database, u64, u64) {
    drop(db);
    let before = now_ms();
    let db = open(dir);
    (db, before + LEASE_MS, now_ms() + LEASE_MS)
}

pub(super) fn submit(db: &Database, place: Place, handle: &str) -> i64 {
    let market = match place {
        Local => None,
        Aws => Some(Market::Spot),
    };
    db.submit_local(WORKER, &ticket(handle), market).unwrap()
}

/// A poll for the one slot of `place`. AWS polls come from different agent
/// slots, so only the EC2 slot can turn one down.
pub(super) fn claim(db: &Database, place: Place, agent: u16, now: u64) -> Option<Lease> {
    claim_at(db, place, agent, || now)
}

fn claim_at(db: &Database, place: Place, agent: u16, clock: impl Clock) -> Option<Lease> {
    claim_with(db, place, agent, Admission::open(8), clock)
}

fn claim_with(
    db: &Database,
    place: Place,
    agent: u16,
    admission: Admission,
    clock: impl Clock,
) -> Option<Lease> {
    let session = format!("session-{agent}");
    match place {
        Local => db
            .claim_pull(WORKER, &poll(&session), admission, clock)
            .unwrap(),
        Aws => {
            let offers = [Offer {
                worker: EC2.into(),
                slots: 1,
                host: "buildpool-i-0123456789abcdef0.tail1.ts.net".into(),
                target: serde_json::from_value(json!({
                    "id": "i-0123456789abcdef0", "market": "spot", "port": 1234
                }))
                .unwrap(),
            }];
            let waiting = db.pull_waiting(WORKER, PLATFORM).unwrap();
            let waiting = waiting.map(|(job, ..)| (job, &offers[..]));
            let request = Poll {
                slot: agent,
                remote: true,
                ..poll(&session)
            };
            db.claim_remote_pull(WORKER, 8, &request, admission, waiting, clock)
                .unwrap()
        }
    }
}

fn status(db: &Database, id: i64) -> String {
    db.job(id).unwrap().unwrap().status
}

#[test]
fn a_running_job_keeps_its_lease_and_completes_after_a_restart() {
    for place in [Local, Aws] {
        let dir = tempfile::tempdir().unwrap();
        let db = open(dir.path());
        let id = submit(&db, place, "one");
        let next = submit(&db, place, "two");
        let lease = claim(&db, place, 1, now_ms()).unwrap();

        let (db, held, _) = restart(db, dir.path());
        assert_eq!(status(&db, id), "running", "{place:?}");
        assert!(claim(&db, place, 2, held - 1).is_none(), "{place:?}");
        assert!(db.renew_pull(WORKER, &lease, || held - 1).unwrap());
        // The renewal counts from its own time, as before the restart.
        let renewed = held - 1 + LEASE_MS;
        db.expire_pull(|| renewed - 1).unwrap();
        assert!(claim(&db, place, 2, renewed - 1).is_none(), "{place:?}");

        let done = completion(lease);
        assert!(db.complete_pull(WORKER, &done, || renewed - 1).unwrap());
        assert_eq!(status(&db, id), "succeeded", "{place:?}");
        assert_eq!(db.attempts(id).unwrap().len(), 1);
        assert_eq!(claim(&db, place, 2, renewed).unwrap().job_id, next);
    }
}

#[test]
fn a_lost_poll_reply_is_recovered_after_a_restart() {
    for place in [Local, Aws] {
        let dir = tempfile::tempdir().unwrap();
        let db = open(dir.path());
        submit(&db, place, "one");
        let lease = claim(&db, place, 1, now_ms()).unwrap();
        let (db, _, _) = restart(db, dir.path());
        let again = claim(&db, place, 1, now_ms()).unwrap();
        assert_eq!(again, lease, "{place:?}");
    }
}

#[test]
fn an_agent_that_never_returns_holds_its_slot_for_one_lease_period() {
    // The clock may have moved forward or back by the time of the restart, so
    // the recorded deadline can be closer or further away than it really is.
    for (place, claimed) in [
        (Local, now_ms() - LEASE_MS / 2),
        (Aws, now_ms() - LEASE_MS / 2),
        (Local, now_ms() + 300_000),
        (Aws, now_ms() + 300_000),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let db = open(dir.path());
        let id = submit(&db, place, "one");
        let next = submit(&db, place, "two");
        let lease = claim(&db, place, 1, claimed).unwrap();

        let (db, held, over) = restart(db, dir.path());
        db.expire_pull(|| held - 1).unwrap();
        assert_eq!(status(&db, id), "running", "{place:?}");
        assert!(claim(&db, place, 2, held - 1).is_none(), "{place:?}");

        db.expire_pull(|| over).unwrap();
        assert_eq!(status(&db, id), "interrupted", "{place:?}");
        assert_eq!(db.attempts(id).unwrap()[0].outcome, Outcome::Interrupted);
        assert!(!db.renew_pull(WORKER, &lease, || over).unwrap());
        assert!(claim(&db, place, 1, over).is_none(), "a used session");
        assert_eq!(claim(&db, place, 2, over).unwrap().job_id, next);
    }
}

#[test]
fn a_restart_does_not_revive_an_expired_or_fenced_lease() {
    for (place, fenced) in [(Local, false), (Aws, false), (Aws, true)] {
        let dir = tempfile::tempdir().unwrap();
        let db = open(dir.path());
        let id = submit(&db, place, "one");
        let next = submit(&db, place, "two");
        let age = if fenced { 0 } else { LEASE_MS };
        let claimed = now_ms() - age;
        let lease = claim(&db, place, 1, claimed).unwrap();
        if fenced {
            db.fence_remote_pull(EC2).unwrap();
        }

        let (db, held, over) = restart(db, dir.path());
        assert!(!db.renew_pull(WORKER, &lease, now_ms).unwrap());
        assert!(claim(&db, place, 1, now_ms()).is_none(), "{place:?}");
        assert!(
            !db.complete_pull(WORKER, &completion(lease), now_ms)
                .unwrap()
        );
        // The deadline may only look past, so the slot is not handed out yet.
        db.expire_pull(|| held - 1).unwrap();
        assert!(claim(&db, place, 2, held - 1).is_none(), "{place:?}");
        db.expire_pull(|| over).unwrap();
        assert_eq!(status(&db, id), "interrupted", "{place:?}");
        assert_eq!(claim(&db, place, 2, over).unwrap().job_id, next);
    }
}

#[test]
fn a_cancellation_pending_at_a_restart_still_stops_the_agent() {
    for (place, returns) in [(Local, true), (Aws, true), (Local, false), (Aws, false)] {
        let dir = tempfile::tempdir().unwrap();
        let db = open(dir.path());
        let id = submit(&db, place, "one");
        submit(&db, place, "two");
        let lease = claim(&db, place, 1, now_ms()).unwrap();
        db.local_job(WORKER, &ticket("one"), true).unwrap();

        let (db, held, over) = restart(db, dir.path());
        assert_eq!(status(&db, id), "cancelling", "{place:?}");
        assert!(!db.renew_pull(WORKER, &lease, now_ms).unwrap());
        assert!(claim(&db, place, 2, held - 1).is_none(), "{place:?}");
        if returns {
            let done = completion(lease);
            assert!(!db.complete_pull(WORKER, &done, now_ms).unwrap());
        } else {
            db.expire_pull(|| over).unwrap();
        }
        assert_eq!(status(&db, id), "cancelled", "{place:?}");
        assert_eq!(db.attempts(id).unwrap()[0].outcome, Outcome::Cancelled);
        assert!(claim(&db, place, 2, over).is_some(), "{place:?}");
    }
}

#[test]
fn a_restart_still_ends_the_jobs_the_controller_ran() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let pushed = enqueue_push(&db);
    db.claim().unwrap().unwrap();
    assert_eq!(db.lease("engine", 1, &[]).unwrap(), Some(1));
    db.running(pushed, "engine", 1).unwrap();
    // A slot taken for a job that was not running yet.
    assert_eq!(db.lease("other", 1, &[]).unwrap(), Some(1));
    let pulled = submit(&db, Local, "one");
    claim(&db, Local, 1, now_ms()).unwrap();
    assert_eq!(db.maintenance().unwrap().leases, 3);

    let (db, _, _) = restart(db, dir.path());
    assert_eq!(status(&db, pushed), "interrupted");
    assert_eq!(status(&db, pulled), "running");
    assert_eq!(db.maintenance().unwrap().leases, 1);
    assert_eq!(db.lease("engine", 1, &[]).unwrap(), Some(1));
}

#[test]
fn a_drain_waits_for_the_leases_a_restart_carried_over() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    submit(&db, Local, "one");
    let lease = claim(&db, Local, 1, now_ms()).unwrap();
    let paused = db
        .change_maintenance(NonZeroU32::MIN, true, now_ms())
        .unwrap()
        .unwrap();
    let file = std::fs::metadata(dir.path().join("db")).unwrap();
    let drained = |db: Database| {
        drop(db);
        let pause = StartupPause {
            generation: NonZeroU32::MIN,
            paused_since_ms: paused.paused_since_ms.unwrap(),
            database_device: file.dev(),
            database_inode: file.ino(),
        };
        Database::open_for_startup(&dir.path().join("db"), CONFIG, pause)
    };
    assert!(drained(db).is_err());

    let db = open(dir.path());
    let status = db.maintenance().unwrap();
    assert_eq!((status.running, status.leases), (1, 1));
    assert!(!status.safe_to_stop);
    // A paused controller assigns nothing, but its leases go on.
    assert!(db.renew_pull(WORKER, &lease, now_ms).unwrap());
    assert!(
        db.complete_pull(WORKER, &completion(lease), now_ms)
            .unwrap()
    );
    assert!(db.maintenance().unwrap().safe_to_stop);
    drained(db).unwrap();
}

#[test]
fn a_carried_lease_needs_drain_verification_only_if_its_agent_never_reports() {
    for reports in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let db = open(dir.path());
        submit(&db, Aws, "one");
        let lease = claim(&db, Aws, 1, now_ms()).unwrap();
        db.transaction(|tx| {
            tx.execute_batch(&format!(
                "INSERT INTO worker_maintenance(worker,generation,paused_ms) VALUES('{EC2}',1,1);
                 INSERT INTO worker_runtime_rollout(worker,generation,previous_runtime_sha256,
                     expected_runtime_sha256) VALUES('{EC2}',1,'a','b');"
            ))?;
            Ok(())
        })
        .unwrap();
        let required = |db: &Database| {
            db.worker_runtime_rollout(EC2, NonZeroU32::MIN)
                .unwrap()
                .unwrap()
                .requires_drain_verification
        };

        let (db, _, over) = restart(db, dir.path());
        assert!(!required(&db));
        assert_eq!(db.worker_maintenance(EC2).unwrap().leases, 1);
        if reports {
            assert!(
                db.complete_pull(WORKER, &completion(lease), now_ms)
                    .unwrap()
            );
        } else {
            db.expire_pull(|| over).unwrap();
        }
        assert_eq!(required(&db), !reports);
        assert_eq!(db.worker_maintenance(EC2).unwrap().leases, 0);
    }
}
