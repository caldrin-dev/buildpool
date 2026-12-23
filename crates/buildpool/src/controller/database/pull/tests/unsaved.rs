//! Pull leases while another process has the database locked.
use super::{
    restart::{EC2, Place, claim, submit},
    *,
};
use std::path::Path;

/// A database whose writes do not wait for the lock.
fn open(path: &Path) -> Database {
    let db = Database::open(path, CONFIG).unwrap();
    db.read(|conn| Ok(conn.busy_timeout(Duration::ZERO)?))
        .unwrap();
    db
}

fn lock(path: &Path) -> Connection {
    let other = Connection::open(path).unwrap();
    other.execute_batch("BEGIN IMMEDIATE").unwrap();
    other
}

fn status(db: &Database, id: i64) -> String {
    db.job(id).unwrap().unwrap().status
}

fn claimed(db: &Database, now: u64) -> Lease {
    db.submit_local(WORKER, &ticket("one"), None).unwrap();
    db.claim_pull(WORKER, &poll("a"), Admission::open(1), || now)
        .unwrap()
        .unwrap()
}

#[test]
fn a_lease_renewed_during_a_long_lockout_goes_on_and_its_job_completes_once() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let db = open(&path);
    let start = now_ms();
    let lease = claimed(&db, start);
    let id = lease.job_id;
    let other = lock(&path);
    for age in [10_000, 35_000, 60_000] {
        let renewed = db.renew_pull(WORKER, &lease, || start + age);
        assert!(renewed.unwrap(), "after {age} ms");
    }
    // The submitter still hears of its job.
    let known = db.local_status(WORKER, &ticket("one")).unwrap().unwrap();
    assert_eq!(known.status, "running");
    let refused = db.complete_pull(WORKER, &completion(lease.clone()), || start + 61_000);
    assert!(is_locked(&refused.unwrap_err()));
    drop(other);

    let last = || start + 60_000 + LEASE_MS - 1;
    db.expire_pull(last).unwrap();
    assert_eq!(status(&db, id), "running");
    for _ in 0..2 {
        let accepted = db.complete_pull(WORKER, &completion(lease.clone()), last);
        assert!(accepted.unwrap());
    }
    assert_eq!(status(&db, id), "succeeded");
    assert_eq!(db.attempts(id).unwrap().len(), 1);
}

#[test]
fn a_lockout_neither_revives_a_lease_nor_accepts_another_one() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let db = open(&path);
    let start = now_ms();
    let lease = claimed(&db, start);
    let id = lease.job_id;
    let other = lock(&path);
    let foreign = Lease {
        token: "other".into(),
        ..lease.clone()
    };
    assert!(!db.renew_pull(WORKER, &foreign, || start + 1).unwrap());
    assert!(db.renew_pull(WORKER, &lease, || start + 20_000).unwrap());
    let over = || start + 20_000 + LEASE_MS;
    assert!(!db.renew_pull(WORKER, &lease, over).unwrap());
    drop(other);
    db.expire_pull(|| over() - 1).unwrap();
    assert_eq!(status(&db, id), "running");
    db.expire_pull(over).unwrap();
    assert_eq!(status(&db, id), "interrupted");
}

#[test]
fn a_cancellation_after_an_unsaved_renewal_ends_the_job_once_as_cancelled() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let db = open(&path);
    let start = now_ms();
    let lease = claimed(&db, start);
    let id = lease.job_id;
    let other = lock(&path);
    assert!(db.renew_pull(WORKER, &lease, || start + 20_000).unwrap());
    let refused = db.local_job(WORKER, &ticket("one"), true).unwrap_err();
    assert!(is_locked(&refused), "{refused:#}");
    drop(other);
    let view = db.local_job(WORKER, &ticket("one"), true).unwrap().unwrap();
    assert_eq!(view.status, "cancelling");

    // The agent has the time of its last renewal to report, and no more of them.
    let last = || start + 20_000 + LEASE_MS - 1;
    assert!(!db.renew_pull(WORKER, &lease, last).unwrap());
    let other = lock(&path);
    assert!(!db.renew_pull(WORKER, &lease, last).unwrap());
    drop(other);
    db.expire_pull(last).unwrap();
    assert_eq!(status(&db, id), "cancelling");
    let accepted = db.complete_pull(WORKER, &completion(lease), last);
    assert!(!accepted.unwrap());
    assert_eq!(status(&db, id), "cancelled");
    let attempts = db.attempts(id).unwrap();
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].outcome, Outcome::Cancelled);
}

#[test]
fn an_unsaved_renewal_does_not_revive_a_fenced_lease() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let db = open(&path);
    let start = now_ms();
    let id = submit(&db, Place::Aws, "one");
    let lease = claim(&db, Place::Aws, 1, start).unwrap();
    let other = lock(&path);
    assert!(db.renew_pull(WORKER, &lease, || start + 20_000).unwrap());
    drop(other);
    db.fence_remote_pull(EC2).unwrap();
    let soon = || start + 21_000;
    let other = lock(&path);
    assert!(!db.renew_pull(WORKER, &lease, soon).unwrap());
    drop(other);
    assert!(!db.renew_pull(WORKER, &lease, soon).unwrap());
    // Not even a renewal that nobody checked.
    db.transaction(|tx| renew(tx, id, soon())).unwrap();
    assert!(!db.renew_pull(WORKER, &lease, soon).unwrap());
    db.expire_pull(soon).unwrap();
    let ended = db.job(id).unwrap().unwrap();
    assert_eq!(ended.status, "interrupted");
    assert_eq!(
        ended.error.as_deref(),
        Some("worker lease ended: its AWS instance was reclaimed or is no longer running")
    );
}

/// The deadline in the database has passed, and only the lost renewal said otherwise.
#[test]
fn a_controller_killed_with_an_unsaved_renewal_leaves_the_slot_held_for_a_full_period() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let db = open(&path);
    let start = now_ms() - LEASE_MS - 5_000;
    let lease = claimed(&db, start);
    let id = lease.job_id;
    let other = lock(&path);
    for age in [LEASE_MS - 1, LEASE_MS + 4_000] {
        assert!(db.renew_pull(WORKER, &lease, || start + age).unwrap());
    }
    drop((other, db));

    let before = now_ms();
    let db = open(&path);
    let after = now_ms();
    assert!(!db.renew_pull(WORKER, &lease, || after).unwrap());
    db.expire_pull(|| before + LEASE_MS - 1).unwrap();
    assert_eq!(status(&db, id), "running");
    let next = db
        .claim_pull(WORKER, &poll("b"), Admission::open(2), || after)
        .unwrap();
    assert!(next.is_none(), "{next:?}");
    db.expire_pull(|| after + LEASE_MS).unwrap();
    assert_eq!(status(&db, id), "interrupted");
    assert_eq!(db.attempts(id).unwrap().len(), 1);
}

/// The next controller would count the period of such a lease from the earlier start.
#[test]
fn the_first_renewal_after_a_start_waits_for_the_database() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let db = open(&path);
    let lease = claimed(&db, now_ms());
    drop(db);
    let db = open(&path);
    let other = lock(&path);
    let refused = db.renew_pull(WORKER, &lease, now_ms).unwrap_err();
    assert!(is_locked(&refused), "{refused:#}");
    drop(other);
    assert!(db.renew_pull(WORKER, &lease, now_ms).unwrap());
}
