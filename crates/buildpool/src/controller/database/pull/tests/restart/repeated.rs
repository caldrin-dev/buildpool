//! Controllers that restart again before an agent returns, and clocks that are
//! set in between.
use super::*;
use crate::boot_clock::since_boot_ms;

/// An arbitrary time since boot.
const BOOT: u64 = 1_000_000;
const STEP: u64 = 3_600_000;
const NOT_RENEWED: &str = "worker lease expired: not renewed since the controller restarted";

/// What a controller does to the database when it starts at these times.
pub(super) fn start(db: &Database, now: u64, boot: u64) {
    db.transaction(|tx| crate::controller::database::pull::restart(tx, now, boot))
        .unwrap();
}

/// The time since boot recorded for each lease held since a restart.
fn held(db: &Database) -> Vec<(String, i64)> {
    db.read(|conn| {
        let mut stmt = conn
            .prepare("SELECT key,value FROM controller_state WHERE key LIKE 'pull-held:%'")
            .unwrap();
        Ok(stmt
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?)
    })
    .unwrap()
}

/// Two queued jobs, the first of them leased at `now`.
fn leased(dir: &Path, place: Place, now: u64) -> (Database, i64, Lease) {
    let db = open(dir);
    let id = submit(&db, place, "one");
    submit(&db, place, "two");
    let lease = claim(&db, place, 1, now).unwrap();
    (db, id, lease)
}

/// The slot is not handed out just before `over`, and is at `over`.
fn frees_at(db: &Database, place: Place, id: i64, over: u64) {
    db.expire_pull(|| over - 1).unwrap();
    assert!(claim(db, place, 2, over - 1).is_none(), "{place:?}");
    assert!(!db.job(id).unwrap().unwrap().is_terminal(), "{place:?}");
    db.expire_pull(|| over).unwrap();
    assert!(db.job(id).unwrap().unwrap().is_terminal(), "{place:?}");
    assert!(claim(db, place, 2, over).is_some(), "{place:?}");
}

#[test]
fn a_restart_loop_does_not_keep_the_lease_of_a_dead_agent() {
    for place in [Local, Aws] {
        let dir = tempfile::tempdir().unwrap();
        let now = now_ms();
        let (db, id, _) = leased(dir.path(), place, now);
        for age in [0, 10_000, 20_000] {
            start(&db, now + age, BOOT + age);
            db.expire_pull(|| now + age).unwrap();
            assert_eq!(status(&db, id), "running", "{place:?}");
        }
        frees_at(&db, place, id, now + LEASE_MS);
        let job = db.job(id).unwrap().unwrap();
        assert_eq!(job.error.as_deref(), Some(NOT_RENEWED));
        let events = db.changes(id, 0).unwrap();
        assert_eq!(events.last().unwrap().data["reason"], NOT_RENEWED);
        assert_eq!(held(&db), []);
    }
}

#[test]
fn a_restart_after_the_whole_period_frees_the_slot_at_once() {
    for place in [Local, Aws] {
        let dir = tempfile::tempdir().unwrap();
        let now = now_ms();
        let (db, id, lease) = leased(dir.path(), place, now);
        start(&db, now, BOOT);
        // The wall clock went back, so the recorded deadline is still ahead.
        let later = now - STEP;
        start(&db, later, BOOT + LEASE_MS);
        assert!(!db.renew_pull(WORKER, &lease, || later).unwrap());
        db.expire_pull(|| later).unwrap();
        let job = db.job(id).unwrap().unwrap();
        assert_eq!(job.error.as_deref(), Some(NOT_RENEWED));
        assert_eq!(status(&db, id), "interrupted", "{place:?}");
        assert!(claim(&db, place, 2, now_ms()).is_some(), "{place:?}");
    }
}

#[test]
fn a_renewal_between_restarts_starts_a_new_period() {
    for place in [Local, Aws] {
        let dir = tempfile::tempdir().unwrap();
        let now = now_ms();
        let (db, id, lease) = leased(dir.path(), place, now);
        start(&db, now, BOOT);
        // The clock went back before the renewal, so the deadline stays as it was.
        let back = now - 5_000;
        assert!(db.renew_pull(WORKER, &lease, || back).unwrap());
        assert_eq!(held(&db), []);
        // The first period is over, but the agent may have renewed just now.
        let again = back + 1;
        start(&db, again, BOOT + LEASE_MS);
        assert!(db.renew_pull(WORKER, &lease, || again).unwrap());
        start(&db, again, BOOT + LEASE_MS);
        frees_at(&db, place, id, again + LEASE_MS);
    }
}

#[test]
fn a_lease_that_lapses_after_a_renewal_does_not_name_the_restart() {
    let dir = tempfile::tempdir().unwrap();
    let now = now_ms();
    let (db, id, lease) = leased(dir.path(), Local, now);
    start(&db, now, BOOT);
    assert!(db.renew_pull(WORKER, &lease, || now).unwrap());
    db.expire_pull(|| now + LEASE_MS).unwrap();
    let job = db.job(id).unwrap().unwrap();
    assert_eq!(job.error.as_deref(), Some("worker lease expired"));
}

#[test]
fn setting_the_clock_between_restarts_does_not_change_the_period() {
    for (place, forward) in [(Local, true), (Aws, true), (Local, false), (Aws, false)] {
        let dir = tempfile::tempdir().unwrap();
        let now = now_ms();
        let (db, id, lease) = leased(dir.path(), place, now);
        start(&db, now, BOOT);
        let set = if forward { now + STEP } else { now - STEP };
        start(&db, set, BOOT + 10_000);
        // Forward, the lease looks expired, so its agent is refused.
        assert_eq!(lookup_active(&db, &lease, set), !forward, "{place:?}");
        db.expire_pull(|| set).unwrap();
        assert_eq!(status(&db, id), "running", "{place:?}");
        let over = set + LEASE_MS - 10_000;
        db.expire_pull(|| over - 1).unwrap();
        assert_eq!(status(&db, id), "running", "{place:?}");
        db.expire_pull(|| over).unwrap();
        assert_eq!(status(&db, id), "interrupted", "{place:?}");
    }
}

/// Whether the agent could still renew, without renewing.
fn lookup_active(db: &Database, lease: &Lease, now: u64) -> bool {
    db.read(|conn| Ok(matches!(lookup(conn, WORKER, lease, now)?, State::Active)))
        .unwrap()
}

#[test]
fn a_reboot_starts_the_period_over_once() {
    for place in [Local, Aws] {
        let dir = tempfile::tempdir().unwrap();
        let now = now_ms();
        let (db, id, _) = leased(dir.path(), place, now);
        start(&db, now, BOOT);
        // The clock since boot restarted, so it cannot tell how long that took.
        start(&db, now + 20_000, 5_000);
        start(&db, now + 30_000, 15_000);
        frees_at(&db, place, id, now + 20_000 + LEASE_MS);
    }
}

#[test]
fn a_refused_lease_stays_refused_and_held_across_two_restarts() {
    for (place, fenced) in [(Local, false), (Aws, false), (Aws, true)] {
        let dir = tempfile::tempdir().unwrap();
        let now = now_ms();
        let (db, id, lease) = leased(dir.path(), place, now);
        let first = if fenced {
            db.fence_remote_pull(EC2).unwrap();
            // The clock went back after the fence.
            now - STEP
        } else {
            now + LEASE_MS
        };
        start(&db, first, BOOT);
        for age in [0, 10_000] {
            let now = first + age;
            start(&db, now, BOOT + age);
            assert!(!db.renew_pull(WORKER, &lease, || now).unwrap());
            assert!(claim(&db, place, 1, now).is_none(), "{place:?}");
            let done = completion(lease.clone());
            assert!(!db.complete_pull(WORKER, &done, || now).unwrap());
        }
        db.expire_pull(|| first + LEASE_MS - 1).unwrap();
        assert_eq!(status(&db, id), "running", "{place:?}");
        db.expire_pull(|| first + LEASE_MS).unwrap();
        assert_eq!(status(&db, id), "interrupted", "{place:?}");
    }
}

#[test]
fn a_fenced_lease_is_over_whatever_the_clock_says() {
    let dir = tempfile::tempdir().unwrap();
    let now = now_ms();
    let (db, id, lease) = leased(dir.path(), Aws, now);
    // Not this machine's own time since boot, which may be shorter than the step.
    start(&db, now, BOOT + STEP);
    db.fence_departed_pull(&[]).unwrap();
    assert!(!db.renew_pull(WORKER, &lease, || now - STEP).unwrap());
    db.expire_pull(|| now - STEP).unwrap();
    assert_eq!(status(&db, id), "interrupted");
}

#[test]
fn an_instance_found_gone_after_a_restart_frees_its_lease_early() {
    let dir = tempfile::tempdir().unwrap();
    let now = now_ms();
    let (db, id, _) = leased(dir.path(), Aws, now);
    start(&db, now, BOOT);
    db.fence_departed_pull(&[]).unwrap();
    db.expire_pull(|| now).unwrap();
    assert_eq!(status(&db, id), "interrupted");
}

#[test]
fn an_expired_lease_with_a_pending_cancellation_ends_cancelled() {
    for place in [Local, Aws] {
        let dir = tempfile::tempdir().unwrap();
        let now = now_ms();
        let (db, id, lease) = leased(dir.path(), place, now);
        db.local_job(WORKER, &ticket("one"), true).unwrap();
        let first = now + LEASE_MS;
        start(&db, first, BOOT);
        start(&db, first + 10_000, BOOT + 10_000);
        let done = completion(lease);
        assert!(!db.complete_pull(WORKER, &done, || first + 10_000).unwrap());
        assert_eq!(status(&db, id), "cancelling", "{place:?}");
        frees_at(&db, place, id, first + LEASE_MS);
        assert_eq!(status(&db, id), "cancelled", "{place:?}");
        assert_eq!(db.attempts(id).unwrap()[0].outcome, Outcome::Cancelled);
    }
}

#[test]
fn a_queued_job_keeps_its_deadline_across_a_restart() {
    for place in [Local, Aws] {
        let dir = tempfile::tempdir().unwrap();
        let db = open(dir.path());
        let id = submit(&db, place, "one");
        let submitted = db.job(id).unwrap().unwrap().submitted_ms;
        let deadline = u64::try_from(submitted).unwrap() + ticket("one").wait_ms;

        let (db, _, _) = restart(db, dir.path());
        db.expire_pull(|| deadline - 1).unwrap();
        assert_eq!(status(&db, id), "queued", "{place:?}");
        db.expire_pull(|| deadline).unwrap();
        assert_eq!(status(&db, id), "failed", "{place:?}");
        assert_eq!(db.attempts(id).unwrap()[0].outcome, Outcome::QueueDeadline);
    }
}

#[test]
fn a_start_records_the_leases_it_holds_and_forgets_ended_ones() {
    let dir = tempfile::tempdir().unwrap();
    let (db, id, lease) = leased(dir.path(), Local, now_ms());
    // An older controller ended this lease without knowing the key.
    db.transaction(|tx| {
        tx.execute(
            "INSERT INTO controller_state(key,value) VALUES('pull-held:999',1)",
            [],
        )?;
        Ok(())
    })
    .unwrap();
    let before = i64::try_from(since_boot_ms().unwrap()).unwrap();
    let (db, _, _) = super::restart(db, dir.path());
    let after = i64::try_from(since_boot_ms().unwrap()).unwrap();
    let recorded = held(&db);
    assert_eq!(recorded.len(), 1, "{recorded:?}");
    assert_eq!(recorded[0].0, format!("pull-held:{id}"));
    assert!((before..=after).contains(&recorded[0].1));

    let done = completion(lease);
    assert!(db.complete_pull(WORKER, &done, now_ms).unwrap());
    assert_eq!(held(&db), []);
}
