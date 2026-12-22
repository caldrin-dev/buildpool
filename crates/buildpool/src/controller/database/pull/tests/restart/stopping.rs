//! Polls that reach a controller while it stops (bp-0jo.50).
use super::*;

fn claim_stopping(db: &Database, place: Place, now: u64) -> Option<Lease> {
    let admission = Admission {
        stopping: true,
        ..Admission::open(8)
    };
    claim_with(db, place, 1, admission, || now)
}

#[test]
fn a_stopping_controller_repeats_a_lease_but_makes_none() {
    for place in [Local, Aws] {
        let dir = tempfile::tempdir().unwrap();
        let db = open(dir.path());
        let id = submit(&db, place, "one");
        let now = now_ms();
        assert!(claim_stopping(&db, place, now).is_none(), "{place:?}");
        assert_eq!(status(&db, id), "queued", "{place:?}");
        // Only the stop kept that poll from the job.
        let lease = claim(&db, place, 1, now).unwrap();
        assert_eq!(claim_stopping(&db, place, now), Some(lease), "{place:?}");
    }
}

#[test]
fn a_job_whose_lease_was_repeated_outlives_a_stop_longer_than_a_lease_period() {
    for place in [Local, Aws] {
        let dir = tempfile::tempdir().unwrap();
        let db = open(dir.path());
        let id = submit(&db, place, "one");
        let claimed = now_ms();
        claim(&db, place, 1, claimed).unwrap();

        let repeated = claimed + LEASE_MS - 1;
        let lease = claim_stopping(&db, place, repeated).unwrap();
        db.expire_pull(|| claimed + LEASE_MS).unwrap();
        assert_eq!(status(&db, id), "running", "{place:?}");

        let renewed = repeated + LEASE_MS - 1;
        assert!(db.renew_pull(WORKER, &lease, || renewed).unwrap());
        db.expire_pull(|| repeated + LEASE_MS).unwrap();
        assert_eq!(status(&db, id), "running", "{place:?}");

        let done = completion(lease);
        let ended = renewed + LEASE_MS - 1;
        assert!(db.complete_pull(WORKER, &done, || ended).unwrap());
        assert_eq!(status(&db, id), "succeeded", "{place:?}");
    }
}
