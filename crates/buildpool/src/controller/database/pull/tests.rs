use super::*;
use crate::{
    ContainerSource, Job, Network, Networks, controller::StoredSubmission,
    controller::database::tests::CONFIG, queue::Request,
};
use std::num::NonZeroU32;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

mod restart;
mod unsaved;

const WORKER: &str = "pull:studio";
const PLATFORM: &str = "linux/arm64";

fn ticket(handle: &str) -> LocalTicket {
    LocalTicket {
        handle: handle.into(),
        digest: "digest".into(),
        platform: PLATFORM.into(),
        wait_ms: 600_000,
        egress: None,
    }
}

fn poll(session: &str) -> Poll {
    Poll {
        session: session.into(),
        nonce: "nonce".into(),
        platform: PLATFORM.into(),
        slot: 1,
        remote: false,
    }
}

fn completion(lease: Lease) -> Completion {
    Completion {
        lease,
        exit_code: Some(0),
        timing: Timing::default(),
        engine: None,
        cut: None,
    }
}

fn enqueue_push(db: &Database) -> i64 {
    let job = Job {
        source: ".".into(),
        container: ContainerSource::Image("alpine".into()),
        argv: vec!["true".into()],
        env: Default::default(),
        exclude: vec![],
        caches: Default::default(),
        output: None,
        fresh: true,
        network: Networks {
            run: Network::None {},
            build: Network::None {},
        },
    };
    db.enqueue(
        &StoredSubmission {
            job,
            options: Default::default(),
            storage: None,
        },
        &Request {
            platform: "linux/amd64".into(),
            provider: None,
            spot: false,
            submitted_ms: now_ms(),
            pull: false,
        },
    )
    .unwrap()
    .id
}

#[test]
fn terminal_logs_resume_across_attempts_and_restart_without_other_jobs_or_late_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let db = Database::open(&path, CONFIG).unwrap();
    let id = enqueue_push(&db);
    let other = enqueue_push(&db);
    db.claim().unwrap().unwrap();
    db.append_logs(id, 1, &vec![("stdout", "one".into()); 64])
        .unwrap();
    db.append_logs(other, 1, &[("stderr", "other".into())])
        .unwrap();
    db.append_logs(id, 2, &[("stderr", "two".into())]).unwrap();
    db.finish(id, &Err(anyhow::anyhow!("failed")), false)
        .unwrap();
    db.append_logs(id, 2, &[("stdout", "late".into())]).unwrap();
    drop(db);
    let db = Database::open(&path, CONFIG).unwrap();
    let job = db.job(id).unwrap().unwrap();
    let first = db.logs(&job, 0).unwrap();
    assert!(!first.complete);
    assert_eq!(first.entries.len(), 64);
    assert!(
        first
            .entries
            .iter()
            .all(|row| row.attempt == 1 && row.text == "one")
    );
    let last = db.logs(&job, first.entries[63].cursor).unwrap();
    assert!(last.complete);
    assert_eq!(last.entries.len(), 1);
    assert_eq!(last.entries[0].attempt, 2);
    assert_eq!(last.entries[0].text, "two");
}

#[test]
fn push_and_pull_share_one_admission_limit_without_queue_head_blocking() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(&dir.path().join("db"), CONFIG).unwrap();
    let offline = db.submit_local("pull:offline", &ticket("a"), None).unwrap();
    let local = db.submit_local(WORKER, &ticket("b"), None).unwrap();
    let push = enqueue_push(&db);
    assert_eq!(db.pending().unwrap().len(), 1);
    assert_eq!(db.claim_limited(1).unwrap().unwrap().id, push);
    let now = now_ms;
    assert!(
        db.claim_pull(WORKER, &poll("a"), Admission::open(1), now)
            .unwrap()
            .is_none()
    );
    let wrong = Poll {
        platform: "linux/amd64".into(),
        ..poll("a")
    };
    assert!(
        db.claim_pull(WORKER, &wrong, Admission::open(2), now)
            .unwrap()
            .is_none()
    );
    let lease = db
        .claim_pull(WORKER, &poll("a"), Admission::open(2), now)
        .unwrap()
        .unwrap();
    assert_eq!(lease.job_id, local);
    let next = enqueue_push(&db);
    assert!(db.claim_limited(2).unwrap().is_none());
    assert!(db.complete_pull(WORKER, &completion(lease), now).unwrap());
    assert_eq!(db.claim_limited(2).unwrap().unwrap().id, next);
    assert_eq!(db.job(offline).unwrap().unwrap().status, "queued");
}

#[test]
fn unreadable_push_rows_do_not_break_pull_claim_or_expiry() {
    // bp-0jo.1: SQLite may evaluate predicates before joining pull_jobs.
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(&dir.path().join("db"), CONFIG).unwrap();
    let push = enqueue_push(&db);
    db.transaction(|tx| {
        tx.execute("UPDATE jobs SET request='{' WHERE id=?1", [push])?;
        Ok(())
    })
    .unwrap();
    let id = db.submit_local(WORKER, &ticket("local"), None).unwrap();
    db.expire_pull(now_ms).unwrap();
    let lease = db
        .claim_pull(WORKER, &poll("a"), Admission::open(1), now_ms)
        .unwrap()
        .unwrap();
    assert_eq!(lease.job_id, id);
    assert_eq!(db.job(push).unwrap().unwrap().status, "queued");
}

#[test]
fn exact_ticket_poll_and_receipt_replay_only() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let db = Database::open(&path, CONFIG).unwrap();
    let original = ticket("one");
    let id = db.submit_local(WORKER, &original, None).unwrap();
    let altered = LocalTicket {
        digest: "other".into(),
        ..original.clone()
    };
    assert!(
        db.submit_local(WORKER, &altered, None)
            .unwrap_err()
            .is::<LocalConflict>()
    );
    assert!(db.local_job(WORKER, &altered, true).unwrap().is_none());
    assert!(
        db.local_job("pull:other", &original, true)
            .unwrap()
            .is_none()
    );
    db.submit_local(WORKER, &ticket("two"), None).unwrap();
    let instant = now_ms();
    let now = || instant;
    let claim = |request: &Poll| {
        db.claim_pull(WORKER, request, Admission::open(2), now)
            .unwrap()
    };
    let lease = claim(&poll("one")).unwrap();
    assert_eq!(lease.job_id, id);
    assert_eq!(claim(&poll("one")).unwrap(), lease);
    assert!(claim(&poll("two")).is_none());
    assert!(
        claim(&Poll {
            nonce: "other".into(),
            ..poll("one")
        })
        .is_none()
    );
    assert!(
        claim(&Poll {
            slot: 2,
            ..poll("one")
        })
        .is_none()
    );
    for invalid in [
        Lease {
            token: "forged".into(),
            ..lease.clone()
        },
        Lease {
            ticket: altered,
            ..lease.clone()
        },
        Lease {
            slot: 2,
            ..lease.clone()
        },
        Lease {
            session: "two".into(),
            ..lease.clone()
        },
        Lease {
            job_id: 0,
            ..lease.clone()
        },
    ] {
        assert!(!db.renew_pull(WORKER, &invalid, now).unwrap());
        assert!(!db.complete_pull(WORKER, &completion(invalid), now).unwrap());
    }
    let mut result = completion(lease);
    assert!(!db.complete_pull("pull:other", &result, now).unwrap());
    assert!(db.complete_pull(WORKER, &result, now).unwrap());
    assert!(claim(&poll("one")).is_none());
    drop(db);
    let db = Database::open(&path, CONFIG).unwrap();
    assert_eq!(db.submit_local(WORKER, &original, None).unwrap(), id);
    let after_restart = || instant + 50_000;
    assert!(db.complete_pull(WORKER, &result, after_restart).unwrap());
    result.exit_code = Some(1);
    assert!(!db.complete_pull(WORKER, &result, after_restart).unwrap());
    assert_eq!(db.job(id).unwrap().unwrap().status, "succeeded");
    assert_eq!(db.attempts(id).unwrap().len(), 1);
    assert_eq!(db.result(id).unwrap().unwrap().command.exit_code, 0);
}

#[test]
fn time_waiting_for_the_sqlite_writer_counts_against_a_pull_lease() {
    // bp-0jo.1: requests arrive while active, but acquire the write lock at expiry.
    enum RequestKind {
        Replay,
        Renew,
        Complete,
        Sweep,
    }
    for kind in [
        RequestKind::Replay,
        RequestKind::Renew,
        RequestKind::Complete,
        RequestKind::Sweep,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let db = Database::open(&path, CONFIG).unwrap();
        let id = db.submit_local(WORKER, &ticket("one"), None).unwrap();
        let start = now_ms();
        let lease = db
            .claim_pull(WORKER, &poll("a"), Admission::open(1), || start)
            .unwrap()
            .unwrap();
        let writer = Connection::open(&path).unwrap();
        writer.execute_batch("BEGIN IMMEDIATE").unwrap();
        let time = Arc::new(AtomicU64::new(start + 29_999));
        let blocked = time.clone();
        db.0.connection
            .lock()
            .unwrap()
            .busy_handler(Some(move |count| {
                blocked.store(start + 30_000, Ordering::SeqCst);
                count == 0 && writer.execute_batch("ROLLBACK").is_ok()
            }))
            .unwrap();
        let clock = || time.load(Ordering::SeqCst);
        match kind {
            RequestKind::Replay => assert!(
                db.claim_pull(WORKER, &poll("a"), Admission::open(1), clock)
                    .unwrap()
                    .is_none()
            ),
            RequestKind::Renew => assert!(!db.renew_pull(WORKER, &lease, clock).unwrap()),
            RequestKind::Complete => {
                assert!(!db.complete_pull(WORKER, &completion(lease), clock).unwrap())
            }
            RequestKind::Sweep => {
                db.expire_pull(clock).unwrap();
                assert_eq!(db.job(id).unwrap().unwrap().status, "interrupted");
            }
        }
    }
}

#[test]
fn expiry_fences_late_results_and_releases_capacity_only_after_renewed_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(&dir.path().join("db"), CONFIG).unwrap();
    let id = db.submit_local(WORKER, &ticket("a"), None).unwrap();
    let next = db.submit_local(WORKER, &ticket("b"), None).unwrap();
    let now = now_ms();
    let lease = db
        .claim_pull(WORKER, &poll("a"), Admission::open(1), || now)
        .unwrap()
        .unwrap();
    assert!(db.renew_pull(WORKER, &lease, || now + 500).unwrap());
    db.expire_pull(|| now + 30_499).unwrap();
    assert_eq!(db.maintenance().unwrap().leases, 1);
    let expired = || now + 30_500;
    assert!(!db.renew_pull(WORKER, &lease, expired).unwrap());
    assert!(
        !db.complete_pull(WORKER, &completion(lease), expired)
            .unwrap()
    );
    db.expire_pull(expired).unwrap();
    assert_eq!(db.job(id).unwrap().unwrap().status, "interrupted");
    assert_eq!(db.attempts(id).unwrap()[0].outcome, Outcome::Interrupted);
    assert!(
        db.claim_pull(WORKER, &poll("a"), Admission::open(1), expired)
            .unwrap()
            .is_none()
    );
    let fresh = db
        .claim_pull(WORKER, &poll("b"), Admission::open(1), expired)
        .unwrap()
        .unwrap();
    assert_eq!(fresh.job_id, next);
}

#[test]
fn expiry_after_a_restart_fences_active_sessions_and_preserves_cancellation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let db = Database::open(&path, CONFIG).unwrap();
    let mut claims = Vec::new();
    for (slot, session) in [(1, "running"), (2, "cancelling")] {
        let ticket = ticket(session);
        db.submit_local(WORKER, &ticket, None).unwrap();
        let request = Poll {
            slot,
            ..poll(session)
        };
        let lease = db
            .claim_pull(WORKER, &request, Admission::open(2), now_ms)
            .unwrap()
            .unwrap();
        if slot == 2 {
            db.local_job(WORKER, &ticket, true).unwrap();
        }
        claims.push((request, lease));
    }
    let queued = db.submit_local(WORKER, &ticket("queued"), None).unwrap();
    drop(db);
    let db = Database::open(&path, CONFIG).unwrap();
    // The restart itself frees nothing; `restart` covers what it carries over.
    db.expire_pull(|| now_ms() + LEASE_MS).unwrap();
    for (request, lease) in claims {
        assert!(
            db.claim_pull(WORKER, &request, Admission::open(2), now_ms)
                .unwrap()
                .is_none()
        );
        assert!(!db.renew_pull(WORKER, &lease, now_ms).unwrap());
        let expected = if request.slot == 2 {
            Outcome::Cancelled
        } else {
            Outcome::Interrupted
        };
        assert_eq!(db.attempts(lease.job_id).unwrap()[0].outcome, expected);
        assert!(
            !db.complete_pull(WORKER, &completion(lease), now_ms)
                .unwrap()
        );
    }
    assert_eq!(
        db.claim_pull(WORKER, &poll("new"), Admission::open(2), now_ms)
            .unwrap()
            .unwrap()
            .job_id,
        queued
    );
}

#[test]
fn cancellation_wins_against_an_inflight_success() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(&dir.path().join("db"), CONFIG).unwrap();
    let id = db.submit_local(WORKER, &ticket("a"), None).unwrap();
    let lease = db
        .claim_pull(WORKER, &poll("a"), Admission::open(1), now_ms)
        .unwrap()
        .unwrap();
    db.cancel(id).unwrap();
    assert!(!db.renew_pull(WORKER, &lease, now_ms).unwrap());
    assert!(
        !db.complete_pull(WORKER, &completion(lease), now_ms)
            .unwrap()
    );
    assert!(db.result(id).unwrap().is_none());
    assert_eq!(db.job(id).unwrap().unwrap().status, "cancelled");
    assert_eq!(db.maintenance().unwrap().leases, 0);
}

#[test]
fn queue_deadline_excludes_controller_pause_and_applies_without_polls() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(&dir.path().join("db"), CONFIG).unwrap();
    let local = LocalTicket {
        wait_ms: 100,
        ..ticket("a")
    };
    let id = db.submit_local(WORKER, &local, None).unwrap();
    let view = db.job(id).unwrap().unwrap();
    assert_eq!(view.queue_budget_ms, Some(100));
    let start = u64::try_from(view.submitted_ms).unwrap();
    let gen_id = NonZeroU32::MIN;
    db.change_maintenance(gen_id, true, start + 10).unwrap();
    let claim = |at| {
        db.claim_pull(WORKER, &poll("a"), Admission::open(1), || start + at)
            .unwrap()
    };
    let expire = |at| db.expire_pull(|| start + at).unwrap();
    assert!(claim(20).is_none());
    expire(200);
    db.change_maintenance(gen_id, false, start + 210).unwrap();
    db.change_worker_maintenance(WORKER, gen_id, true, start + 220)
        .unwrap();
    assert!(claim(230).is_none());
    db.change_worker_maintenance(WORKER, gen_id, false, start + 240)
        .unwrap();
    expire(299);
    assert_eq!(db.job(id).unwrap().unwrap().status, "queued");
    assert!(claim(300).is_none());
    expire(300);
    let attempt = db.attempts(id).unwrap().remove(0);
    assert_eq!(attempt.outcome, Outcome::QueueDeadline);
    assert!(attempt.timing.connection_ms.is_none());
    assert!(attempt.worker.is_none());
}

#[test]
fn the_local_status_says_how_the_controller_ended_the_job() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(&dir.path().join("db"), CONFIG).unwrap();
    let status = |handle: &str| db.local_status(WORKER, &ticket(handle)).unwrap().unwrap();
    db.submit_local(WORKER, &ticket("late"), None).unwrap();
    // A job still waiting has no outcome yet.
    assert_eq!(
        status("late"),
        LocalStatus {
            status: "queued".into(),
            outcome: None,
            error: None,
            timing: None,
        }
    );
    db.expire_pull(|| now_ms() + 86_400_000).unwrap();
    let late = status("late");
    assert_eq!(late.status, "failed");
    assert_eq!(late.outcome, Some(Outcome::QueueDeadline));
    assert_eq!(
        late.error.as_deref(),
        Some("job exceeded its queue deadline")
    );
    // The job never started, so its whole wait is queue time and nothing synced.
    let timing = late.timing.unwrap();
    assert!(timing.queue_ms.unwrap() >= 86_400_000);
    assert_eq!(timing.source_sync_ms, None);
    db.submit_local(WORKER, &ticket("ran"), None).unwrap();
    let lease = db
        .claim_pull(WORKER, &poll("a"), Admission::open(1), now_ms)
        .unwrap()
        .unwrap();
    let mut failed = completion(lease);
    failed.exit_code = None;
    failed.timing.source_sync_ms = Some(1234);
    assert!(db.complete_pull(WORKER, &failed, now_ms).unwrap());
    let ran = status("ran");
    assert_eq!(ran.status, "failed");
    assert_eq!(ran.outcome, Some(Outcome::InfrastructureError));
    let timing = ran.timing.unwrap();
    assert_eq!(timing.source_sync_ms, Some(1234));
    // Claimed and completed within moments of submission, plus the worker's
    // own reported queue (zero in this fixture): far below a minute.
    assert!(timing.queue_ms.unwrap() < 60_000);
    assert!(db.local_status(WORKER, &ticket("gone")).unwrap().is_none());
}
