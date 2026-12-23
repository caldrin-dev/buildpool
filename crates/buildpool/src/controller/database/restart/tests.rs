use super::*;
use crate::{
    Attempt, ContainerSource, Job, Network, Networks, Outcome, Timing,
    controller::{StoredSubmission, database::tests::CONFIG},
    queue::{Request, now_ms},
};
use std::path::Path;

fn open(dir: &Path) -> Database {
    Database::open(&dir.join("controller.sqlite"), CONFIG).unwrap()
}

fn enqueue(db: &Database) -> i64 {
    let job = Job {
        source: ".".into(),
        container: ContainerSource::Image("alpine".into()),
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
        platform: "linux/amd64".into(),
        provider: None,
        spot: false,
        submitted_ms: now_ms() - 1_000,
        pull: false,
    };
    db.enqueue(&spec, &request).unwrap().id
}

fn attempt(id: i64) -> Attempt {
    Attempt {
        job: id.to_string(),
        attempt: 1,
        submitted_ms: now_ms(),
        finished_ms: now_ms(),
        platform: "linux/amd64".into(),
        worker: None,
        provider: None,
        market: None,
        outcome: Outcome::QueueDeadline,
        timing: Timing::default(),
    }
}

fn start(db: &Database, id: i64) {
    assert_eq!(db.lease("engine", 1, &[]).unwrap(), Some(1));
    db.running(id, "engine", 1).unwrap();
}

#[test]
fn a_waiting_job_goes_back_to_its_place_in_the_queue() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let (first, second) = (enqueue(&db), enqueue(&db));
    assert_eq!(db.claim().unwrap().unwrap().id, first);
    // The slot it was connecting to. The row does not name the job.
    assert_eq!(db.lease("engine", 1, &[]).unwrap(), Some(1));
    drop(db);

    let db = open(dir.path());
    let job = db.job(first).unwrap().unwrap();
    assert_eq!((job.status.as_str(), job.finished_ms), ("queued", None));
    assert_eq!(job.error, None);
    assert_eq!(db.maintenance().unwrap().leases, 0);
    let last = db.changes(first, 0).unwrap().pop().unwrap();
    assert_eq!(last.kind, "queued");
    assert_eq!(last.data, json!({"reason": "controller restarted"}));
    // The wait goes on from the submission, as if the job had never been claimed.
    let timings = db.timings(first).unwrap().unwrap();
    assert!(timings.controller_queue_ms.unwrap() >= 1_000);
    assert_eq!(timings.controller_queue_ms, timings.elapsed_ms);
    assert_eq!(timings.admission_ms, None);

    assert_eq!(db.claim().unwrap().unwrap().id, first);
    assert_eq!(db.claim().unwrap().unwrap().id, second);
    start(&db, first);
    let timings = db.timings(first).unwrap().unwrap();
    assert_eq!(
        timings.controller_queue_ms.unwrap() + timings.admission_ms.unwrap(),
        timings.first_start_wait_ms.unwrap()
    );
}

#[test]
fn a_job_that_may_have_started_or_was_ending_is_not_requeued() {
    type Arrange = fn(&Database, i64);
    let cases: [(&str, &str, Arrange); 5] = [
        ("runs on a slot", "interrupted", start),
        ("waits for its next attempt", "interrupted", |db, id| {
            start(db, id);
            db.waiting(id).unwrap();
        }),
        ("has recorded an attempt", "interrupted", |db, id| {
            db.record(id, &attempt(id)).unwrap();
        }),
        ("is being cancelled", "cancelled", |db, id| {
            db.cancel(id).unwrap();
        }),
        ("was cancelled while running", "cancelled", |db, id| {
            start(db, id);
            db.cancel(id).unwrap();
        }),
    ];
    for (case, expected, arrange) in cases {
        let dir = tempfile::tempdir().unwrap();
        let db = open(dir.path());
        let id = enqueue(&db);
        db.claim().unwrap().unwrap();
        arrange(&db, id);
        assert!(!db.requeue(id).unwrap(), "{case}");
        drop(db);

        let db = open(dir.path());
        let job = db.job(id).unwrap().unwrap();
        assert_eq!(job.status, expected, "{case}");
        assert_eq!(job.error.as_deref(), Some("controller restarted"), "{case}");
        assert!(db.claim().unwrap().is_none(), "{case}");
    }
}

#[test]
fn a_requeued_job_can_no_longer_start() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let id = enqueue(&db);
    db.claim().unwrap().unwrap();
    assert!(db.requeue(id).unwrap());
    assert_eq!(db.lease("engine", 1, &[]).unwrap(), Some(1));
    assert!(db.running(id, "engine", 1).is_err());
    assert!(db.waiting(id).is_err());
    assert!(!db.requeue(id).unwrap());
}

#[test]
fn a_job_whose_controller_keeps_crashing_while_it_waits_is_interrupted() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(dir.path());
    let (id, next) = (enqueue(&db), enqueue(&db));
    // Planned stops do not count, however many there are.
    for _ in 0..=MAX_REQUEUES {
        assert_eq!(db.claim().unwrap().unwrap().id, id);
        assert!(db.requeue(id).unwrap());
        drop(db);
        db = open(dir.path());
    }
    for _ in 0..MAX_REQUEUES {
        assert_eq!(db.claim().unwrap().unwrap().id, id);
        drop(db);
        db = open(dir.path());
        assert_eq!(db.job(id).unwrap().unwrap().status, "queued");
    }
    assert_eq!(db.claim().unwrap().unwrap().id, id);
    drop(db);

    let db = open(dir.path());
    let job = db.job(id).unwrap().unwrap();
    assert_eq!(job.status, "interrupted");
    assert!(job.finished_ms.is_some());
    let error = job.error.unwrap();
    assert!(error.contains("crashed or was killed 6 times"), "{error}");
    let last = db.changes(id, 0).unwrap().pop().unwrap();
    assert_eq!(last.data, json!({"reason": error}));
    assert_eq!(db.claim().unwrap().unwrap().id, next);
}

#[test]
fn a_job_that_started_after_many_crashes_ends_like_any_other() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(dir.path());
    let id = enqueue(&db);
    for _ in 0..MAX_REQUEUES {
        db.claim().unwrap().unwrap();
        drop(db);
        db = open(dir.path());
    }
    db.claim().unwrap().unwrap();
    start(&db, id);
    db.waiting(id).unwrap();
    drop(db);
    let job = open(dir.path()).job(id).unwrap().unwrap();
    assert_eq!(job.status, "interrupted");
    assert_eq!(job.error.as_deref(), Some("controller restarted"));
}

#[test]
fn a_commit_reaches_the_disk_and_not_only_its_cache() {
    let dir = tempfile::tempdir().unwrap();
    // Not `Database::open`, which turns the full flush off in tests.
    let settings = Database::open_controller(&dir.path().join("controller.sqlite"), CONFIG, None)
        .unwrap()
        .read(|conn| {
            let setting = |name| conn.pragma_query_value(None, name, |row| row.get::<_, i64>(0));
            Ok((setting("synchronous")?, setting("fullfsync")?))
        })
        .unwrap();
    // FULL, which syncs the WAL at every commit, and with F_FULLFSYNC where there is one.
    assert_eq!(settings, (2, 1));
}
