//! Jobs for a busy worker next to jobs for a free one, under one job limit.
use super::*;
use crate::{
    Timing,
    controller::{
        Admission,
        pull::{Completion, Lease, LocalTicket, Poll},
    },
};
use std::cell::Cell;

/// Two workers that no job can choose between. `engine` is the `mac` one.
const TWO: &str = r#"default_platform = "linux/amd64"
[[workers]]
name = "engine"
provider = "mac"
platform = "linux/amd64"
slots = 1
[[workers]]
name = "other"
provider = "aws"
platform = "linux/amd64"
slots = 1
engine = "tcp://127.0.0.1:9""#;

fn two_workers(root: &FsPath, port: u16, limit: usize) -> App {
    let app = state_with_config(root, fake::dagger(root, port, "exit 0"), TWO);
    *app.max_in_flight.lock().unwrap() = NonZeroUsize::new(limit).unwrap();
    app
}

/// Submits a job that can use only the worker of `provider`.
async fn submit_for(app: &App, provider: &str, wait_seconds: u64) -> i64 {
    let options = serde_json::json!({
        "wait_for_slot": {"secs":wait_seconds,"nanos":0}, "provider": provider
    });
    submit_with(app, options).await
}

async fn submit_with(app: &App, options: serde_json::Value) -> i64 {
    let source = app.root.join("source");
    std::fs::create_dir_all(&source).unwrap();
    let body = serde_json::json!({
        "job": {
            "source": source, "container": {"kind":"image", "value":"alpine"},
            "argv": ["true"], "env": {}, "exclude": [], "caches": {},
            "output": null, "fresh": false,
            "network": {"run":{"kind":"none"}, "build":{"kind":"none"}}
        },
        "options": options
    });
    let post = reqwest::Method::POST;
    let (status, text) = send_to(app.clone(), post, "/v1/jobs", &body.to_string()).await;
    assert!(status.is_success(), "{text}");
    serde_json::from_str::<JobView>(&text).unwrap().id
}

#[tokio::test]
async fn jobs_waiting_for_a_busy_worker_do_not_keep_a_job_for_a_free_one_in_the_queue() {
    let dir = tempfile::tempdir().unwrap();
    let api = fake::session_api(Run::Exits(0)).await;
    let app = two_workers(dir.path(), api, 2);
    let db = app.database.direct().clone();
    assert_eq!(db.lease("engine", 1, &[]).unwrap(), Some(1));
    let mut waiting = Vec::new();
    for _ in 0..3 {
        waiting.push(submit_for(&app, "mac", 60).await);
    }
    let controller = start(&app).await;
    until("the claims", || {
        job(&app, waiting[1]).status == "scheduling"
    })
    .await;
    let free = submit_for(&app, "aws", 60).await;
    until("the end of the job", || job(&app, free).is_terminal()).await;
    assert_eq!(job(&app, free).status, "succeeded", "{:?}", job(&app, free));
    let statuses: Vec<_> = waiting.iter().map(|id| job(&app, *id).status).collect();
    assert_eq!(statuses, ["scheduling", "scheduling", "queued"]);

    stop(app.clone(), controller).await;
    for id in waiting {
        assert_eq!(job(&app, id).status, "queued");
    }
}

const AGENT: &str = "pull:studio";

/// Queues a job for the agent. `handle` is a hexadecimal digit.
fn submit_pull(app: &App, handle: &str) {
    let ticket = LocalTicket {
        handle: handle.repeat(64),
        digest: "2".repeat(64),
        platform: "linux/arm64".into(),
        wait_ms: 60_000,
        egress: None,
    };
    let database = app.database.direct();
    database.submit_local(AGENT, &ticket, None).unwrap();
}

/// A new poll of an agent slot, under the lock on the job limit as in the poll route.
fn poll(app: &App, number: &Cell<u32>, slot: u16) -> Option<Lease> {
    number.set(number.get() + 1);
    let poll = Poll {
        session: format!("{:064x}", number.get()),
        nonce: "4".repeat(64),
        slot,
        platform: "linux/arm64".into(),
        remote: false,
    };
    let limit = app.max_in_flight.lock().unwrap();
    let database = app.database.direct();
    database
        .claim_pull(AGENT, &poll, Admission::open(limit.get()), now_ms)
        .unwrap()
}

#[tokio::test]
async fn agents_fill_all_but_one_place_and_leave_the_last_one_to_waiting_jobs() {
    let dir = tempfile::tempdir().unwrap();
    let (running, finish) = (CancellationToken::new(), CancellationToken::new());
    let api = fake::session_api(Run::Held {
        running: running.clone(),
        finish: finish.clone(),
        exit: 0,
    })
    .await;
    let app = two_workers(dir.path(), api, 3);
    let db = app.database.direct().clone();
    // Neither worker takes a job, and neither uses up the limit.
    for worker in ["engine", "other"] {
        db.set_draining(worker, false).unwrap();
    }
    let mut waiting = Vec::new();
    for provider in ["mac", "mac", "mac", "aws"] {
        waiting.push(submit_for(&app, provider, 60).await);
    }
    let controller = start(&app).await;
    until("the claims", || {
        waiting
            .iter()
            .all(|id| job(&app, *id).status == "scheduling")
    })
    .await;

    for handle in ["1", "2", "3", "4"] {
        submit_pull(&app, handle);
    }
    let polls = Cell::new(0);
    let first = poll(&app, &polls, 1).expect("a place for the agent");
    let second = poll(&app, &polls, 2).expect("another place for the agent");
    assert!(poll(&app, &polls, 3).is_none(), "the last place is kept");

    // The agent polls all the time, and a waiting job still gets the last place.
    db.clear_draining("engine").unwrap();
    until("the first waiting job", || {
        assert!(poll(&app, &polls, 3).is_none());
        job(&app, waiting[0]).status == "running"
    })
    .await;

    // So it does with a place that becomes free while the limit is reached.
    db.clear_draining("other").unwrap();
    assert_eq!(db.room(3).unwrap(), 0);
    let completion = Completion {
        lease: second,
        exit_code: Some(0),
        timing: Timing::default(),
        engine: None,
        cut: None,
    };
    assert!(db.complete_pull(AGENT, &completion, now_ms).unwrap());
    until("the job for the other worker", || {
        assert!(poll(&app, &polls, 2).is_none());
        job(&app, waiting[3]).status == "running"
    })
    .await;
    assert!(running.is_cancelled());
    assert_eq!(job(&app, first.job_id).status, "running");

    finish.cancel();
    until("the end of the waiting jobs", || {
        waiting.iter().all(|id| job(&app, *id).is_terminal())
    })
    .await;
    // Nothing waits any more, so the agent gets the last place too.
    for slot in [2, 3] {
        assert!(poll(&app, &polls, slot).is_some());
    }
    assert_eq!(db.room(3).unwrap(), 0);
    stop(app, controller).await;
}

#[tokio::test]
async fn no_more_jobs_than_the_limit_have_a_slot_and_the_oldest_comes_first() {
    let dir = tempfile::tempdir().unwrap();
    let (running, finish) = (CancellationToken::new(), CancellationToken::new());
    let api = fake::session_api(Run::Held {
        running: running.clone(),
        finish: finish.clone(),
        exit: 0,
    })
    .await;
    let app = two_workers(dir.path(), api, 1);
    let db = app.database.direct().clone();
    for worker in ["engine", "other"] {
        assert_eq!(db.lease(worker, 1, &[]).unwrap(), Some(1));
    }
    let [old, new] = [
        submit_for(&app, "mac", 60).await,
        submit_for(&app, "aws", 60).await,
    ];
    let controller = start(&app).await;
    until("both claims", || job(&app, new).status == "scheduling").await;
    // Both slots are free before either job looks again.
    db.transaction(|tx| Ok(tx.execute("DELETE FROM leases", [])?))
        .unwrap();
    tokio::time::timeout(LIMIT, running.cancelled())
        .await
        .expect("no job ran");
    // Long enough for the other job to look again.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let statuses = [old, new].map(|id| job(&app, id).status);
    assert_eq!(statuses, ["running", "scheduling"]);
    assert_eq!(db.maintenance().unwrap().leases, 1);

    finish.cancel();
    until("the end of both jobs", || {
        [old, new].iter().all(|id| job(&app, *id).is_terminal())
    })
    .await;
    assert_eq!([old, new].map(|id| job(&app, id).status), ["succeeded"; 2]);
    stop(app, controller).await;
}

#[tokio::test]
async fn a_job_that_does_not_wait_for_a_slot_waits_for_room_under_the_limit() {
    let dir = tempfile::tempdir().unwrap();
    let api = fake::session_api(Run::Exits(0)).await;
    let app = two_workers(dir.path(), api, 1);
    let db = app.database.direct().clone();
    // Another job is connecting, so the limit is reached.
    assert_eq!(db.lease("engine", 1, &[]).unwrap(), Some(1));
    let id = submit_for(&app, "aws", 0).await;
    let controller = start(&app).await;
    until("the claim", || job(&app, id).status != "queued").await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(job(&app, id).status, "scheduling", "{:?}", job(&app, id));

    db.release_slot("engine", 1).unwrap();
    until("the end of the job", || job(&app, id).is_terminal()).await;
    assert_eq!(job(&app, id).status, "succeeded", "{:?}", job(&app, id));

    // Room without a free slot still ends such a job at once.
    *app.max_in_flight.lock().unwrap() = NonZeroUsize::new(2).unwrap();
    assert_eq!(db.lease("other", 1, &[]).unwrap(), Some(1));
    let id = submit_for(&app, "aws", 0).await;
    until("the end of the job", || job(&app, id).is_terminal()).await;
    let error = job(&app, id).error.unwrap();
    assert!(error.contains("no ready free slot"), "{error}");
    stop(app, controller).await;
}

#[tokio::test]
async fn a_slot_whose_release_failed_goes_to_a_waiting_job_without_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let api = fake::session_api(Run::Exits(0)).await;
    let app = two_workers(dir.path(), api, 1);
    let db = app.database.direct().clone();
    assert_eq!(db.lease("engine", 1, &[]).unwrap(), Some(1));
    db.transaction(|tx| {
        Ok(tx.execute_batch(
            "CREATE TRIGGER broken BEFORE DELETE ON leases
             BEGIN SELECT RAISE(ABORT, 'disk I/O error'); END",
        )?)
    })
    .unwrap();
    db.release_slot("engine", 1).unwrap_err();
    db.transaction(|tx| Ok(tx.execute_batch("DROP TRIGGER broken")?))
        .unwrap();

    // The slot also uses up the limit, so not even the free worker could run a job.
    let ids = [
        submit_for(&app, "mac", 60).await,
        submit_for(&app, "aws", 60).await,
    ];
    let controller = start(&app).await;
    until("the end of both jobs", || {
        ids.iter().all(|id| job(&app, *id).is_terminal())
    })
    .await;
    assert_eq!(ids.map(|id| job(&app, id).status), ["succeeded"; 2]);
    stop(app, controller).await;
}

#[tokio::test]
async fn a_job_that_only_the_limit_kept_from_a_free_slot_says_so() {
    let dir = tempfile::tempdir().unwrap();
    let api = fake::session_api(Run::Exits(0)).await;
    let app = two_workers(dir.path(), api, 1);
    let db = app.database.direct().clone();
    assert_eq!(db.lease("engine", 1, &[]).unwrap(), Some(1));
    let id = submit_for(&app, "aws", 2).await;
    let controller = start(&app).await;
    until("the end of the job", || job(&app, id).is_terminal()).await;
    let error = job(&app, id).error.unwrap();
    assert!(error.contains("max-in-flight limit"), "{error}");
    stop(app, controller).await;
}

#[tokio::test]
async fn a_queue_of_jobs_that_no_worker_can_run_is_not_claimed_all_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let api = fake::session_api(Run::Exits(0)).await;
    let app = two_workers(dir.path(), api, 1);
    let mut ids = Vec::new();
    for number in 0..100 {
        let platform = format!("linux/made-up-{number}");
        ids.push(submit_with(&app, serde_json::json!({"platform": platform})).await);
    }
    let controller = start(&app).await;
    until("the end of the jobs", || {
        ids.iter().all(|id| job(&app, *id).is_terminal())
    })
    .await;
    let kinds: Vec<String> = app
        .database
        .direct()
        .read(|conn| {
            let mut events = conn.prepare("SELECT kind FROM events ORDER BY id")?;
            let kinds = events.query_map([], |row| row.get(0))?;
            Ok(kinds.collect::<rusqlite::Result<_>>()?)
        })
        .unwrap();
    let (mut claimed, mut most) = (0, 0);
    for kind in kinds {
        match kind.as_str() {
            "scheduling" => claimed += 1,
            "failed" => claimed -= 1,
            _ => {}
        }
        most = most.max(claimed);
    }
    assert_eq!(claimed, 0);
    assert!((1..10).contains(&most), "{most} claimed at once");
    stop(app, controller).await;
}
