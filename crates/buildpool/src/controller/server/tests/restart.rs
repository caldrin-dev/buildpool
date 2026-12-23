//! The controller's own jobs when it stops or is killed, and starts again.
use super::*;
use crate::{
    Outcome,
    engine::fake::{self, Run},
    queue::now_ms,
};
use tokio::task::JoinHandle;

pub(in crate::controller::server) mod busy;
mod locked;
mod stopping;

const LIMIT: Duration = Duration::from_secs(10);

/// A controller on the database in `root` whose engine sessions `dagger` opens.
fn state(root: &FsPath, dagger: PathBuf) -> App {
    state_with_config(root, dagger, CONFIG)
}

fn state_with_config(root: &FsPath, dagger: PathBuf, config: &str) -> App {
    let mut state = Arc::into_inner(test_state_with_config(root, config)).unwrap();
    let database = state.database.direct().clone();
    let pool = Pool::managed(config, database, dagger.clone(), &state.root).unwrap();
    state.pool = Arc::new(RwLock::new(Arc::new(pool)));
    state.dagger = dagger;
    Arc::new(state)
}

pub(in crate::controller::server) async fn start(state: &App) -> JoinHandle<Result<()>> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    tokio::spawn(run(state.clone(), listener, None))
}

pub(in crate::controller::server) async fn stop(state: App, controller: JoinHandle<Result<()>>) {
    state.shutdown.cancel();
    tokio::time::timeout(LIMIT, controller)
        .await
        .expect("the controller did not stop")
        .unwrap()
        .unwrap();
}

/// Submits the same keyed request each time.
async fn submit(state: &App, root: &FsPath) -> i64 {
    submit_as(state, root, "ci:restart:1", None).await
}

async fn submit_as(state: &App, root: &FsPath, key: &str, spot_retries: Option<u8>) -> i64 {
    let source = root.join("source");
    std::fs::create_dir_all(&source).unwrap();
    let body = serde_json::json!({
        "job": {
            "source": source, "container": {"kind":"image", "value":"alpine"},
            "argv": ["true"], "env": {}, "exclude": [], "caches": {},
            "output": null, "fresh": false,
            "network": {"run":{"kind":"none"}, "build":{"kind":"none"}}
        },
        "options": {"wait_for_slot": {"secs":60,"nanos":0}, "spot_retries": spot_retries}
    });
    let (status, text) = send_request(
        state.clone(),
        reqwest::Method::POST,
        "/v1/submissions/workspace",
        &body.to_string(),
        TOKEN,
        Some(key),
    )
    .await;
    assert!(status.is_success(), "{text}");
    serde_json::from_str::<JobView>(&text).unwrap().id
}

pub(in crate::controller::server) fn job(state: &App, id: i64) -> JobView {
    state.database.direct().job(id).unwrap().unwrap()
}

pub(in crate::controller::server) async fn until(what: &str, done: impl Fn() -> bool) {
    tokio::time::timeout(LIMIT, async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out: {what}"));
}

#[tokio::test]
async fn a_job_waiting_for_a_slot_survives_a_stop_and_a_kill_and_then_runs_once() {
    for killed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let api = fake::session_api(Run::Exits(0)).await;
        let dagger = fake::dagger(dir.path(), api, "exit 0");
        let app = state(dir.path(), dagger.clone());
        let db = app.database.direct().clone();
        // Another job has the only slot.
        assert_eq!(db.lease("engine", 1, &[]).unwrap(), Some(1));
        let id = submit(&app, dir.path()).await;
        if killed {
            let claimed = claim_with_capacity(&app, &db).unwrap().unwrap();
            assert_eq!(claimed.id, id);
        } else {
            let controller = start(&app).await;
            until("the claim", || job(&app, id).status == "scheduling").await;
            stop(app.clone(), controller).await;
            assert_eq!(job(&app, id).status, "queued");
        }
        assert!(db.attempts(id).unwrap().is_empty());
        drop((app, db));

        let app = state(dir.path(), dagger);
        assert_eq!(job(&app, id).status, "queued");
        assert_eq!(submit(&app, dir.path()).await, id);
        let controller = start(&app).await;
        until("the end of the job", || job(&app, id).is_terminal()).await;
        assert_eq!(job(&app, id).status, "succeeded", "{:?}", job(&app, id));
        let events = app.database.direct().changes(id, 0).unwrap();
        let kinds: Vec<_> = events.iter().map(|event| event.kind.as_str()).collect();
        assert_eq!(
            kinds,
            [
                "queued",
                "scheduling",
                "queued",
                "scheduling",
                "running",
                "attempt",
                "succeeded"
            ]
        );
        assert_eq!(submit(&app, dir.path()).await, id);
        stop(app, controller).await;
    }
}

#[tokio::test]
async fn a_requeued_job_runs_before_one_submitted_after_it() {
    let dir = tempfile::tempdir().unwrap();
    let api = fake::session_api(Run::Exits(0)).await;
    let dagger = fake::dagger(dir.path(), api, "exit 0");
    let app = state(dir.path(), dagger.clone());
    let db = app.database.direct().clone();
    assert_eq!(db.lease("engine", 1, &[]).unwrap(), Some(1));
    let old = submit(&app, dir.path()).await;
    let controller = start(&app).await;
    until("the claim", || job(&app, old).status == "scheduling").await;
    let new = submit_as(&app, dir.path(), "ci:restart:2", None).await;
    stop(app.clone(), controller).await;
    assert_eq!(job(&app, old).status, "queued");
    drop((app, db));

    let app = state(dir.path(), dagger);
    *app.max_in_flight.lock().unwrap() = NonZeroUsize::new(2).unwrap();
    let db = app.database.direct().clone();
    assert_eq!(db.lease("engine", 1, &[]).unwrap(), Some(1));
    let controller = start(&app).await;
    until("both claims", || {
        [old, new]
            .iter()
            .all(|id| job(&app, *id).status == "scheduling")
    })
    .await;
    db.release_slot("engine", 1).unwrap();
    until("the end of both jobs", || {
        [old, new].iter().all(|id| job(&app, *id).is_terminal())
    })
    .await;
    let started = [old, new].map(|id| {
        let events = db.changes(id, 0).unwrap();
        events
            .iter()
            .find(|event| event.kind == "running")
            .unwrap()
            .id
    });
    assert!(started[0] < started[1], "{started:?}");
    stop(app, controller).await;
}

#[tokio::test]
async fn a_stop_requeues_a_job_that_is_still_connecting_and_frees_its_slot() {
    let dir = tempfile::tempdir().unwrap();
    // This engine accepts the session and never answers.
    let api = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = api.local_addr().unwrap().port();
    let app = state(dir.path(), fake::dagger(dir.path(), port, "exit 0"));
    let id = submit(&app, dir.path()).await;
    let controller = start(&app).await;
    until("a session", || dir.path().join("opened").exists()).await;
    let db = app.database.direct().clone();
    assert_eq!(db.maintenance().unwrap().leases, 1);
    stop(app.clone(), controller).await;
    assert_eq!(job(&app, id).status, "queued");
    assert_eq!(db.maintenance().unwrap().leases, 0);
    assert!(db.attempts(id).unwrap().is_empty());
}

#[tokio::test]
async fn a_stop_still_interrupts_a_running_job() {
    let dir = tempfile::tempdir().unwrap();
    let running = CancellationToken::new();
    let api = fake::session_api(Run::Endless(running.clone())).await;
    let dagger = fake::dagger(dir.path(), api, "exit 0");
    let app = state(dir.path(), dagger.clone());
    let id = submit(&app, dir.path()).await;
    let controller = start(&app).await;
    tokio::time::timeout(LIMIT, running.cancelled())
        .await
        .expect("the job did not run");
    stop(app.clone(), controller).await;
    let ended = job(&app, id);
    assert_eq!(ended.status, "interrupted");
    assert_eq!(ended.error.as_deref(), Some("controller shutting down"));
    let attempts = app.database.direct().attempts(id).unwrap();
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].outcome, Outcome::Cancelled);
    drop(app);
    assert_eq!(job(&state(dir.path(), dagger), id).status, "interrupted");
}

#[tokio::test]
async fn a_stop_ends_a_waiting_job_that_is_being_cancelled_as_cancelled() {
    let dir = tempfile::tempdir().unwrap();
    let app = state(dir.path(), "dagger".into());
    let db = app.database.direct().clone();
    assert_eq!(db.lease("engine", 1, &[]).unwrap(), Some(1));
    let id = submit(&app, dir.path()).await;
    let controller = start(&app).await;
    until("the claim", || job(&app, id).status == "scheduling").await;
    // Only the database knows yet: the stop comes before the job hears of its cancellation.
    assert_eq!(db.cancel(id).unwrap().unwrap().status, "cancelling");
    stop(app.clone(), controller).await;
    assert_eq!(job(&app, id).status, "cancelled");
}

#[tokio::test]
async fn the_queue_deadline_of_a_requeued_job_counts_from_its_submission() {
    let dir = tempfile::tempdir().unwrap();
    let app = state(dir.path(), "dagger".into());
    let id = submit(&app, dir.path()).await;
    let db = app.database.direct().clone();
    let submitted = i64::try_from(now_ms() - 61_000).unwrap();
    db.transaction(|tx| {
        tx.execute(
            "UPDATE jobs SET submitted_ms=?1,request=json_set(request,'$.submitted_ms',?1)",
            [submitted],
        )?;
        Ok(())
    })
    .unwrap();
    claim_with_capacity(&app, &db).unwrap().unwrap();
    drop((app, db));

    let app = state(dir.path(), "dagger".into());
    let controller = start(&app).await;
    until("the end of the job", || job(&app, id).is_terminal()).await;
    let ended = job(&app, id);
    assert_eq!(ended.status, "failed");
    assert_eq!(
        ended.error.as_deref(),
        Some("job exceeded its queue deadline")
    );
    let attempts = app.database.direct().attempts(id).unwrap();
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].outcome, Outcome::QueueDeadline);
    assert!(attempts[0].timing.queue_ms >= 61_000);
    stop(app, controller).await;
}
