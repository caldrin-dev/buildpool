//! A controller whose database another process has locked for longer than a write waits.
use super::{
    stopping::{failure, run_and_wait},
    *,
};
use rusqlite::Connection;

const PATIENCE: Duration = Duration::from_millis(50);

/// Locks the database as another process would, until this is dropped.
fn lock(app: &App) -> Connection {
    let db = app.database.direct();
    db.read(|conn| Ok(conn.busy_timeout(PATIENCE)?)).unwrap();
    let other = Connection::open(app.root.join("controller.sqlite")).unwrap();
    other.busy_timeout(LIMIT).unwrap();
    other.execute_batch("BEGIN IMMEDIATE").unwrap();
    other
}

#[tokio::test]
async fn a_lockout_ends_neither_the_controller_nor_a_job() {
    let dir = tempfile::tempdir().unwrap();
    let (running, finish) = (CancellationToken::new(), CancellationToken::new());
    let api = fake::session_api(Run::Held {
        running: running.clone(),
        finish: finish.clone(),
        exit: 0,
    })
    .await;
    let app = state(dir.path(), fake::dagger(dir.path(), api, "exit 0"));
    let (controller, runs, waits) = run_and_wait(&app, dir.path(), &running).await;

    let other = lock(&app);
    tokio::time::sleep(PATIENCE * 10).await;
    // The command ends while its end cannot be saved.
    finish.cancel();
    tokio::time::sleep(PATIENCE * 20).await;
    assert!(!controller.is_finished(), "the controller stopped");
    assert_eq!(job(&app, runs).status, "running");
    assert_eq!(job(&app, waits).status, "scheduling");
    let path = format!("/v1/jobs/{runs}");
    let (status, _) = send_to(app.clone(), reqwest::Method::GET, &path, "").await;
    assert_eq!(status, StatusCode::OK);
    let (status, body) = send_to(app.clone(), reqwest::Method::DELETE, &path, "").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(reason(&body).contains("locked"), "{body}");

    drop(other);
    until("the end of both jobs", || {
        [runs, waits].iter().all(|id| job(&app, *id).is_terminal())
    })
    .await;
    let db = app.database.direct();
    for id in [runs, waits] {
        let ended = job(&app, id);
        assert_eq!(ended.status, "succeeded", "{ended:?}");
        assert_eq!(db.attempts(id).unwrap().len(), 1);
        let events = db.changes(id, 0).unwrap();
        let ends = events.iter().filter(|event| event.kind == "succeeded");
        assert_eq!(ends.count(), 1);
        // The output of the job that ended during the lockout is not lost.
        let log = db.logs(&ended, 0).unwrap().entries;
        let log: Vec<_> = log.iter().map(|row| (&*row.stream, &*row.text)).collect();
        assert_eq!(log, [("stdout", "x"), ("stderr", "x")]);
    }
    until("the release of the slot", || {
        db.maintenance().unwrap().leases == 0
    })
    .await;
    stop(app.clone(), controller).await;
}

#[tokio::test]
async fn a_controller_stops_during_a_lockout_and_leaves_its_jobs_to_the_next_one() {
    let dir = tempfile::tempdir().unwrap();
    let running = CancellationToken::new();
    let api = fake::session_api(Run::Endless(running.clone())).await;
    let dagger = fake::dagger(dir.path(), api, "exit 0");
    let app = state(dir.path(), dagger.clone());
    let (controller, runs, waits) = run_and_wait(&app, dir.path(), &running).await;

    let other = lock(&app);
    app.shutdown.cancel();
    let error = failure(controller).await;
    assert!(error.contains("locked"), "{error}");
    drop((other, app));

    let app = state(dir.path(), dagger);
    assert_eq!(job(&app, runs).status, "interrupted");
    assert_eq!(job(&app, waits).status, "queued");
    let attempts = app.database.direct().attempts(waits).unwrap();
    assert!(attempts.is_empty(), "{attempts:?}");
}

#[tokio::test]
async fn a_lockout_that_ends_while_the_controller_stops_costs_no_job_its_orderly_stop() {
    let dir = tempfile::tempdir().unwrap();
    let running = CancellationToken::new();
    let api = fake::session_api(Run::Endless(running.clone())).await;
    // The session of the running job records that it was asked to close.
    let closed = dir.path().join("closed");
    let closing = format!(": >'{}'", closed.display());
    let app = state(dir.path(), fake::dagger(dir.path(), api, &closing));
    let (controller, runs, waits) = run_and_wait(&app, dir.path(), &running).await;

    let db = app.database.direct();
    assert!(db.gate("refused").unwrap());
    let other = lock(&app);
    until("the lockout", || db.locked_out()).await;
    // The scheduler repeats no release during the lock, and none once it stops.
    db.release_gate("refused").unwrap_err();
    app.shutdown.cancel();
    // The command does not wait for the database to be stopped.
    until("the end of the session", || closed.exists()).await;
    tokio::time::sleep(PATIENCE).await;
    assert!(!controller.is_finished(), "the controller did not wait");
    drop(other);
    stop(app.clone(), controller).await;

    // Taken anew, so it was free.
    assert!(db.gate("refused").unwrap());
    assert_eq!(db.maintenance().unwrap().leases, 0);
    let ended = job(&app, runs);
    assert_eq!(ended.status, "interrupted");
    assert_eq!(ended.error.as_deref(), Some("controller shutting down"));
    assert_eq!(db.attempts(runs).unwrap().len(), 1);
    assert_eq!(job(&app, waits).status, "queued");
    let attempts = db.attempts(waits).unwrap();
    assert!(attempts.is_empty(), "{attempts:?}");
}
