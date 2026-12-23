//! What happens to the other jobs while the controller stops.
use super::*;

const NO_SPACE: &str = "no space left for this job";

/// Makes the database refuse to give job `id` the status `status`.
fn refuse(app: &App, id: i64, status: &str) {
    app.database
        .direct()
        .transaction(|tx| {
            tx.execute_batch(&format!(
                "CREATE TRIGGER refuse BEFORE UPDATE OF status ON jobs
                 WHEN NEW.id={id} AND NEW.status='{status}'
                 BEGIN SELECT RAISE(ABORT,'{NO_SPACE}'); END;"
            ))?;
            Ok(())
        })
        .unwrap();
}

/// Starts a controller with one job that runs on the only slot and one that waits for it, and
/// returns once both have got that far.
pub(super) async fn run_and_wait(
    app: &App,
    root: &FsPath,
    running: &CancellationToken,
) -> (JoinHandle<Result<()>>, i64, i64) {
    *app.max_in_flight.lock().unwrap() = NonZeroUsize::new(2).unwrap();
    let runs = submit(app, root).await;
    let controller = start(app).await;
    tokio::time::timeout(LIMIT, running.cancelled())
        .await
        .expect("the job did not run");
    let waits = submit_as(app, root, "ci:restart:2", None).await;
    until("the claim", || job(app, waits).status == "scheduling").await;
    (controller, runs, waits)
}

pub(super) async fn failure(controller: JoinHandle<Result<()>>) -> String {
    let ended = tokio::time::timeout(LIMIT, controller)
        .await
        .expect("the controller did not stop")
        .unwrap();
    format!("{:#}", ended.expect_err("the controller hid the error"))
}

#[tokio::test]
async fn a_failed_requeue_leaves_every_job_its_orderly_stop() {
    let dir = tempfile::tempdir().unwrap();
    let running = CancellationToken::new();
    let api = fake::session_api(Run::Endless(running.clone())).await;
    let app = state(dir.path(), fake::dagger(dir.path(), api, "exit 0"));
    let (controller, runs, waits) = run_and_wait(&app, dir.path(), &running).await;
    refuse(&app, waits, "queued");

    app.shutdown.cancel();
    let error = failure(controller).await;
    assert!(error.contains(NO_SPACE), "{error}");
    let db = app.database.direct();
    for id in [runs, waits] {
        let ended = job(&app, id);
        assert_eq!(ended.status, "interrupted");
        assert_eq!(ended.error.as_deref(), Some("controller shutting down"));
        assert_eq!(db.attempts(id).unwrap().len(), 1);
    }
    assert_eq!(db.maintenance().unwrap().leases, 0);
}

#[tokio::test]
async fn a_result_that_cannot_be_saved_leaves_the_other_jobs_their_orderly_stop() {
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
    refuse(&app, runs, "succeeded");

    finish.cancel();
    let error = failure(controller).await;
    assert!(error.contains(NO_SPACE), "{error}");
    assert_eq!(job(&app, waits).status, "queued");
    let events = app.database.direct().changes(waits, 0).unwrap();
    assert_eq!(
        events.last().unwrap().data,
        serde_json::json!({"reason": "controller shutting down"})
    );
}

#[tokio::test]
async fn a_stop_between_two_spot_attempts_interrupts_the_job() {
    let dir = tempfile::tempdir().unwrap();
    let api = fake::session_api(Run::Fails).await;
    let dagger = fake::dagger(dir.path(), api, "exit 0");
    let app = state_with_config(dir.path(), dagger.clone(), fake::SPOT_CONFIG);
    fake::reclaimed_spot_worker(&*app.current_pool().await).await;
    let id = submit_as(&app, dir.path(), "ci:restart:1", Some(1)).await;
    let controller = start(&app).await;
    let db = app.database.direct().clone();
    until("the pause after the first attempt", || {
        db.attempts(id).unwrap().len() == 1 && job(&app, id).status == "scheduling"
    })
    .await;

    stop(app.clone(), controller).await;
    let ended = job(&app, id);
    assert_eq!(ended.status, "interrupted");
    assert_eq!(ended.error.as_deref(), Some("controller shutting down"));
    let attempts = db.attempts(id).unwrap();
    let outcomes: Vec<_> = attempts.iter().map(|attempt| attempt.outcome).collect();
    assert_eq!(outcomes, [Outcome::Interrupted, Outcome::Cancelled]);
    drop((app, db));

    let app = state_with_config(dir.path(), dagger, fake::SPOT_CONFIG);
    assert_eq!(job(&app, id).status, "interrupted");
}

#[tokio::test]
async fn a_requeued_job_can_be_cancelled_while_the_old_controller_still_stops() {
    let dir = tempfile::tempdir().unwrap();
    let running = CancellationToken::new();
    let api = fake::session_api(Run::Endless(running.clone())).await;
    // The running job's session closes only when the test says so.
    let release = dir.path().join("release");
    let closing = format!(
        "while [ ! -e '{}' ]; do sleep 0.01; done",
        release.display()
    );
    let dagger = fake::dagger(dir.path(), api, &closing);
    let app = state(dir.path(), dagger.clone());
    let (controller, _, waits) = run_and_wait(&app, dir.path(), &running).await;

    app.shutdown.cancel();
    until("the requeue", || job(&app, waits).status == "queued").await;
    let path = format!("/v1/jobs/{waits}");
    let (status, body) = send_to(app.clone(), reqwest::Method::DELETE, &path, "").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let cancelled = serde_json::from_str::<JobView>(&body).unwrap();
    assert_eq!(cancelled.status, "cancelled");
    assert!(!controller.is_finished(), "the controller had stopped");
    std::fs::write(&release, "").unwrap();
    stop(app.clone(), controller).await;
    assert_eq!(job(&app, waits).status, "cancelled");
    drop(app);

    let app = state(dir.path(), dagger);
    let db = app.database.direct();
    assert_eq!(job(&app, waits).status, "cancelled");
    assert!(db.claim().unwrap().is_none());
    assert!(db.attempts(waits).unwrap().is_empty());
}
