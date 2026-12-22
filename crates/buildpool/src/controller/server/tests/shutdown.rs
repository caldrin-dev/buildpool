//! Stopping the controller while its database is busy.
use super::*;
use std::sync::mpsc;

const LIMIT: Duration = Duration::from_secs(5);

async fn start(state: &App) -> tokio::task::JoinHandle<Result<()>> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let controller = tokio::spawn(run(state.clone(), listener, None));
    tokio::time::timeout(LIMIT, async {
        while state.database.in_flight() == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the scheduler did not start");
    controller
}

#[tokio::test]
async fn shutdown_waits_for_database_work_whose_client_has_gone() {
    let dir = tempfile::tempdir().unwrap();
    let state = test_state(dir.path());
    let mut controller = start(&state).await;

    let (started, running) = tokio::sync::oneshot::channel();
    let (release, released) = mpsc::channel::<()>();
    let client = tokio::spawn({
        let state = state.clone();
        async move {
            state
                .database
                .run(move |db| {
                    started.send(()).unwrap();
                    released.recv_timeout(Duration::from_secs(10))?;
                    db.set_max_in_flight(NonZeroUsize::new(7).unwrap())
                })
                .await
        }
    });
    tokio::time::timeout(LIMIT, running).await.unwrap().unwrap();
    client.abort();
    assert!(client.await.unwrap_err().is_cancelled());

    state.shutdown.cancel();
    assert!(
        tokio::time::timeout(Duration::from_millis(500), &mut controller)
            .await
            .is_err(),
        "the controller stopped while a database change was in flight"
    );
    release.send(()).unwrap();
    tokio::time::timeout(LIMIT, controller)
        .await
        .expect("the controller did not stop once its database work had ended")
        .unwrap()
        .unwrap();
    let saved = state.database.direct().max_in_flight().unwrap();
    assert_eq!(saved, NonZeroUsize::new(7));
}

#[tokio::test]
async fn dropping_the_controller_stops_its_background_work() {
    let dir = tempfile::tempdir().unwrap();
    let state = test_state(dir.path());
    let controller = start(&state).await;

    controller.abort();
    assert!(controller.await.unwrap_err().is_cancelled());
    let stopped = tokio::time::timeout(LIMIT, state.database.finish()).await;
    // A leaked scheduler would otherwise keep the test runtime from shutting down.
    state.shutdown.cancel();
    stopped.expect("the scheduler outlived the controller");
}
