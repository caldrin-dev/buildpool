//! A stalled database must not stall the async runtime.
use super::*;
use std::sync::{TryLockError, mpsc};

/// Turns a hang into a failure. No test here is about speed, and a busy machine may take many
/// seconds to schedule a few requests.
pub(in crate::controller::server) const LIMIT: Duration = Duration::from_secs(30);

/// How long a test may hold the database. It is longer than three waits of [`LIMIT`] one after
/// the other, so a step that waits for the database fails as such, and not because the database
/// was let go.
const HOLD: Duration = Duration::from_secs(120);

/// Hold the connection as a slow statement would. Sending on the returned channel lets go, and
/// fails if the lock was already given up because nothing got through in time.
pub(in crate::controller::server) fn hold_database(state: &App) -> mpsc::Sender<()> {
    let database = state.database.direct().clone();
    let (held, holding) = mpsc::channel();
    let (release, released) = mpsc::channel();
    std::thread::spawn(move || {
        database.read(|_| {
            held.send(())?;
            Ok(released.recv_timeout(HOLD)?)
        })
    });
    holding.recv().unwrap();
    release
}

pub(in crate::controller::server) async fn wait_for_work(state: &App, count: usize) {
    tokio::time::timeout(LIMIT, async {
        while state.database.in_flight() < count {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("database work did not reach the blocking threads");
}

/// Waits until a change of the capacity holds the limit. While the database is held, the
/// background work does not get as far as the limit, so nothing else keeps it.
async fn wait_for_capacity_change(state: &App) {
    tokio::time::timeout(LIMIT, async {
        while !matches!(
            state.max_in_flight.try_lock(),
            Err(TryLockError::WouldBlock)
        ) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the capacity change did not reach the blocking threads");
}

pub(in crate::controller::server) async fn wait_for_idle(state: &App) {
    tokio::time::timeout(LIMIT, async {
        while state.database.in_flight() > 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("database work did not end");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_held_database_lock_does_not_stall_a_route_that_needs_no_database() {
    let dir = tempfile::tempdir().unwrap();
    let state = test_state(dir.path());
    // One server and client, ready before the lock is held: building a client blocks its thread
    // for long enough on a busy machine to look like the stall this test is about.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = router(state.clone());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let send = |method: reqwest::Method, path: &str, token: &str| {
        let request = client
            .request(method, format!("http://{address}{path}"))
            .bearer_auth(token)
            .header("content-type", "application/json")
            .body(r#"{"max_in_flight":2}"#);
        async move { request.send().await.unwrap().status() }
    };
    let release = hold_database(&state);

    let background = tokio::spawn(background(state.clone()));
    let change = tokio::spawn(send(reqwest::Method::PUT, "/v1/capacity", TOKEN));
    // Reading the capacity waits only for a change of it that waits for the database. Sent
    // together with the change, the read may come first and end at once.
    wait_for_capacity_change(&state).await;
    let reads = [
        ("/v1/capacity", TOKEN),
        ("/v1/config", TOKEN),
        ("/v1/jobs", TOKEN),
        ("/v1/jobs/1", TOKEN),
        ("/v1/stats", TOKEN),
        ("/v1/maintenance", MAINTENANCE_TOKEN),
    ]
    .map(|(path, token)| tokio::spawn(send(reqwest::Method::GET, path, token)));
    // The background work and the change are the other two.
    wait_for_work(&state, 2 + reads.len()).await;

    let answer = send(reqwest::Method::GET, "/v1/submissions", TOKEN);
    let status = tokio::time::timeout(LIMIT, answer)
        .await
        .expect("a stalled database stalled the runtime");
    assert_eq!(status, StatusCode::OK);
    release
        .send(())
        .expect("the database lock was released before the route answered");

    for request in [change].into_iter().chain(reads) {
        let status = request.await.unwrap();
        assert!(status.is_success() || status == StatusCode::NOT_FOUND);
    }
    state.shutdown.cancel();
    background.await.unwrap().unwrap();
    server.abort();
}

#[tokio::test]
async fn a_cancel_whose_client_disconnects_still_stops_the_running_job() {
    let dir = tempfile::tempdir().unwrap();
    let state = test_state(dir.path());
    std::fs::create_dir(dir.path().join("source")).unwrap();
    let submission = serde_json::json!({
        "job": {
            "source": dir.path().join("source"),
            "container": {"kind":"image", "value":"alpine"},
            "argv": ["true"], "env": {}, "exclude": [], "caches": {},
            "output": null, "fresh": false,
            "network": {"run":{"kind":"none"}, "build":{"kind":"none"}}
        }
    })
    .to_string();
    let (status, body) = send_to(
        state.clone(),
        reqwest::Method::POST,
        "/v1/jobs",
        &submission,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let claim = state.database.direct().claim().unwrap().unwrap();
    let running = CancellationToken::new();
    state
        .active
        .lock()
        .unwrap()
        .insert(claim.id, running.clone());

    let release = hold_database(&state);
    let request = tokio::spawn(cancel(State(state.clone()), Path(claim.id)));
    wait_for_work(&state, 1).await;
    request.abort();
    assert!(request.await.is_err());
    release.send(()).unwrap();
    state.database.finish().await;

    let job = state.database.direct().job(claim.id).unwrap().unwrap();
    assert_eq!(job.status, "cancelling");
    assert!(running.is_cancelled());
}
