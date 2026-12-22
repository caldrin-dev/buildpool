//! Stopping the controller while its database is busy.
use super::*;
use std::sync::mpsc;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

const LIMIT: Duration = Duration::from_secs(5);

async fn start(state: &App, agents: Option<pull::Bound>) -> tokio::task::JoinHandle<Result<()>> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let controller = tokio::spawn(run(state.clone(), listener, agents));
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
    let mut controller = start(&state, None).await;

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
    let listener: PullListener = serde_json::from_value(serde_json::json!({
        "listen": "127.0.0.1:0",
        "workers": [{
            "name": "studio", "platform": "linux/arm64", "slots": 1,
            "worker_sha256": "a".repeat(64), "submit_sha256": "b".repeat(64),
        }],
    }))
    .unwrap();
    let bound = listener.bind(&state.token, None, None).await.unwrap();
    let agents = bound.socket.local_addr().unwrap();
    let controller = start(&state, Some(bound)).await;
    let mut agent = idle_connection(agents).await;

    controller.abort();
    assert!(controller.await.unwrap_err().is_cancelled());
    let stopped = tokio::time::timeout(LIMIT, state.database.finish()).await;
    // A leaked scheduler would otherwise keep the test runtime from shutting down.
    state.shutdown.cancel();
    stopped.expect("the scheduler outlived the controller");

    let closed = tokio::time::timeout(LIMIT, agent.read(&mut [0])).await;
    assert_eq!(
        closed.expect("an agent's connection stayed open").unwrap(),
        0
    );
    let path = dir.path().canonicalize().unwrap().join("controller.sqlite");
    drop(state);
    tokio::time::timeout(LIMIT, async {
        while Database::open(&path, CONFIG).is_err() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the dropped controller kept its database");
}

/// Opens a connection that has had one answer and is kept alive for more.
async fn idle_connection(address: std::net::SocketAddr) -> TcpStream {
    let mut stream = TcpStream::connect(address).await.unwrap();
    let request =
        format!("POST /v1/worker/poll HTTP/1.1\r\nHost: {address}\r\nContent-Length: 0\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut reply = Vec::new();
    tokio::time::timeout(LIMIT, async {
        // The controller answers with a short JSON object, which ends the reply.
        while !reply.ends_with(b"}") {
            assert_ne!(stream.read_buf(&mut reply).await.unwrap(), 0);
        }
    })
    .await
    .expect("the controller did not answer");
    assert!(reply.starts_with(b"HTTP/1.1 401"));
    stream
}
