//! A planned restart while an agent runs a job (bp-0jo.44).
use super::*;
use crate::controller::server::run;
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    task::JoinHandle,
    time::timeout,
};

const LIMIT: Duration = Duration::from_secs(5);

/// Opens a request that the controller must finish before it can stop: it has
/// started reading a body that has not arrived.
async fn unfinished_request(address: SocketAddr, token: &str) -> TcpStream {
    let mut stream = TcpStream::connect(address).await.unwrap();
    let head = format!(
        "PUT /v1/capacity HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer {token}\r\n\
         Content-Type: application/json\r\nContent-Length: 2\r\nExpect: 100-continue\r\n\r\n"
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    let mut reply = [0; 12];
    timeout(LIMIT, stream.read_exact(&mut reply))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&reply, b"HTTP/1.1 100");
    stream
}

/// A controller on the database in `dir`: its pull URL, its admin address and
/// token, its stop signal and its task.
async fn start(
    dir: &std::path::Path,
) -> (
    String,
    SocketAddr,
    String,
    CancellationToken,
    JoinHandle<Result<()>>,
) {
    let app = test_state(dir);
    let bound = policy().bind(&app.token, None, None).await.unwrap();
    let url = format!("http://{}", bound.socket.local_addr().unwrap());
    let admin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = admin.local_addr().unwrap();
    let (stop, token) = (app.shutdown.clone(), app.token.clone());
    let controller = tokio::spawn(run(app, admin, Some(bound)));
    (url, address, token, stop, controller)
}

fn client(url: &str, symbol: &str) -> PullClient {
    PullClient::new(url, &symbol.repeat(64)).unwrap()
}

fn ticket(handle: &str) -> LocalTicket {
    LocalTicket {
        handle: handle.repeat(64),
        digest: "2".repeat(64),
        platform: "linux/arm64".into(),
        wait_ms: 60_000,
        egress: None,
    }
}

fn poll(session: &str) -> Poll {
    Poll {
        session: session.repeat(64),
        nonce: "4".repeat(64),
        slot: 1,
        platform: "linux/arm64".into(),
        remote: false,
    }
}

#[tokio::test]
async fn a_completion_and_a_status_request_that_met_no_controller_succeed_with_the_next() {
    let dir = tempfile::tempdir().unwrap();
    let (url, _, _, stop, controller) = start(dir.path()).await;
    let (worker, submitter) = (client(&url, "a"), client(&url, "b"));
    submitter.submit(&ticket("1")).await.unwrap();
    let lease = worker.poll(&poll("3")).await.unwrap().unwrap();
    let completion = Completion {
        lease,
        exit_code: Some(0),
        timing: Timing::default(),
        engine: None,
    };
    stop.cancel();
    timeout(LIMIT, controller).await.unwrap().unwrap().unwrap();
    assert!(worker.complete(&completion).await.is_err());
    assert!(submitter.status(&ticket("1")).await.is_err());

    let (url, _, _, stop, controller) = start(dir.path()).await;
    let (worker, submitter) = (client(&url, "a"), client(&url, "b"));
    assert_eq!(submitter.status(&ticket("1")).await.unwrap(), "running");
    assert!(worker.complete(&completion).await.unwrap());
    assert_eq!(submitter.status(&ticket("1")).await.unwrap(), "succeeded");
    // A reply that was lost: the agent reports again.
    assert!(worker.complete(&completion).await.unwrap());
    stop.cancel();
    timeout(LIMIT, controller).await.unwrap().unwrap().unwrap();
}

#[tokio::test]
async fn a_stopping_controller_still_ends_expired_leases() {
    let dir = tempfile::tempdir().unwrap();
    let app = test_state(dir.path());
    let admin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = admin.local_addr().unwrap();
    let controller = tokio::spawn(run(app.clone(), admin, None));
    let mut request = unfinished_request(address, &app.token).await;
    app.shutdown.cancel();
    timeout(LIMIT, async {
        while app.database.in_flight() > 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the scheduler did not end");

    let db = app.database.direct();
    let id = db.submit_local("pull:studio", &ticket("1"), None).unwrap();
    let expired = || now_ms() - crate::controller::pull::LEASE_MS;
    db.claim_pull("pull:studio", &poll("3"), Admission::open(1), expired)
        .unwrap()
        .unwrap();
    timeout(LIMIT, async {
        while db.job(id).unwrap().unwrap().status != "interrupted" {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the lease did not expire");
    assert!(!controller.is_finished());
    request.write_all(b"{}").await.unwrap();
    timeout(LIMIT, controller).await.unwrap().unwrap().unwrap();
}

#[tokio::test]
async fn a_stopping_controller_leaves_polls_to_its_successor() {
    for placement in [Placement::Local, Placement::Aws] {
        let dir = tempfile::tempdir().unwrap();
        let app = test_state(dir.path());
        app.shutdown.cancel();
        let request = Poll {
            remote: placement == Placement::Aws,
            ..poll("3")
        };
        let identity = Extension(super::stall::identity(placement));
        let answer = super::super::poll(State(app), identity, Json(request)).await;
        let ApiError(status, _) = answer.err().unwrap();
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    }
}

#[tokio::test]
async fn a_lease_is_renewed_while_the_controller_stops_and_by_its_successor() {
    let dir = tempfile::tempdir().unwrap();
    let (url, admin, token, stop, controller) = start(dir.path()).await;
    let (worker, submitter) = (client(&url, "a"), client(&url, "b"));
    submitter.submit(&ticket("1")).await.unwrap();
    let lease = worker.poll(&poll("3")).await.unwrap().unwrap();

    let mut held = unfinished_request(admin, &token).await;
    stop.cancel();
    // Connections made after the stop was requested are still served.
    let (worker, submitter) = (client(&url, "a"), client(&url, "b"));
    assert!(worker.renew(&lease).await.unwrap());
    assert_eq!(
        submitter.status(&ticket("1")).await.unwrap(),
        "running",
        "a submitter sees its job go on"
    );
    submitter.submit(&ticket("5")).await.unwrap();
    // An agent that lost the answer to its poll must not take this one for it.
    for session in ["3", "6"] {
        let error = worker.poll(&poll(session)).await.unwrap_err();
        assert!(crate::controller::pull::unanswered(&error), "{error:#}");
    }
    held.write_all(b"{}").await.unwrap();
    timeout(LIMIT, controller).await.unwrap().unwrap().unwrap();
    assert!(worker.renew(&lease).await.is_err());

    let (url, _, _, stop, controller) = start(dir.path()).await;
    let (worker, submitter) = (client(&url, "a"), client(&url, "b"));
    let recovered = worker.poll(&poll("3")).await.unwrap();
    assert_eq!(recovered.as_ref(), Some(&lease));
    assert!(worker.renew(&lease).await.unwrap());
    // Another agent process cannot take the slot from the running job.
    assert!(worker.poll(&poll("7")).await.unwrap().is_none());
    let completion = Completion {
        lease,
        exit_code: Some(0),
        timing: Timing::default(),
        engine: None,
    };
    assert!(worker.complete(&completion).await.unwrap());
    assert_eq!(submitter.status(&ticket("1")).await.unwrap(), "succeeded");
    let next = worker.poll(&poll("8")).await.unwrap().unwrap();
    assert_eq!(next.ticket, ticket("5"));
    stop.cancel();
    timeout(LIMIT, controller).await.unwrap().unwrap().unwrap();
}
