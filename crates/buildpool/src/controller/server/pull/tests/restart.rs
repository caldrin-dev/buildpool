//! A planned restart while an agent runs a job (bp-0jo.44).
use super::*;
use crate::controller::server::run;
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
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

#[tokio::test]
async fn a_lease_is_renewed_while_the_controller_stops_and_by_its_successor() {
    let dir = tempfile::tempdir().unwrap();
    let start = async || {
        let app = test_state(dir.path());
        let bound = policy().bind(&app.token, None, None).await.unwrap();
        let url = format!("http://{}", bound.socket.local_addr().unwrap());
        let admin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = admin.local_addr().unwrap();
        let (stop, token) = (app.shutdown.clone(), app.token.clone());
        let controller = tokio::spawn(run(app, admin, Some(bound)));
        (url, address, token, stop, controller)
    };
    let client = |url: &str, symbol: &str| PullClient::new(url, &symbol.repeat(64)).unwrap();

    let (url, admin, token, stop, controller) = start().await;
    let (worker, submitter) = (client(&url, "a"), client(&url, "b"));
    let ticket = |handle: &str| LocalTicket {
        handle: handle.repeat(64),
        digest: "2".repeat(64),
        platform: "linux/arm64".into(),
        wait_ms: 60_000,
        egress: None,
    };
    let poll = |session: &str| Poll {
        session: session.repeat(64),
        nonce: "4".repeat(64),
        slot: 1,
        platform: "linux/arm64".into(),
        remote: false,
    };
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
    assert!(worker.poll(&poll("6")).await.unwrap().is_none());
    held.write_all(b"{}").await.unwrap();
    timeout(LIMIT, controller).await.unwrap().unwrap().unwrap();
    assert!(worker.renew(&lease).await.is_err());

    let (url, _, _, stop, controller) = start().await;
    let (worker, submitter) = (client(&url, "a"), client(&url, "b"));
    assert!(worker.renew(&lease).await.unwrap());
    // Another agent process cannot take the slot from the running job.
    assert!(worker.poll(&poll("7")).await.unwrap().is_none());
    let completion = Completion {
        lease,
        exit_code: Some(0),
        timing: Timing::default(),
    };
    assert!(worker.complete(&completion).await.unwrap());
    assert_eq!(submitter.status(&ticket("1")).await.unwrap(), "succeeded");
    let next = worker.poll(&poll("8")).await.unwrap().unwrap();
    assert_eq!(next.ticket, ticket("5"));
    stop.cancel();
    timeout(LIMIT, controller).await.unwrap().unwrap().unwrap();
}
