mod common;

use serde_json::{Value, json};
use std::{process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    process::Command,
};

#[tokio::test]
async fn bare_upgrade_displays_an_eligible_candidate_without_mutating_noninteractive_runs() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let candidates = json!({
        "environment": "test",
        "generation": 8,
        "mode": "confirm",
        "candidates": [{
            "candidate_id": "candidate-2",
            "version": "v0.7.2",
            "state": "eligible",
            "reason": null,
        }],
    });
    let coordinator = async {
        let (socket, _) = listener.accept().await.unwrap();
        let mut socket = BufReader::new(socket);
        let mut line = String::new();
        socket.read_line(&mut line).await.unwrap();
        assert_eq!(
            line,
            "GET /v1/upgrades/candidates?environment=test HTTP/1.1\r\n",
        );
        loop {
            line.clear();
            let length = socket.read_line(&mut line).await.unwrap();
            if length == 0 || line == "\r\n" {
                break;
            }
        }
        let body = candidates.to_string();
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len(),
        );
        socket
            .get_mut()
            .write_all(response.as_bytes())
            .await
            .unwrap();
        drop(listener);
    };
    let mut command = Command::from(common::buildpool());
    command
        .args(["upgrade", "--url", &origin, "--environment", "test"])
        .env("BUILDPOOL_UPGRADE_TOKEN", "test-upgrade-bearer")
        .stdin(Stdio::null())
        .kill_on_drop(true);
    // The coordinator answers one request. A command that exits without it, or
    // that sends another, fails here however long the process takes to start.
    // The limit only ends a command that neither exits nor asks.
    let response = tokio::time::timeout(Duration::from_secs(90), async {
        let mut upgrade = std::pin::pin!(command.output());
        tokio::select! {
            biased;
            () = coordinator => {}
            early = &mut upgrade => panic!("exited before it was answered: {early:?}"),
        }
        upgrade.await.unwrap()
    })
    .await
    .expect("upgrade neither exited nor finished its request");
    assert!(response.status.success(), "{:?}", response.stderr);
    assert_eq!(
        serde_json::from_slice::<Value>(&response.stdout).unwrap(),
        candidates,
    );
}
