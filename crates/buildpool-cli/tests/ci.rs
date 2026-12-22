use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
    process::{Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

/// Only ends a test whose command or gateway is stuck; nothing is asserted
/// about how long either takes.
const HANG: Duration = Duration::from_secs(90);

fn cli(url: &str) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_buildpool"));
    cmd.env("BUILDPOOL_CI_SERVER", url)
        .env("BUILDPOOL_CI_TOKEN", "a".repeat(64))
        .arg("ci");
    cmd
}

fn run(id: u64, state: &str) -> Value {
    json!({"repository":"owner/repo","run":id,"revision":"0123456789abcdef0123456789abcdef01234567",
        "status":state,"jobs":[{"job":42,"name":"linux","status":state}]})
}

fn gateway(args: &[&str], replies: Vec<Value>) -> (i32, Vec<Value>, Vec<Value>) {
    let server = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", server.local_addr().unwrap());
    server.set_nonblocking(true).unwrap();
    let exited = Arc::new(AtomicBool::new(false));
    let command_exited = exited.clone();
    let worker = std::thread::spawn(move || {
        let mut requests = Vec::new();
        for reply in replies {
            let waiting = Instant::now();
            let mut socket = loop {
                // Read before accepting, so that a request sent just before
                // the command exited is still found.
                let last = command_exited.load(Ordering::SeqCst);
                match server.accept() {
                    Ok((socket, _)) => break socket,
                    Err(err)
                        if err.kind() == std::io::ErrorKind::WouldBlock
                            && !last
                            && waiting.elapsed() < HANG =>
                    {
                        std::thread::sleep(Duration::from_millis(10))
                    }
                    Err(err) => panic!("CI gateway accept failed: {err}"),
                }
            };
            socket.set_nonblocking(false).unwrap();
            socket.set_read_timeout(Some(HANG)).unwrap();
            let mut input = BufReader::new(&socket);
            let mut size = 0;
            let mut authorized = false;
            let mut path = String::new();
            input.read_line(&mut path).unwrap();
            loop {
                let mut line = String::new();
                input.read_line(&mut line).unwrap();
                assert!(!line.is_empty());
                if line == "\r\n" {
                    break;
                }
                let (field, value) = line.split_once(':').unwrap();
                if field.eq_ignore_ascii_case("content-length") {
                    size = value.trim().parse().unwrap();
                }
                if field.eq_ignore_ascii_case("authorization") {
                    authorized = value.trim() == format!("Bearer {}", "a".repeat(64));
                }
            }
            assert!(authorized);
            let mut body = vec![0; size];
            input.read_exact(&mut body).unwrap();
            let value: Value = serde_json::from_slice(&body).unwrap();
            let endpoint = if value.get("target").is_some() {
                "status"
            } else {
                "action"
            };
            assert_eq!(path, format!("POST /v1/ci/{endpoint} HTTP/1.1\r\n"));
            requests.push(value);
            let response = reply.to_string();
            write!(
                socket,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                response.len(),
                response
            )
            .unwrap();
        }
        requests
    });
    // Its few lines of output fit a pipe, so it can exit before they are read.
    let mut command = cli(&url)
        .args(args)
        .args(["--repo", "owner/repo", "--json"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let started = Instant::now();
    while command.try_wait().unwrap().is_none() {
        if started.elapsed() >= HANG {
            command.kill().unwrap();
            panic!("buildpool ci did not exit");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    exited.store(true, Ordering::SeqCst);
    let output = command.wait_with_output().unwrap();
    let lines = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    (output.status.code().unwrap(), lines, worker.join().unwrap())
}

#[test]
fn watch_pins_pr_and_returns_failure_for_the_original_run() {
    let (code, rows, requests) = gateway(
        &["watch", "--pr", "7"],
        vec![run(3, "running"), run(3, "failed")],
    );
    assert_eq!(code, 1);
    assert_eq!(rows[0]["status"], "running");
    assert_eq!(rows[1]["status"], "failed");
    assert_eq!(requests[0]["target"], json!({"pr":7}));
    assert_eq!(requests[1]["target"], json!({"run":3}));
}

#[test]
fn actions_bind_the_observed_revision_and_reject_wrong_receipts() {
    for (action, receipt, expected) in [
        ("retry", 4, 0),
        ("retry", 3, 125),
        ("cancel", 4, 125),
        ("cancel", 3, 0),
    ] {
        let (code, rows, requests) = gateway(
            &[action, "--run", "3"],
            vec![run(3, "running"), run(receipt, "queued")],
        );
        assert_eq!(code, expected);
        assert_eq!(
            requests[1],
            json!({"repository":"owner/repo","run":3,
            "revision":"0123456789abcdef0123456789abcdef01234567","action":action})
        );
        if code == 0 {
            assert_eq!(rows[0]["run"], receipt);
        } else {
            assert!(rows.is_empty());
        }
    }
}

#[test]
fn ci_rejects_public_endpoints_and_ambiguous_targets() {
    for (url, args, code) in [
        (
            "https://example.invalid",
            vec!["status", "--repo", "owner/repo", "--run", "1"],
            125,
        ),
        (
            "http://127.0.0.1",
            vec!["retry", "--pr", "2", "--run", "3"],
            2,
        ),
    ] {
        let output = cli(url).args(args).output().unwrap();
        assert_eq!(output.status.code(), Some(code));
    }
}
