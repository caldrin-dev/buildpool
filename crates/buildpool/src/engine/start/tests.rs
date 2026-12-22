use super::*;
use crate::{
    Config, ContainerSource, Job, Market, Network, Networks, Outcome, Pool, Provider, RunOptions,
    config::LeasedEgressSettings,
    controller::StorageResult,
    egress::{Egress, Pinned},
    ended::{outcome_of, timing_of},
    engine::Placement,
    engine_probe::answer,
    fleet::Target,
    queue::Ticket,
    slots::Slot,
};
use axum::{Json, Router, routing::post};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use ed25519_dalek::SigningKey;
use serde_json::{Value, json};
use std::{
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

const CONFIG: &str = "default_platform = 'linux/amd64'
[[workers]]
name = 'aws'
provider = 'aws'
platform = 'linux/amd64'
slots = 1
engine = 'tailscale://tail.ts.net:1234'";

/// An engine behind a forward that accepts every connection. It drops the
/// first `refusals` and answers later ones. Returns its URL and the number of
/// connections so far.
async fn engine(refusals: usize) -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("tcp://{}", listener.local_addr().unwrap());
    let connections = Arc::new(AtomicUsize::new(0));
    let seen = connections.clone();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            if seen.fetch_add(1, Ordering::SeqCst) >= refusals {
                tokio::spawn(answer(stream));
            }
        }
    });
    (url, connections)
}

/// A Dagger session API whose isolation probe finds every route rejected.
async fn session_api() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let reply = |Json(body): Json<Value>| async move {
        let data = if body["query"] == "{ defaultPlatform }" {
            json!({"defaultPlatform": "linux/amd64"})
        } else {
            let stdout = "internet=rejected\nengine=rejected\nssh=rejected\n\
                          metadata=rejected\ndns=rejected\n";
            let exec = json!({"id": "x", "exitCode": 0, "stdout": stdout, "stderr": ""});
            json!({"container": {"from": {"withEnvVariable": {"withExec": exec}}}})
        };
        Json(json!({ "data": data }))
    };
    let app = Router::new().route("/query", post(reply));
    tokio::spawn(async move { axum::serve(listener, app).await });
    port
}

/// A pull agent's pool whose `dagger` records that it ran in `opened`.
fn pool(dir: &Path, port: u16, limit: Duration) -> Pool {
    let dagger = dir.join("dagger");
    let opened = dir.join("opened");
    std::fs::write(
        &dagger,
        format!(
            "#!/bin/sh\n: >'{}'\necho '{{\"port\":{port},\"session_token\":\"t\"}}'\nread -r _\n",
            opened.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&dagger, std::fs::Permissions::from_mode(0o700)).unwrap();
    let mut pool = Pool::new(Config::parse(CONFIG).unwrap(), dir, dagger).unwrap();
    pool.start = Start::quick(limit);
    pool
}

fn leased(engine: &str) -> (Slot, Target) {
    let worker = Worker {
        name: "ec2-i-0123456789abcdef0".into(),
        provider: Provider::Aws,
        platform: "linux/amd64".into(),
        slots: 1.try_into().unwrap(),
        engine: Some(engine.into()),
    };
    let target = Target {
        id: "i-0123456789abcdef0".into(),
        market: Market::OnDemand,
        port: 1234,
        slot_resources: None,
        capacity_requested_ms: None,
        fallback_after_seconds: None,
        fleet: None,
    };
    (Slot::remote(worker, 1), target)
}

fn job(source: &Path) -> Job {
    Job {
        source: source.into(),
        container: ContainerSource::Image("alpine".into()),
        argv: vec!["true".into()],
        env: Default::default(),
        exclude: vec![],
        caches: Default::default(),
        output: None,
        fresh: false,
        network: Networks {
            run: Network::None {},
            build: Network::None {},
        },
    }
}

async fn execute(
    pool: &Pool,
    dir: &Path,
    engine: &str,
    cancel: &CancellationToken,
) -> Result<StorageResult> {
    let (slot, target) = leased(engine);
    let options = RunOptions::default();
    let ticket = Ticket::reserved(7, pool.request(&options), dir.join("logs"));
    let placement = Placement::Remote {
        slot,
        worktree: PathBuf::from(dir),
        target,
        egress: None,
    };
    pool.execute_ticket(job(dir), options, &ticket, cancel, placement)
        .await
}

#[tokio::test]
async fn a_leased_job_opens_its_session_once_the_engine_answers() {
    let dir = tempfile::tempdir().unwrap();
    let mut pool = pool(dir.path(), session_api().await, Duration::from_secs(60));
    // A loaded machine must not time out the probe that gets an answer: the
    // count below is exact.
    pool.start.probe = Duration::from_secs(60);
    let (url, connections) = engine(3).await;
    let (slot, target) = leased(&url);
    let ready = pool
        .connect(
            slot,
            Some(target),
            &job(dir.path()),
            "7",
            1,
            (Duration::from_secs(60), false, None),
        )
        .await
        .unwrap();
    assert!(ready.session.is_some());
    // Three refusals and the answer. The session came only after them.
    assert_eq!(connections.load(Ordering::SeqCst), 4);
    // The wait, at least three pauses, counts as connection time.
    assert!(ready.connection_ms >= 30, "{}", ready.connection_ms);
}

#[tokio::test]
async fn an_engine_that_never_answers_fails_at_the_setup_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let limit = Duration::from_millis(200);
    let pool = pool(dir.path(), 1, limit);
    // Never accepted: connecting succeeds and nothing ever answers.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let silent = format!("tcp://{}", listener.local_addr().unwrap());
    let (closing, _) = engine(usize::MAX).await;
    for url in [silent, closing] {
        let error = execute(&pool, dir.path(), &url, &CancellationToken::new())
            .await
            .err()
            .unwrap();
        assert_eq!(outcome_of(&error), Some(Outcome::InfrastructureError));
        let message = format!("{error:#}");
        assert!(message.contains("did not start within 200ms"), "{message}");
        assert!(message.contains("ec2-i-0123456789abcdef0"), "{message}");
        let waited = timing_of(&error).unwrap().connection_ms.unwrap();
        assert!(waited >= 100, "{waited}");
        assert!(!dir.path().join("opened").exists(), "no session was opened");
    }
}

#[tokio::test]
async fn cancelling_ends_the_wait_for_an_engine() {
    let dir = tempfile::tempdir().unwrap();
    let pool = pool(dir.path(), 1, Duration::from_secs(600));
    let (url, connections) = engine(usize::MAX).await;
    let cancel = CancellationToken::new();
    let stop = async {
        while connections.load(Ordering::SeqCst) < 2 {
            sleep(Duration::from_millis(5)).await;
        }
        cancel.cancel();
    };
    let run = execute(&pool, dir.path(), &url, &cancel);
    let (result, ()) =
        tokio::time::timeout(Duration::from_secs(30), async { tokio::join!(run, stop) })
            .await
            .expect("the wait outlived its cancellation");
    let error = result.err().unwrap();
    assert_eq!(outcome_of(&error), Some(Outcome::Cancelled));
    assert!(timing_of(&error).unwrap().connection_ms.is_some());
}

#[tokio::test]
async fn a_job_cancelled_before_connecting_reports_no_connection_time() {
    let dir = tempfile::tempdir().unwrap();
    let pool = pool(dir.path(), 1, Duration::from_secs(600));
    let (url, connections) = engine(usize::MAX).await;
    let cancel = CancellationToken::new();
    cancel.cancel();
    let error = execute(&pool, dir.path(), &url, &cancel)
        .await
        .err()
        .unwrap();
    assert_eq!(outcome_of(&error), Some(Outcome::Cancelled));
    assert_eq!(timing_of(&error).unwrap().connection_ms, None);
    assert_eq!(connections.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_grant_the_agent_cannot_accept_is_refused_before_the_wait() {
    let dir = tempfile::tempdir().unwrap();
    let signer = Egress::load(crate::egress::tests::fixture(dir.path())).unwrap();
    let mut pool = pool(dir.path(), 1, Duration::from_secs(600));
    let (url, connections) = engine(usize::MAX).await;
    let mut allowing = job(dir.path());
    allowing.network.run = Network::Allow {
        hosts: vec!["example.com".into()],
    };
    let timeout = Duration::from_secs(60);
    let request = crate::egress::request(&allowing.network, timeout)
        .unwrap()
        .unwrap();
    let grant = signer.grant(&request, 7).unwrap();
    let other_key = Pinned::load(&LeasedEgressSettings {
        public_key: STANDARD.encode(SigningKey::from_bytes(&[8; 32]).verifying_key().as_bytes()),
        proxy: "http://10.87.0.1:3128".into(),
    })
    .unwrap();
    for (pinned, refusal) in [
        (None, "no [leased_egress] public_key"),
        (Some(other_key), "egress key is not the [leased_egress]"),
    ] {
        pool.leased_egress = pinned;
        let (slot, target) = leased(&url);
        let connect = pool.connect(
            slot,
            Some(target),
            &allowing,
            "7",
            1,
            (timeout, false, Some(&grant)),
        );
        let error = tokio::time::timeout(Duration::from_secs(30), connect)
            .await
            .expect("refused only after the wait for the engine")
            .err()
            .unwrap();
        assert!(format!("{error:#}").contains(refusal), "{error:#}");
        assert_eq!(connections.load(Ordering::SeqCst), 0);
    }
}
