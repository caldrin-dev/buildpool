use super::*;
use crate::{
    Config, ContainerSource, Job, Market, Network, Networks, Outcome, Pool, Provider, RunOptions,
    config::LeasedEgressSettings,
    controller::StorageResult,
    egress::{Egress, Pinned},
    ended::{Unclosed, engine_fault_of, outcome_of, timing_of},
    engine::{
        Placement,
        fake::{self, Run, engine, session_api},
    },
    fleet::Target,
    queue::Ticket,
    slots::Slot,
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use ed25519_dalek::SigningKey;
use std::{
    path::{Path, PathBuf},
    sync::atomic::Ordering,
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

/// A pull agent's pool whose `dagger` records that it ran in `opened`.
fn pool(dir: &Path, port: u16, limit: Duration) -> Pool {
    let dagger = fake::dagger(dir, port, "exit 0");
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
    let api = session_api(Run::Fails).await;
    let mut pool = pool(dir.path(), api, Duration::from_secs(60));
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
async fn a_leased_job_says_when_its_session_did_not_close() {
    // The session closes, fails, or outlasts the time it gets to close.
    for (closing, closed) in [
        ("exit 0", true),
        ("exit 3", false),
        ("exec sleep 60", false),
    ] {
        for cancelled in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let running = CancellationToken::new();
            let api = session_api(if cancelled {
                Run::Endless(running.clone())
            } else {
                Run::Fails
            })
            .await;
            let mut pool = pool(dir.path(), api, Duration::from_secs(60));
            fake::dagger(dir.path(), api, closing);
            pool.start.probe = Duration::from_secs(60);
            let (url, _) = engine(0).await;
            let error = execute(&pool, dir.path(), &url, &running)
                .await
                .err()
                .unwrap();
            assert_eq!(error.is::<Unclosed>(), !closed, "{closing}: {error:#}");
            let outcome = if cancelled {
                Outcome::Cancelled
            } else {
                Outcome::InfrastructureError
            };
            assert_eq!(outcome_of(&error), Some(outcome), "{closing}");
            assert!(timing_of(&error).unwrap().connection_ms.is_some());
        }
    }
}

#[tokio::test]
async fn a_finished_job_keeps_its_result_however_its_session_closes() {
    for exit in [0, 17] {
        for closing in ["exit 0", "exit 3", "exec sleep 60"] {
            let dir = tempfile::tempdir().unwrap();
            let api = session_api(Run::Exits(exit)).await;
            let mut pool = pool(dir.path(), api, Duration::from_secs(60));
            fake::dagger(dir.path(), api, closing);
            pool.start.probe = Duration::from_secs(60);
            pool.limit_closing(Duration::from_millis(100), Duration::from_millis(200));
            let (url, _) = engine(0).await;
            let result = execute(&pool, dir.path(), &url, &CancellationToken::new())
                .await
                .unwrap_or_else(|error| panic!("{exit}, {closing}: {error:#}"));
            assert_eq!(result.command.exit_code, exit, "{closing}");
        }
    }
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
async fn an_engine_is_called_dead_only_after_the_whole_limit_and_a_full_last_probe() {
    let dir = tempfile::tempdir().unwrap();
    let limit = Duration::from_millis(200);
    let mut pool = pool(dir.path(), 1, limit);
    // The next pause ends no earlier than the limit, which is no reason to give
    // up before it. No answer takes as long as the probe may.
    pool.start.pause = limit;
    pool.start.probe = Duration::from_secs(60);
    let (closing, _) = engine(usize::MAX).await;
    let cancel = CancellationToken::new();
    let error = execute(&pool, dir.path(), &closing, &cancel)
        .await
        .err()
        .unwrap();
    assert_eq!(engine_fault_of(&error), Some(EngineFault::Refused));
    let waited = timing_of(&error).unwrap().connection_ms.unwrap();
    assert!(waited >= 200, "{waited}");
    // A last probe cut to the time left would not hear this late refusal.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let late = format!("tcp://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let _refused = listener.accept().await.unwrap();
        sleep(Duration::from_millis(100)).await;
    });
    pool.start.probe_once(Duration::from_secs(60));
    let error = execute(&pool, dir.path(), &late, &cancel)
        .await
        .err()
        .unwrap();
    assert_eq!(engine_fault_of(&error), Some(EngineFault::Refused));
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
async fn a_grant_that_setup_outlasts_is_refused_before_the_job_starts() {
    let dir = tempfile::tempdir().unwrap();
    let signer = Egress::load(crate::egress::tests::fixture(dir.path())).unwrap();
    let api = session_api(Run::Fails).await;
    let mut pool = pool(dir.path(), api, Duration::from_secs(60));
    pool.leased_egress = Some(crate::egress::tests::pinned());
    let mut allowing = job(dir.path());
    allowing.network.run = Network::Allow {
        hosts: vec!["example.com".into()],
    };
    let asked = Duration::from_secs(60);
    let request = crate::egress::request(&allowing.network, asked)
        .unwrap()
        .unwrap();
    // The refused first connection makes this a cold start, so the slow session
    // below may take the rest of the minute.
    let connect = async |timeout: Duration, grant| {
        let (url, _) = engine(1).await;
        let (slot, target) = leased(&url);
        let granted = (timeout, false, Some(grant));
        pool.connect(slot, Some(target), &allowing, "7", 1, granted)
            .await
    };
    let grant = signer.grant(&request, 7).unwrap();
    let ready = connect(asked, &grant).await.unwrap();
    assert!(ready.session.is_some());

    // The setup time that the grant leaves for this timeout ends after three
    // seconds, and the session opens only later. On a machine so slow that they
    // pass before the session is asked for, an earlier check refuses the same.
    let left = 3;
    let dagger = dir.path().join("dagger");
    let script = std::fs::read_to_string(&dagger).unwrap();
    let grant = signer.grant(&request, 7).unwrap();
    let over = crate::egress_token::unix_now().unwrap().as_secs() + left + 1;
    let wait = format!("#!/bin/sh\nwhile [ \"$(date +%s)\" -le {over} ]; do sleep 0.1; done\n");
    std::fs::write(&dagger, script.replacen("#!/bin/sh\n", &wait, 1)).unwrap();
    let timeout = asked + LEASED_SETUP - Duration::from_secs(left);
    let error = connect(timeout, &grant).await.err().unwrap();
    assert!(
        format!("{error:#}").contains("would lapse before this job's timeout"),
        "{error:#}"
    );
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
