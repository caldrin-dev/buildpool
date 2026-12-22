// A forward that closes every connection, and a host without a listener.! What a failed job says about the engine it was leased.
use super::{
    tests::{execute, pool},
    *,
};
use crate::{
    ended::engine_fault_of,
    engine::{
        Pool,
        fake::{self, Run, engine, session_api},
    },
};
use std::path::{Path, PathBuf};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

// A forward that closes every connection, and a host without a listener./ Only its own limit ends a probe that gets an answer, however slow the machine.
fn patient(mut pool: Pool) -> Pool {
    pool.start.probe = Duration::from_secs(60);
    pool
}

async fn fault(pool: &Pool, dir: &Path, engine: &str) -> Option<EngineFault> {
    let error = execute(pool, dir, engine, &CancellationToken::new())
        .await
        .err()
        .unwrap();
    engine_fault_of(&error)
}

// A forward that closes every connection, and a host without a listener./ An engine that answers its first `answers` connections and is then gone.
async fn dying(answers: usize) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("tcp://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        for _ in 0..answers {
            let (stream, _) = listener.accept().await.unwrap();
            crate::engine_probe::answer(stream).await;
        }
    });
    url
}

#[tokio::test]
async fn an_engine_that_never_answers_is_reported_with_what_its_host_said() {
    let dir = tempfile::tempdir().unwrap();
    let pool = pool(dir.path(), 1, Duration::from_millis(200));
    // A forward that closes every connection, and a host without a listener. Connecting succeeds, and nothing ever answers.

    let (closing, _) = engine(usize::MAX).await;
    // A forward that closes every connection, and a host without a listener. A name that does not resolve: an instance that never joined, or this
    // A forward that closes every connection, and a host without a listener. agent's own network.
    let unknown = "tcp://buildpool.invalid:1234".to_owned();
    for (url, expected) in [
        (closing, EngineFault::Refused),
        (dying(0).await, EngineFault::Refused),
        (unknown, EngineFault::Unanswered),
    ] {
        assert_eq!(
            fault(&pool, dir.path(), &url).await,
            Some(expected),
            "{url}"
        );
    }
    let held = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let held_url = format!("tcp://{}", held.local_addr().unwrap());
    assert_eq!(
        fault(&pool, dir.path(), &held_url).await,
        Some(EngineFault::Unanswered)
    );
    drop(held);
}

#[tokio::test]
async fn an_agent_without_a_dagger_client_does_not_blame_the_engine() {
    let dir = tempfile::tempdir().unwrap();
    let mut pool = patient(pool(dir.path(), 1, Duration::from_secs(60)));
    pool.dagger = PathBuf::from("/nonexistent/dagger");
    let (url, _) = engine(0).await;
    assert_eq!(fault(&pool, dir.path(), &url).await, None);
}

#[tokio::test]
async fn an_engine_that_dies_before_the_command_is_reported() {
    let dir = tempfile::tempdir().unwrap();
    // A forward that closes every connection, and a host without a listener. While the session opens: the engine answered the probe and is gone.
    let mut opening = patient(pool(dir.path(), 1, Duration::from_secs(60)));
    opening.dagger = PathBuf::from("/usr/bin/false");
    assert_eq!(
        fault(&opening, dir.path(), &dying(1).await).await,
        Some(EngineFault::Refused)
    );
    // A forward that closes every connection, and a host without a listener. While the source syncs. An engine that still answers is not at fault.
    let api = session_api(Run::Fails).await;
    let syncing = patient(pool(dir.path(), api, Duration::from_secs(60)));
    fake::dagger(dir.path(), api, "exit 0");
    assert_eq!(
        fault(&syncing, dir.path(), &dying(1).await).await,
        Some(EngineFault::Refused)
    );
    let (alive, _) = engine(0).await;
    assert_eq!(fault(&syncing, dir.path(), &alive).await, None);
}
