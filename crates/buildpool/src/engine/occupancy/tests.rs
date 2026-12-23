use super::*;
use crate::{
    Config, Outcome, Pool, SlotResources,
    controller::StorageResult,
    ended::{engine_fault_of, outcome_of, timing_of},
    engine::{
        fake::{
            self, CLIENTS, Run, Sessions,
            leased::{CONFIG, execute, leased},
        },
        start::Start,
    },
};
use std::path::Path;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;

mod scheduled;

const MINUTE: Duration = Duration::from_secs(60);

/// Runs a job on slot 1, which has an engine of its own unless it is `shared`.
/// That engine lists `sessions`, as [`fake::slot_api`] says. Returns what came
/// of the job and every query the engine got, once the job's own session has
/// closed in order.
async fn run(
    limit: Duration,
    shared: bool,
    cancel: &CancellationToken,
    sessions: impl Fn(usize) -> Sessions + Clone + Send + Sync + 'static,
) -> (Result<StorageResult>, Vec<String>) {
    let dir = tempfile::tempdir().unwrap();
    let (port, queries) = fake::slot_api(1, Run::Exits(17), sessions).await;
    let dagger = fake::dagger(dir.path(), port, "exit 0");
    let mut pool = Pool::new(Config::parse(CONFIG).unwrap(), dir.path(), dagger).unwrap();
    pool.start = Start::quick(MINUTE);
    pool.occupancy = Occupancy::quick(limit);
    let (url, _) = fake::engine(0).await;
    let (slot, mut target) = leased(&url);
    target.slot_resources = (!shared).then(|| SlotResources {
        cpus: 2.try_into().unwrap(),
        memory_mib: 4096.try_into().unwrap(),
    });
    let result = timeout_at(
        Instant::now() + MINUTE,
        execute(&pool, dir.path(), (slot, target), cancel),
    )
    .await
    .expect("the job did not end");
    until("the session to close", || closed(dir.path())).await;
    let queries = queries.lock().unwrap().clone();
    (result, queries)
}

/// Whether a session of the [`fake::dagger`] in `dir` closed in order.
fn closed(dir: &Path) -> bool {
    dir.join("closed").exists()
}

/// Waits for `what` in real time, as the clock of Tokio may be moved.
async fn until(what: &str, reached: impl Fn() -> bool) {
    let started = std::time::Instant::now();
    while !reached() {
        assert!(started.elapsed() < MINUTE, "waited in vain for {what}");
        sleep(Duration::from_millis(5)).await;
    }
}

fn asked(queries: &[String]) -> usize {
    queries.iter().filter(|query| *query == CLIENTS).count()
}

/// The place of the first query that starts a container.
fn started(queries: &[String]) -> Option<usize> {
    queries.iter().position(|query| query.contains("withExec"))
}

#[tokio::test]
async fn a_job_starts_at_once_when_its_session_is_the_only_one() {
    let only = |_| Sessions::Listed(1);
    let (result, queries) = run(MINUTE, false, &CancellationToken::new(), only).await;
    assert_eq!(result.unwrap().command.exit_code, 17);
    assert_eq!(asked(&queries), 1);
}

#[tokio::test]
async fn a_job_starts_nothing_until_the_earlier_session_is_gone() {
    let sessions = |asked| Sessions::Listed(if asked < 3 { 2 } else { 1 });
    let (result, queries) = run(MINUTE, false, &CancellationToken::new(), sessions).await;
    let command = result.unwrap().command;
    assert_eq!(command.exit_code, 17);
    assert_eq!(asked(&queries), 4);
    let started = started(&queries).unwrap();
    assert_eq!(asked(&queries[..started]), 4, "{queries:?}");
    // The three pauses of 10 ms count as connecting, besides the other steps.
    let timing = command.timing;
    let steps = timing.dagger_session_ms.unwrap() + timing.network_checks_ms.unwrap();
    assert!(timing.connection_ms.unwrap() >= steps + 30, "{timing:?}");
    assert!(timing.queue_ms >= timing.connection_ms.unwrap());
}

#[tokio::test]
async fn a_job_that_cannot_have_its_slot_alone_fails_without_starting() {
    // The engine has to answer within this limit, also on a loaded machine.
    let occupied = Duration::from_secs(2);
    let silent = Duration::from_millis(200);
    // Only a listed session says that the next job would wait in vain too.
    for (limit, sessions, reason, fault) in [
        (
            occupied,
            Sessions::Listed(2),
            "still has an earlier session after 2s",
            Some(EngineFault::Occupied),
        ),
        (
            MINUTE,
            Sessions::Fails,
            "Dagger query failed: engine error",
            None,
        ),
        (
            MINUTE,
            Sessions::Listed(0),
            "does not list this job's own session",
            None,
        ),
        (
            silent,
            Sessions::Silent,
            "did not list its sessions within 200ms",
            None,
        ),
    ] {
        let cancel = CancellationToken::new();
        let (result, queries) = run(limit, false, &cancel, move |_| sessions).await;
        let Err(error) = result else {
            panic!("the job ran although it should fail with '{reason}'");
        };
        assert_eq!(outcome_of(&error), Some(Outcome::InfrastructureError));
        assert!(timing_of(&error).unwrap().connection_ms.is_some());
        assert_eq!(engine_fault_of(&error), fault, "{reason}");
        let error = format!("{error:#}");
        assert!(error.contains(reason), "{error}");
        assert!(
            error.contains("slot 1 of ec2-i-0123456789abcdef0"),
            "{error}"
        );
        assert_eq!(started(&queries), None, "{reason}");
    }
}

#[tokio::test]
async fn cancelling_ends_the_wait_for_an_earlier_session() {
    let cancel = CancellationToken::new();
    let stop = cancel.clone();
    let sessions = move |asked| {
        if asked == 2 {
            stop.cancel();
        }
        Sessions::Listed(2)
    };
    let (result, queries) = run(10 * MINUTE, false, &cancel, sessions).await;
    let error = result.err().unwrap();
    assert_eq!(outcome_of(&error), Some(Outcome::Cancelled));
    assert_eq!(started(&queries), None);
}

#[tokio::test]
async fn an_engine_that_slots_share_is_not_asked() {
    let two = |_| Sessions::Listed(2);
    let (result, queries) = run(MINUTE, true, &CancellationToken::new(), two).await;
    assert_eq!(result.unwrap().command.exit_code, 17);
    assert_eq!(asked(&queries), 0);
}
