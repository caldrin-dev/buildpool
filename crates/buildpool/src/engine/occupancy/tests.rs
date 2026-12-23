use super::*;
use crate::{
    Config, Outcome, Pool, SlotResources,
    controller::StorageResult,
    ended::{outcome_of, timing_of},
    engine::{
        fake::{
            self, CLIENTS, Run,
            leased::{CONFIG, execute, leased},
        },
        start::Start,
    },
};
use tokio_util::sync::CancellationToken;

const MINUTE: Duration = Duration::from_secs(60);

/// Runs a job on slot 1, which has an engine of its own unless it is `shared`.
/// That engine lists `sessions`, as [`fake::slot_api`] says. Returns what came
/// of the job and every query the engine got.
async fn run(
    limit: Duration,
    shared: bool,
    cancel: &CancellationToken,
    sessions: impl Fn(usize) -> Option<usize> + Clone + Send + Sync + 'static,
) -> (Result<StorageResult>, Vec<String>) {
    let dir = tempfile::tempdir().unwrap();
    let (port, queries) = fake::slot_api(Run::Exits(17), sessions).await;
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
    let queries = queries.lock().unwrap().clone();
    (result, queries)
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
    let (result, queries) = run(MINUTE, false, &CancellationToken::new(), |_| Some(1)).await;
    assert_eq!(result.unwrap().command.exit_code, 17);
    assert_eq!(asked(&queries), 1);
}

#[tokio::test]
async fn a_job_starts_nothing_until_the_earlier_session_is_gone() {
    let sessions = |asked| Some(if asked < 3 { 2 } else { 1 });
    let (result, queries) = run(MINUTE, false, &CancellationToken::new(), sessions).await;
    assert_eq!(result.unwrap().command.exit_code, 17);
    assert_eq!(asked(&queries), 4);
    let started = started(&queries).unwrap();
    assert_eq!(asked(&queries[..started]), 4, "{queries:?}");
}

#[tokio::test]
async fn a_job_that_cannot_have_its_slot_alone_fails_without_starting() {
    let short = Duration::from_millis(200);
    for (limit, sessions, reason) in [
        (short, Some(2), "still has an earlier session after 200ms"),
        (MINUTE, None, "Dagger query failed: engine error"),
        (MINUTE, Some(0), "does not list this job's own session"),
        (Duration::ZERO, Some(1), "did not list its sessions"),
    ] {
        let cancel = CancellationToken::new();
        let (result, queries) = run(limit, false, &cancel, move |_| sessions).await;
        let error = result.err().unwrap();
        assert_eq!(outcome_of(&error), Some(Outcome::InfrastructureError));
        assert!(timing_of(&error).unwrap().connection_ms.is_some());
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
        Some(2)
    };
    let (result, queries) = run(10 * MINUTE, false, &cancel, sessions).await;
    let error = result.err().unwrap();
    assert_eq!(outcome_of(&error), Some(Outcome::Cancelled));
    assert_eq!(started(&queries), None);
}

#[tokio::test]
async fn an_engine_that_slots_share_is_not_asked() {
    let (result, queries) = run(MINUTE, true, &CancellationToken::new(), |_| Some(2)).await;
    assert_eq!(result.unwrap().command.exit_code, 17);
    assert_eq!(asked(&queries), 0);
}
