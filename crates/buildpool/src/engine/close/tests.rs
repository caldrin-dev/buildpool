use super::*;
use crate::{
    Config, ContainerSource, Job, Network, Networks, Pool, RunOptions,
    engine::{
        Placement,
        fake::{self, Run},
    },
    queue::Ticket,
};
use std::future::pending;
use tokio::time::Instant;

#[tokio::test]
async fn a_local_slot_stays_closed_after_a_result_whose_session_did_not_close() {
    for (closing, closed) in [("exit 0", true), ("exit 3", false)] {
        let dir = tempfile::tempdir().unwrap();
        let api = fake::session_api(Run::Exits(17)).await;
        let config = Config::parse(
            "default_platform = 'linux/amd64'
            [[workers]]
            name = 'engine'
            provider = 'mac'
            platform = 'linux/amd64'
            engine = 'tcp://127.0.0.1:1234'
            slots = 1",
        )
        .unwrap();
        let dagger = fake::dagger(dir.path(), api, closing);
        let pool = Pool::new(config, dir.path(), dagger).unwrap();
        let reserve = || pool.reserve_local(&pool.workers()[0], 1);
        let options = RunOptions::default();
        let ticket = Ticket::reserved(7, pool.request(&options), dir.path().join("logs"));
        let placement = Placement::Local {
            slot: reserve().unwrap().unwrap(),
            worktree: dir.path().into(),
        };
        let job = Job {
            source: dir.path().into(),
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
        };
        let result = pool
            .execute_ticket(job, options, &ticket, &CancellationToken::new(), placement)
            .await
            .unwrap_or_else(|error| panic!("{closing}: {error:#}"));
        assert_eq!(result.command.exit_code, 17, "{closing}");
        assert_eq!(reserve().is_ok_and(|slot| slot.is_some()), closed);
        assert_eq!(dir.path().join("engine.1.unclean").exists(), !closed);
    }
}

const SECOND: Duration = Duration::from_secs(1);

/// Closes a session that takes `takes`, for a job that is cancelled after
/// `cancelled`. Returns whether it closed, and when the wait ended.
async fn close(
    finished: bool,
    takes: Option<Duration>,
    cancelled: Option<Duration>,
) -> (bool, Duration) {
    let started = Instant::now();
    let cancel = CancellationToken::new();
    let shutdown = async {
        match takes {
            Some(takes) => sleep(takes).await,
            None => pending().await,
        }
        Ok(())
    };
    let closing = Closing::default();
    let mut closed = std::pin::pin!(closing.close(shutdown, finished, &cancel));
    let closed = match cancelled {
        Some(after) => tokio::select! {
            closed = &mut closed => closed,
            () = sleep(after) => {
                cancel.cancel();
                closed.await
            }
        },
        None => closed.await,
    };
    (closed.is_ok(), started.elapsed())
}

#[tokio::test(start_paused = true)]
async fn a_finished_job_gives_its_session_longer_to_close() {
    for (finished, takes, expected) in [
        (false, Some(4 * SECOND), (true, 4 * SECOND)),
        (false, Some(6 * SECOND), (false, 5 * SECOND)),
        (false, None, (false, 5 * SECOND)),
        (true, Some(19 * SECOND), (true, 19 * SECOND)),
        (true, None, (false, 20 * SECOND)),
    ] {
        assert_eq!(close(finished, takes, None).await, expected);
    }
}

#[tokio::test(start_paused = true)]
async fn a_cancellation_leaves_the_session_only_the_short_limit() {
    for (finished, takes, after, expected) in [
        (true, None, Duration::ZERO, (false, 5 * SECOND)),
        (true, None, 3 * SECOND, (false, 8 * SECOND)),
        (true, Some(7 * SECOND), 3 * SECOND, (true, 7 * SECOND)),
        // It never extends the limit that already runs.
        (true, None, 18 * SECOND, (false, 20 * SECOND)),
        (false, None, 3 * SECOND, (false, 5 * SECOND)),
    ] {
        assert_eq!(close(finished, takes, Some(after)).await, expected);
    }
}
