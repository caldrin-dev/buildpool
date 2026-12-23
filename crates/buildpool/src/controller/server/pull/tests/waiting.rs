//! Agents that poll while jobs of the controller wait for a slot, under one job limit.
use super::*;
use crate::{
    controller::server::tests::{
        restart::{
            busy::{submit_for, two_workers},
            job, start, stop, until,
        },
        stall::LIMIT,
    },
    engine::fake::{self, Run},
};

const AGENT: &str = "pull:studio";

fn submit(app: &App, handle: &str) -> i64 {
    let ticket = LocalTicket {
        handle: handle.repeat(64),
        digest: "2".repeat(64),
        platform: "linux/arm64".into(),
        wait_ms: 60_000,
        egress: None,
    };
    let database = app.database.direct();
    database.submit_local(AGENT, &ticket, None).unwrap()
}

fn request(session: &str, slot: u16) -> Poll {
    Poll {
        session: session.repeat(64),
        nonce: "4".repeat(64),
        slot,
        platform: "linux/arm64".into(),
        remote: false,
    }
}

async fn claim(app: &App, session: &str, slot: u16) -> Option<Lease> {
    let agent = stall::identity(Placement::Local);
    stall::answer(app, agent, request(session, slot)).await
}

fn complete(app: &App, lease: Lease) {
    let completion = Completion {
        lease,
        exit_code: Some(0),
        timing: Timing::default(),
        engine: None,
        cut: None,
    };
    let database = app.database.direct();
    assert!(database.complete_pull(AGENT, &completion, now_ms).unwrap());
}

#[tokio::test]
async fn an_agent_gets_the_room_that_jobs_waiting_for_a_busy_worker_cannot_use() {
    let dir = tempfile::tempdir().unwrap();
    let api = fake::session_api(Run::Exits(0)).await;
    let app = two_workers(dir.path(), api, 2);
    let db = app.database.direct().clone();
    assert_eq!(db.lease("engine", 1, &[]).unwrap(), Some(1));
    let waiting = [
        submit_for(&app, "mac", 60).await,
        submit_for(&app, "mac", 60).await,
    ];
    let controller = start(&app).await;
    until("the claims", || {
        waiting
            .iter()
            .all(|id| job(&app, *id).status == "scheduling")
    })
    .await;
    assert_eq!(db.kept_room(AGENT, &request("3", 1), 2).unwrap(), 0);
    let ids = [submit(&app, "1"), submit(&app, "5")];
    assert_eq!(db.kept_room(AGENT, &request("3", 1), 2).unwrap(), 1);

    let lease = claim(&app, "3", 1).await.expect("a free slot and room");
    assert_eq!(lease.job_id, ids[0]);
    // The limit is reached now.
    assert!(claim(&app, "6", 2).await.is_none());
    assert_eq!(job(&app, ids[1]).status, "queued");
    for id in waiting {
        assert_eq!(job(&app, id).status, "scheduling");
    }
    stop(app, controller).await;
}

#[tokio::test]
async fn agents_that_keep_polling_do_not_shut_out_a_waiting_job() {
    let dir = tempfile::tempdir().unwrap();
    let (running, finish) = (CancellationToken::new(), CancellationToken::new());
    let api = fake::session_api(Run::Held {
        running: running.clone(),
        finish: finish.clone(),
        exit: 0,
    })
    .await;
    let app = two_workers(dir.path(), api, 1);
    let db = app.database.direct().clone();
    // The worker is unavailable without using up the limit.
    db.set_draining("engine", false).unwrap();
    let waiting = submit_for(&app, "mac", 60).await;
    let controller = start(&app).await;
    until("the claim", || job(&app, waiting).status == "scheduling").await;
    let ids = ["1", "5", "7"].map(|handle| submit(&app, handle));

    // One agent job after the other takes the only room.
    let first = claim(&app, "3", 1).await.unwrap();
    complete(&app, first);
    let second = claim(&app, "6", 1).await.unwrap();
    assert_eq!(second.job_id, ids[1]);
    let pool = app.current_pool().await.clone();
    until("the job's first look", || pool.jobs_that_looked() == 1).await;
    db.clear_draining("engine").unwrap();
    assert!(claim(&app, "8", 2).await.is_none(), "no room");
    assert_eq!(job(&app, waiting).status, "scheduling");

    // The next room goes to the waiting job, although an agent asks for it at once.
    complete(&app, second);
    assert!(claim(&app, "9", 1).await.is_none());
    tokio::time::timeout(LIMIT, running.cancelled())
        .await
        .expect("the waiting job did not run");
    assert_eq!(job(&app, waiting).status, "running");
    assert!(claim(&app, "a", 1).await.is_none());

    finish.cancel();
    until("the end of the job", || job(&app, waiting).is_terminal()).await;
    assert_eq!(job(&app, waiting).status, "succeeded");
    assert_eq!(claim(&app, "b", 1).await.unwrap().job_id, ids[2]);
    stop(app, controller).await;
}
