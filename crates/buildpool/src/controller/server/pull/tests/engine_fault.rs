//! How a dead leased engine is reported, also between different releases.
use super::{
    egress::{offer, poll, ticket},
    *,
};
use crate::controller::EngineFault;
use axum::extract::RawQuery;
use serde_json::Value;
use std::sync::Mutex;

/// An agent's completion of a leased job that never ran, and its controller.
pub(super) async fn leased(root: &std::path::Path) -> (App, String, Completion) {
    let app = test_state(root);
    let mut config = policy();
    config.workers[0].placement = Placement::Aws;
    let bound = config.bind(&app.token, None, None).await.unwrap();
    let url = format!("http://{}", bound.socket.local_addr().unwrap());
    tokio::spawn(serve(app.clone(), Some(bound), app.shutdown.clone()));
    let submitter = PullClient::new(&url, &"b".repeat(64)).unwrap();
    let ticket = LocalTicket {
        egress: None,
        ..ticket()
    };
    let job = submitter.submit(&ticket).await.unwrap();
    let lease = app
        .database
        .direct()
        .claim_remote_pull(
            "pull:studio",
            1,
            &poll(),
            Admission::open(8),
            Some((job, &[offer()][..])),
            now_ms,
        )
        .unwrap()
        .unwrap();
    let completion = Completion {
        lease,
        exit_code: None,
        timing: Timing::default(),
        engine: None,
        cut: None,
    };
    (app, url, completion)
}

pub(super) fn cooldowns(app: &App) -> usize {
    let status = app.database.direct().worker_maintenance(&offer().worker);
    status.unwrap().engine_cooldowns.len()
}

#[tokio::test]
async fn a_reported_engine_cools_down_and_repeating_the_report_changes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (app, url, mut completion) = leased(dir.path()).await;
    let worker = PullClient::new(&url, &"a".repeat(64)).unwrap();
    completion.engine = Some(EngineFault::Refused);
    assert!(worker.complete(&completion).await.unwrap());
    let status = || {
        let database = app.database.direct();
        database.worker_maintenance(&offer().worker).unwrap()
    };
    let first = status();
    assert_eq!(first.engine_cooldowns.len(), 1);
    assert!(worker.complete(&completion).await.unwrap());
    assert_eq!(status(), first);
    app.shutdown.cancel();
}

#[tokio::test]
async fn an_occupied_slot_is_reported_like_a_dead_engine() {
    let dir = tempfile::tempdir().unwrap();
    let (app, url, mut completion) = leased(dir.path()).await;
    let worker = PullClient::new(&url, &"a".repeat(64)).unwrap();
    completion.engine = Some(EngineFault::Occupied);
    assert!(worker.complete(&completion).await.unwrap());
    let database = app.database.direct();
    let status = database.worker_maintenance(&offer().worker).unwrap();
    let slot = completion.lease.remote.unwrap().slot;
    let [cooldown] = &status.session_cooldowns[..] else {
        panic!("{status:?}");
    };
    assert_eq!(cooldown.slot, Some(slot));
    assert_eq!(cooldown.reported_by, "pull:studio");
    app.shutdown.cancel();
}

#[tokio::test]
async fn an_older_agent_and_a_newer_reason_still_end_the_job() {
    // v0.13.0 sends no parameter. A later release may send another value.
    for query in ["", "?engine=melted"] {
        let dir = tempfile::tempdir().unwrap();
        let (app, url, completion) = leased(dir.path()).await;
        let reply = reqwest::Client::builder()
            .no_proxy()
            .build()
            .unwrap()
            .post(format!("{url}/v1/worker/complete{query}"))
            .bearer_auth("a".repeat(64))
            .json(&completion)
            .send()
            .await
            .unwrap();
        assert!(reply.json::<bool>().await.unwrap(), "{query}");
        assert_eq!(cooldowns(&app), 0, "{query}");
        app.shutdown.cancel();
    }
}

/// The completion as v0.13.0 reads it.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[expect(dead_code, reason = "only its shape matters")]
pub(super) struct OldCompletion {
    lease: Value,
    exit_code: Option<u8>,
    timing: Timing,
}

/// The query as v0.14.0 reads it. It takes a value other than `refused` and
/// `unanswered` for none.
#[derive(Deserialize)]
struct OldQuery {
    engine: Option<String>,
}

#[tokio::test]
async fn an_older_controller_accepts_the_report() {
    let dir = tempfile::tempdir().unwrap();
    let (app, _, mut completion) = leased(dir.path()).await;
    let queries = Arc::new(Mutex::new(Vec::new()));
    let seen = queries.clone();
    let old = Router::new().route(
        "/v1/worker/complete",
        post(
            async move |RawQuery(raw): RawQuery,
                        Query(query): Query<OldQuery>,
                        Json(_): Json<OldCompletion>| {
                seen.lock().unwrap().push((raw.unwrap(), query.engine));
                Json(true)
            },
        ),
    );
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", socket.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(socket, old).await });
    let agent = PullClient::new(&url, &"a".repeat(64)).unwrap();
    for fault in [EngineFault::Unanswered, EngineFault::Occupied] {
        completion.engine = Some(fault);
        assert!(agent.complete(&completion).await.unwrap());
    }
    let expected =
        ["unanswered", "occupied"].map(|name| (format!("engine={name}"), Some(name.to_owned())));
    assert_eq!(*queries.lock().unwrap(), expected);
    app.shutdown.cancel();
}
