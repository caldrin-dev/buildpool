//! Why an agent ended a job without a result, also between different releases.
use super::{
    engine_fault::{OldCompletion, cooldowns, leased},
    *,
};
use crate::{
    Outcome,
    controller::{EngineFault, pull::Cut},
};
use axum::extract::RawQuery;
use std::sync::Mutex;

const FAILED: (&str, Outcome, Option<&str>) = (
    "failed",
    Outcome::InfrastructureError,
    Some("local execution failed"),
);
const ABANDONED: (&str, Outcome, Option<&str>) = (
    "cancelled",
    Outcome::Cancelled,
    Some("the submitter left before the job ended"),
);
const STOPPED: (&str, Outcome, Option<&str>) = (
    "interrupted",
    Outcome::Interrupted,
    Some("the agent stopped the job: it was shutting down or could not keep the lease"),
);

/// Reports `completion` with a query string of any release.
async fn report(url: &str, query: &str, completion: &Completion) -> bool {
    let request = reqwest::Client::builder().no_proxy().build().unwrap();
    let reply = request
        .post(format!("{url}/v1/worker/complete{query}"))
        .bearer_auth("a".repeat(64))
        .json(completion)
        .send()
        .await
        .unwrap();
    reply.json().await.unwrap()
}

#[tokio::test]
async fn the_reason_counts_only_for_a_job_that_has_nothing_better_to_say() {
    let passed = ("succeeded", Outcome::Passed, None);
    for (query, exit_code, expected, faults) in [
        // An agent that predates the parameter, and one newer than this.
        ("", None, FAILED, 0),
        ("?ended=evaporated", None, FAILED, 0),
        ("?ended=abandoned", None, ABANDONED, 0),
        ("?ended=stopped", None, STOPPED, 0),
        ("?ended=abandoned", Some(0), passed, 0),
        ("?ended=stopped", Some(0), passed, 0),
        // A dead engine is reported as before.
        ("?engine=refused&ended=abandoned", None, FAILED, 1),
        ("?engine=refused&ended=stopped", None, FAILED, 1),
        // An engine fault of a newer release reads as none.
        ("?engine=melted&ended=abandoned", None, ABANDONED, 0),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (app, url, mut completion) = leased(dir.path()).await;
        completion.exit_code = exit_code;
        let id = completion.lease.job_id;
        let database = app.database.direct();
        assert!(report(&url, query, &completion).await, "{query}");
        let job = database.job(id).unwrap().unwrap();
        let attempts = database.attempts(id).unwrap();
        assert_eq!(attempts.len(), 1, "{query}");
        let recorded = (
            job.status.as_str(),
            attempts[0].outcome,
            job.error.as_deref(),
        );
        assert_eq!(recorded, expected, "{query} {exit_code:?}");
        assert_eq!(cooldowns(&app), faults, "{query}");
        // The slot is free at once, and the lease is over.
        assert_eq!(database.maintenance().unwrap().leases, 0);
        // A lost answer: the agent repeats its report, or an older one does.
        for repeated in [query, ""] {
            assert!(report(&url, repeated, &completion).await, "{query}");
        }
        let after = database.job(id).unwrap().unwrap();
        assert_eq!(after.finished_ms, job.finished_ms, "{query}");
        assert_eq!((after.status, after.error), (job.status, job.error));
        assert_eq!(database.attempts(id).unwrap().len(), 1, "{query}");
        app.shutdown.cancel();
    }
}

#[tokio::test]
async fn a_pending_cancellation_wins_over_the_reason() {
    for query in ["?ended=abandoned", "?ended=stopped"] {
        let dir = tempfile::tempdir().unwrap();
        let (app, url, completion) = leased(dir.path()).await;
        let submitter = PullClient::new(&url, &"b".repeat(64)).unwrap();
        assert!(submitter.cancel(&completion.lease.ticket).await.unwrap());
        // As without the parameter, the agent is told that its report is void.
        assert!(!report(&url, query, &completion).await);
        let job = app.database.direct().job(completion.lease.job_id);
        let job = job.unwrap().unwrap();
        assert_eq!((job.status.as_str(), job.error), ("cancelled", None));
        app.shutdown.cancel();
    }
}

#[tokio::test]
async fn an_older_controller_accepts_a_report_with_a_reason() {
    let dir = tempfile::tempdir().unwrap();
    let (app, _, mut completion) = leased(dir.path()).await;
    let queries = Arc::new(Mutex::new(Vec::new()));
    let seen = queries.clone();
    let old = Router::new().route(
        "/v1/worker/complete",
        post(
            async move |RawQuery(query): RawQuery, Json(_): Json<OldCompletion>| {
                seen.lock().unwrap().push(query.unwrap_or_default());
                Json(true)
            },
        ),
    );
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", socket.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(socket, old).await });
    let agent = PullClient::new(&url, &"a".repeat(64)).unwrap();
    for cut in [Cut::Abandoned, Cut::Stopped] {
        completion.cut = Some(cut);
        assert!(agent.complete(&completion).await.unwrap());
    }
    // Only one of the two is sent, and it is the one that counts.
    completion.engine = Some(EngineFault::Refused);
    assert!(agent.complete(&completion).await.unwrap());
    let expected = ["ended=abandoned", "ended=stopped", "engine=refused"];
    assert_eq!(*queries.lock().unwrap(), expected);
    app.shutdown.cancel();
}
