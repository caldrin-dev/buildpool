use super::{TOKEN, send_request, stall::wait_for_idle, submission, test_state};
use crate::controller::{Client, JobView, Submission, agent::Link};
use axum::{
    body::Bytes,
    extract::State,
    http::{HeaderMap, StatusCode, header::CONTENT_TYPE},
};
use reqwest::Method;
use std::time::Duration;

const ENDPOINT: &str = "/v1/submissions/workspace";
const JOB: &str = r#"{"job":{"source":"source","container":{"kind":"image","value":"alpine"},"argv":["true"],"env":{},"exclude":[],"caches":{},"output":null,"fresh":false,"network":{"run":{"kind":"none"},"build":{"kind":"none"}}}}"#;

#[tokio::test]
async fn cancelling_an_unseen_key_fences_a_post_waiting_for_the_pool_bp_dwb_4_1() {
    const KEY: &str = "ci:lost-post:1";
    const KEY_PATH: &str = "/v1/submissions/job/ci:lost-post:1";
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("source")).unwrap();
    let state = test_state(dir.path());
    let pool = state.pool.write().await;
    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_TYPE, "application/json".parse().unwrap());
    headers.insert("idempotency-key", KEY.parse().unwrap());
    let mut post = Box::pin(submission::submit_keyed(
        State(state.clone()),
        headers,
        Bytes::from_static(JOB.as_bytes()),
    ));
    // Let the POST read the key first, or the DELETE could win before the enqueue transaction
    // that this test is about.
    assert!(futures::poll!(post.as_mut()).is_pending());
    wait_for_idle(&state).await;
    // The read counts as ended just before its answer arrives, so keep driving for a moment.
    let blocked = tokio::time::timeout(Duration::from_millis(200), post.as_mut()).await;
    assert!(blocked.is_err(), "the POST did not wait for the pool");
    assert_eq!(state.database.in_flight(), 0);

    let (status, _) = send_request(
        state.clone(),
        Method::DELETE,
        KEY_PATH,
        "",
        "invalid-token",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, body) =
        send_request(state.clone(), Method::DELETE, KEY_PATH, "", TOKEN, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(
        serde_json::from_str::<Option<JobView>>(&body)
            .unwrap()
            .is_none()
    );

    drop(pool);
    let Err(error) = post.await else {
        panic!("the cancelled submission was accepted");
    };
    assert_eq!(error.0, StatusCode::GONE);
    drop(state);

    let restarted = test_state(dir.path());
    let (status, body) =
        send_request(restarted.clone(), Method::DELETE, KEY_PATH, "", TOKEN, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(
        serde_json::from_str::<Option<JobView>>(&body)
            .unwrap()
            .is_none()
    );
    for endpoint in [ENDPOINT, "/v1/submissions/storage"] {
        let (status, body) = send_request(
            restarted.clone(),
            Method::POST,
            endpoint,
            JOB,
            TOKEN,
            Some(KEY),
        )
        .await;
        assert_eq!(status, StatusCode::GONE, "{body}");
    }
    assert!(
        restarted
            .database
            .direct()
            .list(None, 10)
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn a_cancelled_key_rolls_back_the_predecessors_enqueue_transaction() {
    const KEY: &str = "ci:cancelled-before-rollback";
    let dir = tempfile::tempdir().unwrap();
    let (status, body) = send_request(
        test_state(dir.path()),
        Method::DELETE,
        "/v1/submissions/job/ci:cancelled-before-rollback",
        "",
        TOKEN,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    // v0.7.1 writes the job and event before claiming the key in the same transaction.
    let predecessor = rusqlite::Connection::open(dir.path().join("controller.sqlite")).unwrap();
    predecessor
        .execute_batch(
            "PRAGMA foreign_keys=ON;
             BEGIN IMMEDIATE;
             INSERT INTO jobs(status,config_version,submitted_ms,spec,request)
             VALUES ('queued',1,0,'{}','{}');
             INSERT INTO events(job_id,at_ms,kind,data) VALUES (last_insert_rowid(),0,'queued','{}');",
        )
        .unwrap();
    let error = predecessor
        .execute(
            "INSERT INTO job_submissions(key,fingerprint,job_id) VALUES (?1,zeroblob(32),1)",
            [KEY],
        )
        .unwrap_err();
    let rusqlite::Error::SqliteFailure(error, _) = error else {
        panic!("the predecessor write failed before reaching the SQLite trigger");
    };
    assert_eq!(
        error.extended_code.get(),
        rusqlite::ffi::SQLITE_CONSTRAINT_TRIGGER
    );
    assert!(predecessor.is_autocommit());
    let counts = predecessor
        .query_row(
            "SELECT (SELECT count(*) FROM jobs),(SELECT count(*) FROM events)",
            [],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
        )
        .unwrap();
    assert_eq!(counts, (0, 0));
}

#[tokio::test]
async fn a_submission_key_recovers_the_same_job_after_concurrency_and_restart() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("source")).unwrap();
    let initial = test_state(dir.path());
    let key = Some("ci:run:123:2");
    let one = send_request(initial.clone(), Method::POST, ENDPOINT, JOB, TOKEN, key);
    let two = send_request(initial.clone(), Method::POST, ENDPOINT, JOB, TOKEN, key);
    let ((one_status, one_body), (two_status, two_body)) = tokio::join!(one, two);
    assert!(
        (one_status == StatusCode::ACCEPTED && two_status == StatusCode::OK)
            || (one_status == StatusCode::OK && two_status == StatusCode::ACCEPTED),
        "{one_status} {one_body}, {two_status} {two_body}"
    );
    let first: JobView = serde_json::from_str(&one_body).unwrap();
    let second: JobView = serde_json::from_str(&two_body).unwrap();
    assert_eq!(first.id, second.id);

    drop(initial);
    std::fs::remove_dir(dir.path().join("source")).unwrap();
    let restarted = test_state(dir.path());
    let (status, body) =
        send_request(restarted.clone(), Method::POST, ENDPOINT, JOB, TOKEN, key).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let replay: JobView = serde_json::from_str(&body).unwrap();
    assert_eq!(replay.id, first.id);
    let (status, body) = send_request(
        restarted.clone(),
        Method::GET,
        "/v1/submissions/job/ci:run:123:2",
        "",
        TOKEN,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(serde_json::from_str::<JobView>(&body).unwrap().id, first.id);
    let (status, body) = send_request(
        restarted.clone(),
        Method::DELETE,
        "/v1/submissions/job/ci:run:123:2",
        "",
        TOKEN,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let cancelled: JobView = serde_json::from_str(&body).unwrap();
    assert_eq!(
        (cancelled.id, cancelled.status.as_str()),
        (first.id, "cancelled")
    );
    let (status, body) =
        send_request(restarted.clone(), Method::POST, ENDPOINT, JOB, TOKEN, key).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let replay: JobView = serde_json::from_str(&body).unwrap();
    assert_eq!((replay.id, replay.status.as_str()), (first.id, "cancelled"));
    let (status, body) = send_request(
        restarted.clone(),
        Method::GET,
        "/v1/submissions/job/unknown",
        "",
        TOKEN,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        serde_json::from_str::<Option<JobView>>(&body)
            .unwrap()
            .is_none()
    );
    for (endpoint, body, key, expected) in [
        (ENDPOINT, "{}", key, StatusCode::CONFLICT),
        ("/v1/submissions/storage", JOB, key, StatusCode::CONFLICT),
        (ENDPOINT, JOB, None, StatusCode::BAD_REQUEST),
        (
            ENDPOINT,
            JOB,
            Some("spaces not allowed"),
            StatusCode::BAD_REQUEST,
        ),
    ] {
        assert_eq!(
            send_request(restarted.clone(), Method::POST, endpoint, body, TOKEN, key)
                .await
                .0,
            expected
        );
    }
    assert_eq!(restarted.database.direct().list(None, 10).unwrap().len(), 1);
}

/// The submitter was interrupted before the answer to its submission arrived.
#[tokio::test]
async fn an_interrupted_submission_is_withdrawn_by_its_key() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("source")).unwrap();
    let state = test_state(dir.path());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let served = axum::serve(listener, super::router(state.clone()));
    let server = tokio::spawn(served.into_future());
    let client = Client::new(&url, TOKEN.into()).unwrap();
    let link = Link::new(&client);
    let status = async |id: i64| client.job(id).await.unwrap().status;
    let mut job: Submission = serde_json::from_str(JOB).unwrap();
    job.job.source = dir.path().join("source");

    // The controller had accepted these.
    let first = link.submit_with_key(&job, "generated").await.unwrap().id;
    link.withdraw("generated").await.unwrap();
    assert_eq!(status(first).await, "cancelled");
    let older = link.submit_with_key(&job, "build-1").await.unwrap().id;
    // The key names another job than the one that was interrupted.
    let mut other = job.clone();
    other.job.argv = vec!["false".into()];
    let error = link.withdraw_replay(&other, "build-1").await.unwrap_err();
    let told = "409 Conflict: idempotency key already belongs to a different submission";
    assert_eq!(format!("{error:#}"), told);
    assert_eq!(status(older).await, "queued");
    link.withdraw_replay(&job, "build-1").await.unwrap();
    assert_eq!(status(older).await, "cancelled");

    // And these had not arrived yet. They start no job when they do.
    link.withdraw("late").await.unwrap();
    link.withdraw_replay(&job, "build-2").await.unwrap();
    for key in ["late", "build-2"] {
        let error = link.submit_with_key(&job, key).await.unwrap_err();
        assert!(error.to_string().contains("410"), "{error:#}");
    }
    assert_eq!(client.list(None, 10).await.unwrap().len(), 2);
    server.abort();
}
