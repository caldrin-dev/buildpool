use super::{CONFIG, MAINTENANCE_TOKEN, TOKEN, send_with_token, test_state_with_observer};
use reqwest::Method;
use rusqlite::params;
use serde_json::{Value, json};

use axum::http::StatusCode;

const OBSERVER_TOKEN: &str = "observer-test-token-with-enough-characters";
const SNAPSHOT: &str = "/v1/observer/snapshot?from_ms=3599999&to_ms=10800001";
const TELEMETRY: &str = "/v1/observer/telemetry?from_ms=3599999&to_ms=10800001";

#[tokio::test]
async fn observer_routes_require_their_own_read_only_token() {
    let dir = tempfile::tempdir().unwrap();
    let state = test_state_with_observer(dir.path(), CONFIG, Some(OBSERVER_TOKEN.into()));
    for (method, path, token, expected) in [
        (Method::GET, SNAPSHOT, OBSERVER_TOKEN, StatusCode::OK),
        (Method::GET, TELEMETRY, OBSERVER_TOKEN, StatusCode::OK),
        (Method::GET, SNAPSHOT, TOKEN, StatusCode::UNAUTHORIZED),
        (
            Method::GET,
            TELEMETRY,
            MAINTENANCE_TOKEN,
            StatusCode::UNAUTHORIZED,
        ),
        (
            Method::GET,
            "/v1/config",
            OBSERVER_TOKEN,
            StatusCode::UNAUTHORIZED,
        ),
        (
            Method::PUT,
            "/v1/capacity",
            OBSERVER_TOKEN,
            StatusCode::UNAUTHORIZED,
        ),
        (
            Method::GET,
            "/v1/maintenance",
            OBSERVER_TOKEN,
            StatusCode::UNAUTHORIZED,
        ),
        (
            Method::POST,
            SNAPSHOT,
            OBSERVER_TOKEN,
            StatusCode::METHOD_NOT_ALLOWED,
        ),
        (Method::GET, "/v1/config", TOKEN, StatusCode::OK),
    ] {
        let (status, body) = send_with_token(state.clone(), method, path, "{}", token).await;
        assert_eq!(status, expected, "{path}: {body}");
    }
    drop(state);
    let disabled = test_state_with_observer(dir.path(), CONFIG, None);
    let (status, _) = send_with_token(disabled, Method::GET, SNAPSHOT, "", OBSERVER_TOKEN).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[test]
fn observer_startup_rejects_invalid_or_reused_credentials() {
    for token in [
        "short",
        "long token with whitespace and invalid",
        TOKEN,
        MAINTENANCE_TOKEN,
    ] {
        assert!(
            super::super::observer::validate_token(TOKEN, Some(MAINTENANCE_TOKEN), Some(token))
                .is_err()
        );
    }
    assert!(
        super::super::observer::validate_token(
            TOKEN,
            Some(MAINTENANCE_TOKEN),
            Some(OBSERVER_TOKEN)
        )
        .is_ok()
    );
}

#[tokio::test]
async fn observer_rejects_invalid_time_ranges() {
    let dir = tempfile::tempdir().unwrap();
    let state = test_state_with_observer(dir.path(), CONFIG, Some(OBSERVER_TOKEN.into()));
    for query in [
        "from_ms=-1&to_ms=1",
        "from_ms=1&to_ms=1",
        "from_ms=2&to_ms=1",
        "from_ms=0&to_ms=2678400001",
        "from_ms=0",
    ] {
        let path = format!("/v1/observer/snapshot?{query}");
        let (status, _) =
            send_with_token(state.clone(), Method::GET, &path, "", OBSERVER_TOKEN).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{query}");
    }
}

async fn snapshot(state: super::App) -> Value {
    let (status, body) = send_with_token(state, Method::GET, SNAPSHOT, "", OBSERVER_TOKEN).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(!body.contains("private-data"), "{body}");
    serde_json::from_str(&body).unwrap()
}

#[tokio::test]
async fn snapshot_counts_completed_jobs_by_utc_hour_and_redacts_command_details() {
    let dir = tempfile::tempdir().unwrap();
    let state = test_state_with_observer(dir.path(), CONFIG, Some(OBSERVER_TOKEN.into()));
    state
        .database
        .direct()
        .read(|connection| {
            for (status, submitted_ms, finished_ms) in [
                ("succeeded", 1, Some(3_599_998)),
                ("succeeded", 1, Some(3_599_999)),
                ("failed", 2, Some(3_600_000)),
                ("cancelled", 2, Some(7_199_999)),
                ("interrupted", 2, Some(10_800_000)),
                ("failed", 2, Some(10_800_001)),
                ("queued", 50, None),
                ("scheduling", 100, None),
                ("running", 500, None),
                ("cancelling", 700, None),
            ] {
                connection.execute(
                    "INSERT INTO jobs(status, config_version, submitted_ms, finished_ms, spec,
                                  request, result, error, worker)
                 VALUES (?1, 1, ?2, ?3, 'private-data', 'private-data', 'private-data',
                         'private-data', 'engine')",
                    params![status, submitted_ms, finished_ms],
                )?;
            }
            connection.execute(
                "UPDATE jobs SET spec = ?1 WHERE id = 2",
                [r#"{"job":{"argv":["cargo","test","private-data"]}}"#],
            )?;
            connection.execute(
                "INSERT INTO attempts(job_id,number,record) VALUES (2,1,?1)",
                [r#"{"job":"private-data","attempt":1,"submitted_ms":1,
                "finished_ms":3599999,"platform":"linux/amd64","outcome":"passed",
                "timing":{"queue_ms":10,"source_blob_hits":3,"source_blob_reused_bytes":256,
                "forced_execution":false,"total_ms":500}}"#],
            )?;
            Ok(())
        })
        .unwrap();
    let body = snapshot(state).await;
    let queue = &body["queue"];
    assert_eq!(queue["queued"], 1);
    assert_eq!(queue["scheduling"], 1);
    assert_eq!(queue["running"], 1);
    assert_eq!(queue["cancelling"], 1);
    assert_eq!(
        body["observed_at_ms"].as_i64().unwrap() - queue["oldest_wait_ms"].as_i64().unwrap(),
        50
    );
    let jobs = &body["jobs"];
    assert_eq!(jobs["from_ms"], 3_599_999);
    assert_eq!(jobs["to_ms"], 10_800_001);
    assert_eq!(jobs["succeeded"], 1);
    assert_eq!(jobs["failed"], 1);
    assert_eq!(jobs["cancelled"], 1);
    assert_eq!(jobs["interrupted"], 1);
    assert_eq!(
        jobs["buckets"],
        json!([
            {"start_ms": 0, "succeeded": 1, "failed": 0, "cancelled": 0, "interrupted": 0},
            {"start_ms": 3_600_000, "succeeded": 0, "failed": 1, "cancelled": 1, "interrupted": 0},
            {"start_ms": 7_200_000, "succeeded": 0, "failed": 0, "cancelled": 0, "interrupted": 0},
            {"start_ms": 10_800_000, "succeeded": 0, "failed": 0, "cancelled": 0, "interrupted": 1},
        ])
    );
    let recent = jobs["recent"].as_array().unwrap();
    assert_eq!(recent.len(), 8);
    let job = recent.iter().find(|job| job["id"] == 2).unwrap();
    assert_eq!(job["operation"], "Cargo test");
    let timing = &job["attempts"][0]["timing"];
    assert_eq!(timing["source_blob_reused_bytes"], 256);
    assert_eq!(timing["queue_ms"], 10);
    assert_eq!(timing["connection_ms"], Value::Null);
    assert_eq!(
        recent.first().unwrap(),
        &json!({"id": 5, "status": "interrupted", "submitted_ms": 2, "started_ms": null,
                "finished_ms": 10_800_000, "worker": "engine", "attempts": [], "operation": null})
    );
}

#[tokio::test]
async fn snapshot_keeps_identity_across_restarts_and_uses_observed_worker_state() {
    let dir = tempfile::tempdir().unwrap();
    let state = test_state_with_observer(dir.path(), CONFIG, Some(OBSERVER_TOKEN.into()));
    let before = snapshot(state.clone()).await;
    assert_eq!(before["queue"]["oldest_wait_ms"], Value::Null);
    assert_eq!(
        before["workers"],
        json!([{"id": "engine", "name": "engine", "provider": "mac", "platform": "linux/amd64",
                "state": "unknown", "maintenance": null, "slots": 1, "leased": 0}])
    );
    state
        .database
        .direct()
        .lease("engine", 1, &[])
        .unwrap()
        .unwrap();
    state
        .database
        .direct()
        .set_draining("engine", false)
        .unwrap();
    let active = snapshot(state).await;
    assert_eq!(active["workers"][0]["leased"], 1);
    assert_eq!(active["workers"][0]["state"], "unknown");
    assert_eq!(active["workers"][0]["maintenance"], "draining");
    let restarted = test_state_with_observer(dir.path(), CONFIG, Some(OBSERVER_TOKEN.into()));
    let after = snapshot(restarted).await;
    assert_eq!(after["controller_id"], before["controller_id"]);
    let other_dir = tempfile::tempdir().unwrap();
    let other = test_state_with_observer(other_dir.path(), CONFIG, Some(OBSERVER_TOKEN.into()));
    assert_ne!(
        snapshot(other).await["controller_id"],
        after["controller_id"]
    );
}
