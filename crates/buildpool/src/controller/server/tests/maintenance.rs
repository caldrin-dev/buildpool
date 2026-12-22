use super::{
    CONFIG, MAINTENANCE_TOKEN, claim_with_capacity, send_to, send_with_token, test_state,
    test_state_with_config,
};
use crate::{
    JobResult,
    controller::{ControllerMaintenance, Database, JobView, StartupPause, StorageResult},
};
use axum::http::StatusCode;
use reqwest::Method;
use std::{num::NonZeroU32, os::unix::fs::MetadataExt};

mod worker;
mod worker_runtime;

#[tokio::test]
async fn fleet_retirement_status_is_scoped_to_maintenance_and_the_requested_fences_bp_dwb_3_7() {
    let dir = tempfile::tempdir().unwrap();
    let config = format!(
        r#"{CONFIG}
[aws]
region = "us-east-2"
[[aws.fleets]]
name = "fleet"
group = "fleet-group"
market = "on-demand"
platform = "linux/amd64"
slots_per_instance = 1
max_instances = 2
"#
    );
    let state = test_state_with_config(dir.path(), &config);
    let path = "/v1/maintenance/fleets/fleet/6/retire/i-00000001?worker_generation=9";
    assert_eq!(
        send_to(state.clone(), Method::GET, path, "").await.0,
        StatusCode::UNAUTHORIZED
    );
    let (status, body) = send_with_token(state, Method::GET, path, "", MAINTENANCE_TOKEN).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&body).unwrap(),
        serde_json::json!({
            "generation": 6, "instance_id": "i-00000001", "worker_generation": 9,
            "definitively_rejected": false,
        })
    );
}

#[test]
fn replacement_requires_the_exact_drained_database_before_recovery_bp_dwb_2() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("controller.sqlite");
    let config = CONFIG;
    let generation = NonZeroU32::new(7).unwrap();
    let pause = StartupPause {
        generation,
        paused_since_ms: 100,
        database_device: 0,
        database_inode: 0,
    };
    assert!(Database::open_for_startup(&path, config, pause).is_err());
    assert!(!path.exists());

    let database = Database::open(&path, config).unwrap();
    database.change_maintenance(generation, true, 100).unwrap();
    drop(database);

    let metadata = path.metadata().unwrap();
    let pause = StartupPause {
        database_device: metadata.dev(),
        database_inode: metadata.ino(),
        ..pause
    };
    let copy = dir.path().join("copy.sqlite");
    std::fs::copy(&path, &copy).unwrap();
    assert!(Database::open_for_startup(&copy, config, pause).is_err());

    let wrong_pause = StartupPause {
        paused_since_ms: 101,
        ..pause
    };
    assert!(Database::open_for_startup(&path, config, wrong_pause).is_err());
    let replacement = Database::open_for_startup(&path, config, pause).unwrap();
    let observed = replacement.maintenance().unwrap();
    assert_eq!(observed.generation, Some(generation));
    assert_eq!(observed.paused_since_ms, Some(100));
    assert!(observed.safe_to_stop);
    replacement
        .change_maintenance(generation, false, 120)
        .unwrap();
    drop(replacement);
    assert!(Database::open_for_startup(&path, config, pause).is_err());

    let busy_path = dir.path().join("busy.sqlite");
    let busy = Database::open(&busy_path, config).unwrap();
    assert!(busy.lease("engine", 1, &[]).unwrap().is_some());
    busy.change_maintenance(generation, true, 100).unwrap();
    drop(busy);
    let busy_meta = busy_path.metadata().unwrap();
    let busy_pause = StartupPause {
        database_device: busy_meta.dev(),
        database_inode: busy_meta.ino(),
        ..pause
    };
    assert!(Database::open_for_startup(&busy_path, config, busy_pause).is_err());
    let reader = rusqlite::Connection::open(&busy_path).unwrap();
    let leases: i64 = reader
        .query_row("SELECT count(*) FROM leases", [], |row| row.get(0))
        .unwrap();
    assert_eq!(leases, 1);
}

#[tokio::test]
async fn maintenance_requires_the_operator_and_rejects_stale_deployments() {
    let dir = tempfile::tempdir().unwrap();
    let state = test_state(dir.path());
    for (method, path, expected) in [
        (Method::GET, "/v1/maintenance", StatusCode::UNAUTHORIZED),
        (Method::PUT, "/v1/maintenance/1", StatusCode::UNAUTHORIZED),
        (
            Method::DELETE,
            "/v1/maintenance/1",
            StatusCode::UNAUTHORIZED,
        ),
    ] {
        assert_eq!(send_to(state.clone(), method, path, "").await.0, expected);
    }
    for (method, path, expected) in [
        (Method::GET, "/v1/jobs", StatusCode::UNAUTHORIZED),
        (Method::PUT, "/v1/maintenance/0", StatusCode::BAD_REQUEST),
        (Method::DELETE, "/v1/maintenance/1", StatusCode::CONFLICT),
        (Method::PUT, "/v1/maintenance/1", StatusCode::OK),
        (Method::PUT, "/v1/maintenance/1", StatusCode::OK),
        (Method::PUT, "/v1/maintenance/2", StatusCode::CONFLICT),
        (Method::DELETE, "/v1/maintenance/2", StatusCode::CONFLICT),
        (Method::DELETE, "/v1/maintenance/1", StatusCode::OK),
        (Method::DELETE, "/v1/maintenance/1", StatusCode::OK),
        (Method::PUT, "/v1/maintenance/1", StatusCode::CONFLICT),
        (Method::PUT, "/v1/maintenance/2", StatusCode::OK),
        (Method::DELETE, "/v1/maintenance/1", StatusCode::CONFLICT),
    ] {
        let (status, body) =
            send_with_token(state.clone(), method, path, "", MAINTENANCE_TOKEN).await;
        assert_eq!(status, expected, "{path}: {body}");
    }
}

#[tokio::test]
async fn maintenance_drains_claims_and_preserves_queue_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let state = test_state(dir.path());
    let submission = r#"{"job":{"source":".","container":{"kind":"image","value":"alpine"},"argv":["true"],"env":{},"exclude":[],"caches":{},"output":null,"fresh":false,"network":{"run":{"kind":"none"},"build":{"kind":"none"}}}}"#;
    let (status, body) = send_to(state.clone(), Method::POST, "/v1/jobs", submission).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let running: JobView = serde_json::from_str(&body).unwrap();
    assert_eq!(
        claim_with_capacity(&state, state.database.direct(), 0)
            .unwrap()
            .unwrap()
            .id,
        running.id
    );
    let slot = state
        .database
        .direct()
        .lease("engine", 1, &[])
        .unwrap()
        .unwrap();
    state
        .database
        .direct()
        .running(running.id, "engine", slot)
        .unwrap();

    let (status, body) = send_with_token(
        state.clone(),
        Method::PUT,
        "/v1/maintenance/1",
        "",
        MAINTENANCE_TOKEN,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let paused: ControllerMaintenance = serde_json::from_str(&body).unwrap();
    assert_eq!(
        (paused.running, paused.leases, paused.safe_to_stop),
        (1, 1, false)
    );

    let mut queued = Vec::new();
    for _ in 0..3 {
        let (status, body) = send_to(state.clone(), Method::POST, "/v1/jobs", submission).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
        queued.push(serde_json::from_str::<JobView>(&body).unwrap());
    }
    let (status, _) = send_to(
        state.clone(),
        Method::DELETE,
        &format!("/v1/jobs/{}", queued[1].id),
        "",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        claim_with_capacity(&state, state.database.direct(), 0)
            .unwrap()
            .is_none()
    );
    state
        .database
        .direct()
        .release_slot("engine", slot)
        .unwrap();
    state
        .database
        .direct()
        .finish(
            running.id,
            Ok(StorageResult {
                command: JobResult {
                    worker: "engine".into(),
                    slot,
                    exit_code: 0,
                    stdout: "completed".into(),
                    stderr: String::new(),
                    attempts: 1,
                    wall_ms: 1,
                    timing: Default::default(),
                },
                storage_output_key: None,
            }),
            false,
        )
        .unwrap();
    assert!(state.database.direct().maintenance().unwrap().safe_to_stop);
    drop(state);

    let state = test_state(dir.path());
    let (status, body) = send_with_token(
        state.clone(),
        Method::GET,
        "/v1/maintenance",
        "",
        MAINTENANCE_TOKEN,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let restarted: ControllerMaintenance = serde_json::from_str(&body).unwrap();
    assert_eq!(restarted.generation.unwrap().get(), 1);
    assert_eq!(restarted.paused_since_ms, paused.paused_since_ms);
    assert_eq!((restarted.queued, restarted.safe_to_stop), (2, true));
    assert_eq!(
        state
            .database
            .direct()
            .job(running.id)
            .unwrap()
            .unwrap()
            .status,
        "succeeded"
    );
    assert_eq!(
        state
            .database
            .direct()
            .job(queued[1].id)
            .unwrap()
            .unwrap()
            .status,
        "cancelled"
    );
    assert!(
        claim_with_capacity(&state, state.database.direct(), 0)
            .unwrap()
            .is_none()
    );
    let (status, _) = send_with_token(
        state.clone(),
        Method::DELETE,
        "/v1/maintenance/1",
        "",
        MAINTENANCE_TOKEN,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    for index in [0, 2] {
        assert_eq!(
            claim_with_capacity(&state, state.database.direct(), 0)
                .unwrap()
                .unwrap()
                .id,
            queued[index].id
        );
        if index == 0 {
            // A durable scheduling claim occupies the sole slot even before
            // the executor has registered its in-process future.
            assert!(
                claim_with_capacity(&state, state.database.direct(), 0)
                    .unwrap()
                    .is_none()
            );
            state
                .database
                .direct()
                .finish(
                    queued[index].id,
                    Err(anyhow::anyhow!("admission failed")),
                    false,
                )
                .unwrap();
        }
    }
}
