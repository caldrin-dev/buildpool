use super::*;
use serde_json::json;

#[tokio::test]
async fn storage_job_admission_scopes_objects_and_keeps_the_queued_contract() {
    let workspace = tempfile::tempdir().unwrap();
    let keys = tempfile::tempdir().unwrap();
    let signer = crate::egress::tests::fixture(keys.path());
    let config = format!(
        r#"{CONFIG}
[aws]
region = "us-east-2"
spot_queue_seconds = 900
[egress]
signing_key = {:?}
[storage]
bucket = "example-buildpool-ci"
region = "us-east-2"
input_prefix = "inputs/ci"
output_prefix = "results/ci"
[storage.object_cache]
prefix = "blobs/ci"
read_role = "arn:aws:iam::123456789012:role/blob-reader"
"#,
        signer.signing_key
    );
    let state = test_state_with_config(workspace.path(), &config);
    let valid = json!({"job": {
        "source": {"key": "inputs/ci/tree.pack",
                   "revision": "0123456789abcdef0123456789abcdef01234567",
                   "format": "git-objects", "generation": "2026-week-49"},
        "container": {"kind": "image", "value": "alpine"},
        "argv": ["true"], "env": {}, "exclude": [], "caches": {},
        "output": {"path": "report", "key": "results/ci/attempt-1"},
        "fresh": true, "network": {"run": {"kind": "none"}, "build": {"kind": "none"}}
    }});
    for (pointer, value) in [
        ("/job/source/key", json!("inputs/ci-sibling/tree.pack")),
        ("/job/source/key", json!("inputs/ci/../ci/tree.pack")),
        ("/job/source/revision", json!("main")),
        ("/job/source/generation", json!("../other")),
        ("/job/output/key", json!("inputs/ci/attempt-1")),
        ("/job/output/path", json!("../report")),
    ] {
        let mut spec = valid.clone();
        *spec.pointer_mut(pointer).unwrap() = value;
        let (status, _) = send_to(
            state.clone(),
            reqwest::Method::POST,
            "/v1/storage-jobs",
            &spec.to_string(),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{pointer}");
    }
    for (retries, id, queue_seconds, first, winner) in [
        (None, 1, 180, "results/ci/attempt-1", "results/ci/attempt-1"),
        (
            Some(1),
            2,
            900,
            "results/ci/attempt-1.job-2.attempt-1",
            "results/ci/attempt-1.job-2.attempt-2",
        ),
    ] {
        let mut submission = valid.clone();
        submission["options"] = json!({"spot_retries": retries});
        let (status, body) = send_to(
            state.clone(),
            reqwest::Method::POST,
            "/v1/storage-jobs",
            &submission.to_string(),
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
        let view: JobView = serde_json::from_str(&body).unwrap();
        assert_eq!(view.queue_budget_ms, Some(queue_seconds * 1000));
        let claim = state.database.direct().claim().unwrap().unwrap();
        assert_eq!(claim.id, id);
        assert_eq!(claim.request.spot, retries.is_some());
        assert_eq!(claim.job.options.wait_for_slot.as_secs(), queue_seconds);
        let storage = claim.job.storage.unwrap();
        assert_eq!(storage.source.generation.as_deref(), Some("2026-week-49"));
        assert_eq!(storage.source.key, "inputs/ci/tree.pack");
        assert_eq!(storage.output.as_ref().unwrap().key, "results/ci/attempt-1");
        assert!(claim.job.job.output.is_none());
        let pool = state.pool.read().await;
        let transfer = pool
            .storage_transfer(&storage.source, storage.output.as_ref(), &claim.job.options)
            .unwrap();
        let job = id.to_string();
        assert_eq!(transfer.output_key(&job, 1).as_deref(), Some(first));
        let attempts = if retries.is_some() { 2 } else { 1 };
        state
            .database
            .direct()
            .finish(
                id,
                &Ok(StorageResult {
                    command: crate::JobResult {
                        worker: "test-worker".to_owned(),
                        slot: 1,
                        exit_code: 0,
                        stdout: String::new(),
                        stderr: String::new(),
                        attempts,
                        wall_ms: 0,
                        timing: crate::Timing::default(),
                    },
                    storage_output_key: transfer.output_key(&job, attempts),
                }),
                false,
            )
            .unwrap();
        let (status, body) = send_to(
            state.clone(),
            reqwest::Method::GET,
            &format!("/v1/jobs/{id}/result"),
            "",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&body).unwrap()["storage_output_key"],
            winner
        );
    }

    let mut waiting = valid;
    waiting["options"] = json!({"spot_retries": 1, "wait_for_slot": {"secs":1,"nanos":0}});
    let request = waiting.to_string();
    let (status, body) = send_request(
        state.clone(),
        reqwest::Method::POST,
        "/v1/submissions/storage",
        &request,
        TOKEN,
        Some("storage:ci:1"),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let view: JobView = serde_json::from_str(&body).unwrap();
    let (status, body) = send_request(
        state.clone(),
        reqwest::Method::POST,
        "/v1/submissions/storage",
        &request,
        TOKEN,
        Some("storage:ci:1"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(serde_json::from_str::<JobView>(&body).unwrap().id, view.id);
    let submitted = u64::try_from(view.submitted_ms).unwrap();
    state
        .database
        .direct()
        .expire_queued_spot(submitted + 899_999)
        .unwrap();
    assert_eq!(
        state
            .database
            .direct()
            .job(view.id)
            .unwrap()
            .unwrap()
            .status,
        "queued"
    );
    state
        .database
        .direct()
        .expire_queued_spot(submitted + 900_000)
        .unwrap();
    let finished = state.database.direct().job(view.id).unwrap().unwrap();
    assert_eq!(finished.status, "failed");
    assert!(finished.started_ms.is_none());
    let (status, body) = send_to(
        state.clone(),
        reqwest::Method::GET,
        &format!("/v1/jobs/{}/timings", view.id),
        "",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let timings: crate::controller::protocol::JobTimings = serde_json::from_str(&body).unwrap();
    assert_eq!(timings.controller_queue_ms, Some(900_000));
    assert_eq!(timings.attempts.len(), 1);
    assert_eq!(
        timings.attempts[0].attempt.outcome,
        crate::Outcome::QueueDeadline
    );
    // The whole life of an expired job was spent in the queue.
    assert_eq!(timings.attempts[0].attempt.timing.queue_ms, 900_000);
    assert_eq!(timings.attempts[0].attempt.timing.total_ms, 900_000);
}
