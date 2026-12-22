use super::{MAINTENANCE_TOKEN, send_to, send_with_token, test_state};
use crate::controller::{
    WorkerRuntimeObservation, WorkerRuntimeOutcome, WorkerRuntimePlan, WorkerRuntimeRollout,
    server::App,
};
use axum::http::StatusCode;
use reqwest::Method;
use serde_json::json;

const WORKER: &str = "engine";
const PAUSE: &str = "/v1/maintenance/workers/engine/6";
const ROLLOUT: &str = "/v1/maintenance/workers/engine/6/runtime";
const PREVIOUS: &str = "1111111111111111111111111111111111111111111111111111111111111111";
const CANDIDATE: &str = "2222222222222222222222222222222222222222222222222222222222222222";
const OTHER: &str = "3333333333333333333333333333333333333333333333333333333333333333";

fn plan(expected: &str) -> String {
    serde_json::to_string(&WorkerRuntimePlan {
        previous_runtime_sha256: PREVIOUS.into(),
        expected_runtime_sha256: expected.into(),
    })
    .unwrap()
}

fn observation(outcome: WorkerRuntimeOutcome, observed: &str) -> String {
    serde_json::to_string(&WorkerRuntimeObservation {
        outcome,
        observed_runtime_sha256: observed.into(),
    })
    .unwrap()
}

async fn request(state: &App, method: Method, path: &str, body: &str) -> (StatusCode, String) {
    send_with_token(state.clone(), method, path, body, MAINTENANCE_TOKEN).await
}

#[tokio::test]
async fn runtime_rollout_admission_requires_maintenance_authority_and_exact_digests_bp_dwb_3() {
    let dir = tempfile::tempdir().unwrap();
    let state = test_state(dir.path());
    assert_eq!(
        send_to(state.clone(), Method::PUT, ROLLOUT, &plan(CANDIDATE))
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    for candidate in ["sha256:unverified", PREVIOUS] {
        assert_eq!(
            request(&state, Method::PUT, ROLLOUT, &plan(candidate))
                .await
                .0,
            StatusCode::BAD_REQUEST
        );
    }
    assert_eq!(
        request(
            &state,
            Method::PUT,
            ROLLOUT,
            &json!({"previous_runtime_sha256": PREVIOUS, "expected_runtime_sha256": "a".repeat(1024)}).to_string(),
        )
        .await
        .0,
        StatusCode::BAD_REQUEST
    );
    assert!(
        state
            .database
            .direct()
            .lease(WORKER, 1, &[])
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn pinned_worker_drain_survives_restart_and_requires_exact_readiness_bp_dwb_3() {
    let dir = tempfile::tempdir().unwrap();
    let state = test_state(dir.path());
    let active_slot = state
        .database
        .direct()
        .lease(WORKER, 2, &[])
        .unwrap()
        .unwrap();
    let (code, body) = request(&state, Method::PUT, ROLLOUT, &plan(CANDIDATE)).await;
    assert_eq!(code, StatusCode::OK);
    let draining: WorkerRuntimeRollout = serde_json::from_str(&body).unwrap();
    assert_eq!(draining.maintenance.leases, 1);
    assert!(!draining.maintenance.safe_to_stop);
    let verified = observation(WorkerRuntimeOutcome::Activate, CANDIDATE);
    assert_eq!(
        request(&state, Method::POST, ROLLOUT, &verified).await.0,
        StatusCode::CONFLICT
    );
    assert!(
        state
            .database
            .direct()
            .lease(WORKER, 2, &[])
            .unwrap()
            .is_none()
    );
    state
        .database
        .direct()
        .release_slot(WORKER, active_slot)
        .unwrap();
    drop(state);

    let state = test_state(dir.path());
    let (code, body) = request(&state, Method::GET, ROLLOUT, "").await;
    assert_eq!(code, StatusCode::OK);
    let restored: WorkerRuntimeRollout = serde_json::from_str(&body).unwrap();
    assert_eq!(restored.plan, draining.plan);
    assert_eq!(
        restored.maintenance.paused_since_ms,
        draining.maintenance.paused_since_ms
    );
    assert!(restored.maintenance.safe_to_stop);
    for (method, path, body) in [
        (Method::PUT, ROLLOUT, plan(OTHER)),
        (Method::DELETE, PAUSE, String::new()),
        (
            Method::POST,
            ROLLOUT,
            observation(WorkerRuntimeOutcome::Activate, OTHER),
        ),
    ] {
        assert_eq!(
            request(&state, method, path, &body).await.0,
            StatusCode::CONFLICT
        );
    }
    assert!(!state.database.direct().gate(WORKER).unwrap());
    assert!(
        state
            .database
            .direct()
            .lease(WORKER, 2, &[])
            .unwrap()
            .is_none()
    );

    let first = request(&state, Method::POST, ROLLOUT, &verified).await;
    let retry = request(&state, Method::POST, ROLLOUT, &verified).await;
    assert_eq!(first.0, StatusCode::OK);
    assert_eq!(first, retry);
    let activated: WorkerRuntimeRollout = serde_json::from_str(&first.1).unwrap();
    assert_eq!(
        activated.observed_runtime_sha256.as_deref(),
        Some(CANDIDATE)
    );
    assert!(activated.maintenance.paused_since_ms.is_none());
    assert!(
        state
            .database
            .direct()
            .lease(WORKER, 2, &[])
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn a_worker_can_reopen_on_the_pinned_previous_runtime_bp_dwb_3() {
    let dir = tempfile::tempdir().unwrap();
    let state = test_state(dir.path());
    assert_eq!(
        request(&state, Method::PUT, ROLLOUT, &plan(CANDIDATE))
            .await
            .0,
        StatusCode::OK
    );
    let rollback = observation(WorkerRuntimeOutcome::Rollback, PREVIOUS);
    state.database.direct().set_draining(WORKER, false).unwrap();
    assert_eq!(
        request(&state, Method::POST, ROLLOUT, &rollback).await.0,
        StatusCode::CONFLICT
    );
    state.database.direct().clear_draining(WORKER).unwrap();

    let (code, body) = request(&state, Method::POST, ROLLOUT, &rollback).await;
    assert_eq!(code, StatusCode::OK);
    let restored: WorkerRuntimeRollout = serde_json::from_str(&body).unwrap();
    assert_eq!(restored.observed_runtime_sha256.as_deref(), Some(PREVIOUS));
    assert_eq!(
        request(
            &state,
            Method::POST,
            ROLLOUT,
            &observation(WorkerRuntimeOutcome::Activate, CANDIDATE)
        )
        .await
        .0,
        StatusCode::CONFLICT
    );
    let slot = state
        .database
        .direct()
        .lease(WORKER, 1, &[])
        .unwrap()
        .unwrap();
    state.database.direct().release_slot(WORKER, slot).unwrap();
    assert_eq!(
        request(
            &state,
            Method::PUT,
            "/v1/maintenance/workers/engine/7/runtime",
            &plan(CANDIDATE)
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(
        request(&state, Method::POST, ROLLOUT, &rollback).await.0,
        StatusCode::CONFLICT
    );
    assert!(
        state
            .database
            .direct()
            .lease(WORKER, 1, &[])
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn an_old_controller_cannot_clear_a_pending_runtime_fence_bp_dwb_3() {
    let dir = tempfile::tempdir().unwrap();
    let state = test_state(dir.path());
    assert_eq!(
        request(&state, Method::PUT, ROLLOUT, &plan(CANDIDATE))
            .await
            .0,
        StatusCode::OK
    );
    let old = rusqlite::Connection::open(dir.path().join("controller.sqlite")).unwrap();
    let legacy_resume = "UPDATE worker_maintenance SET paused_ms=NULL WHERE worker=?1";
    for stale_action in [
        legacy_resume,
        "UPDATE worker_maintenance SET generation=7,paused_ms=100 WHERE worker=?1",
        "DELETE FROM worker_maintenance WHERE worker=?1",
    ] {
        assert!(old.execute(stale_action, [WORKER]).is_err());
    }
    assert!(
        state
            .database
            .direct()
            .lease(WORKER, 1, &[])
            .unwrap()
            .is_none()
    );

    let verified = observation(WorkerRuntimeOutcome::Activate, CANDIDATE);
    assert_eq!(
        request(&state, Method::POST, ROLLOUT, &verified).await.0,
        StatusCode::OK
    );
    assert_eq!(old.execute(legacy_resume, [WORKER]).unwrap(), 1);
    assert!(
        state
            .database
            .direct()
            .lease(WORKER, 1, &[])
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn a_crash_with_active_worker_leases_requires_external_drain_proof_bp_dwb_3() {
    let endpoint = format!("{ROLLOUT}/drain");
    let activation = observation(WorkerRuntimeOutcome::Activate, CANDIDATE);
    for old_controller_recovered in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state(dir.path());
        assert!(
            state
                .database
                .direct()
                .lease(WORKER, 1, &[])
                .unwrap()
                .is_some()
        );
        assert_eq!(
            request(&state, Method::PUT, ROLLOUT, &plan(CANDIDATE))
                .await
                .0,
            StatusCode::OK
        );
        drop(state);
        if old_controller_recovered {
            rusqlite::Connection::open(dir.path().join("controller.sqlite"))
                .unwrap()
                .execute_batch("DELETE FROM leases; DELETE FROM gates;")
                .unwrap();
        }
        let state = test_state(dir.path());
        let (code, body) = request(&state, Method::GET, ROLLOUT, "").await;
        assert_eq!(code, StatusCode::OK);
        let after_crash: WorkerRuntimeRollout = serde_json::from_str(&body).unwrap();
        assert_eq!(after_crash.maintenance.leases, 0);
        assert!(!after_crash.maintenance.safe_to_stop);
        assert!(after_crash.requires_drain_verification);
        assert_eq!(
            request(&state, Method::POST, ROLLOUT, &activation).await.0,
            StatusCode::CONFLICT
        );
        let verification = json!({
            "observed_runtime_sha256": PREVIOUS,
            "evidence_id": "worker-drain-audit"
        });
        let (code, body) =
            request(&state, Method::POST, &endpoint, &verification.to_string()).await;
        assert_eq!(code, StatusCode::OK);
        let after_proof: WorkerRuntimeRollout = serde_json::from_str(&body).unwrap();
        assert!(after_proof.maintenance.safe_to_stop);
        assert_eq!(
            after_proof.drain_verification_id.as_deref(),
            Some("worker-drain-audit")
        );
        assert!(
            state
                .database
                .direct()
                .lease(WORKER, 1, &[])
                .unwrap()
                .is_none()
        );
        assert_eq!(
            request(&state, Method::POST, ROLLOUT, &activation).await.0,
            StatusCode::OK
        );
        assert!(
            state
                .database
                .direct()
                .lease(WORKER, 1, &[])
                .unwrap()
                .is_some()
        );
    }
}
