use super::super::{MAINTENANCE_TOKEN, send_to, send_with_token, test_state};
use crate::controller::WorkerMaintenance;
use axum::http::StatusCode;
use reqwest::Method;

#[tokio::test]
async fn a_worker_pause_drains_leases_without_overriding_provider_state() {
    let dir = tempfile::tempdir().unwrap();
    let state = test_state(dir.path());
    let worker = "engine";
    let endpoint = "/v1/maintenance/workers/engine/3";
    assert_eq!(
        send_to(state.clone(), Method::PUT, endpoint, "").await.0,
        StatusCode::UNAUTHORIZED
    );
    assert!(state.database.direct().gate(worker).unwrap());
    assert_eq!(
        send_with_token(state.clone(), Method::PUT, endpoint, "", MAINTENANCE_TOKEN)
            .await
            .0,
        StatusCode::CONFLICT
    );
    state.database.direct().release_gate(worker).unwrap();
    let slot = state
        .database
        .direct()
        .lease(worker, 2, &[])
        .unwrap()
        .unwrap();

    for (method, path) in [
        (Method::PUT, "/v1/maintenance/workers/engnie/3"),
        (Method::GET, "/v1/maintenance/workers/engnie"),
    ] {
        assert_eq!(
            send_with_token(state.clone(), method, path, "", MAINTENANCE_TOKEN)
                .await
                .0,
            StatusCode::NOT_FOUND
        );
    }

    let (code, body) =
        send_with_token(state.clone(), Method::PUT, endpoint, "", MAINTENANCE_TOKEN).await;
    assert_eq!(code, StatusCode::OK, "{body}");
    let status: WorkerMaintenance = serde_json::from_str(&body).unwrap();
    assert_eq!(status.leases, 1);
    assert!(!status.safe_to_stop);
    assert!(
        state
            .database
            .direct()
            .lease(worker, 2, &[])
            .unwrap()
            .is_none()
    );
    assert!(!state.database.direct().gate(worker).unwrap());
    state.database.direct().release_slot(worker, slot).unwrap();
    drop(state);

    let state = test_state(dir.path());
    let (code, body) = send_with_token(
        state.clone(),
        Method::GET,
        "/v1/maintenance/workers/engine",
        "",
        MAINTENANCE_TOKEN,
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{body}");
    let restored: WorkerMaintenance = serde_json::from_str(&body).unwrap();
    assert_eq!(restored.generation.unwrap().get(), 3);
    assert_eq!(restored.paused_since_ms, status.paused_since_ms);
    assert!(restored.safe_to_stop);
    assert!(
        state
            .database
            .direct()
            .lease(worker, 2, &[])
            .unwrap()
            .is_none()
    );

    state.database.direct().set_draining(worker, false).unwrap();
    assert!(
        !state
            .database
            .direct()
            .worker_maintenance(worker)
            .unwrap()
            .safe_to_stop
    );
    let (code, body) = send_with_token(
        state.clone(),
        Method::DELETE,
        endpoint,
        "",
        MAINTENANCE_TOKEN,
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{body}");
    let status: WorkerMaintenance = serde_json::from_str(&body).unwrap();
    assert!(status.paused_since_ms.is_none());
    assert!(status.provider_draining);
    assert!(
        state
            .database
            .direct()
            .lease(worker, 2, &[])
            .unwrap()
            .is_none()
    );

    state.database.direct().clear_draining(worker).unwrap();
    assert!(
        state
            .database
            .direct()
            .lease(worker, 2, &[])
            .unwrap()
            .is_some()
    );
}
