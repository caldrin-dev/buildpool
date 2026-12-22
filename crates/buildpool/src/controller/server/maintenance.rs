use super::{ApiError, ApiResult, App, authentication_required, token_matches};
use crate::{
    config::valid_name,
    controller::{ControllerMaintenance, WorkerMaintenance},
    queue::now_ms,
};
use anyhow::{Result, ensure};
use axum::{
    Json, Router,
    extract::{Path, Request, State},
    http::StatusCode,
    middleware::{self, Next},
    response::Response,
    routing::{get, put},
};
use std::num::NonZeroU32;
use subtle::ConstantTimeEq;

mod worker_runtime;

pub(super) fn validate_token(api_token: &str, token: Option<&str>) -> Result<()> {
    if let Some(token) = token {
        ensure!(
            token.len() >= 24 && token.bytes().all(|byte| byte.is_ascii_graphic()),
            "BUILDPOOL_MAINTENANCE_TOKEN must contain at least 24 printable non-whitespace characters"
        );
        ensure!(
            !bool::from(token.as_bytes().ct_eq(api_token.as_bytes())),
            "BUILDPOOL_MAINTENANCE_TOKEN must differ from BUILDPOOL_API_TOKEN"
        );
    }
    Ok(())
}

pub(super) fn router(state: App) -> Router<App> {
    Router::new()
        .route("/v1/maintenance", get(status))
        .route("/v1/maintenance/{generation}", put(pause).delete(resume))
        .route("/v1/maintenance/workers/{worker}", get(worker_status))
        .route(
            "/v1/maintenance/workers/{worker}/{generation}",
            put(pause_worker).delete(resume_worker),
        )
        .merge(worker_runtime::router())
        .merge(super::fleet_runtime::router())
        .route_layer(middleware::from_fn_with_state(state, authorize))
}

async fn authorize(State(state): State<App>, request: Request, next: Next) -> Response {
    if state
        .maintenance_token
        .as_deref()
        .is_some_and(|token| token_matches(&request, token))
    {
        next.run(request).await
    } else {
        authentication_required()
    }
}

async fn status(State(state): State<App>) -> ApiResult<Json<ControllerMaintenance>> {
    Ok(Json(state.database.run(move |db| db.maintenance()).await?))
}

async fn pause(
    State(state): State<App>,
    Path(generation): Path<NonZeroU32>,
) -> ApiResult<Json<ControllerMaintenance>> {
    change(&state, generation, true).await
}

async fn resume(
    State(state): State<App>,
    Path(generation): Path<NonZeroU32>,
) -> ApiResult<Json<ControllerMaintenance>> {
    change(&state, generation, false).await
}

async fn worker_status(
    State(state): State<App>,
    Path(worker): Path<String>,
) -> ApiResult<Json<WorkerMaintenance>> {
    let current = recorded_worker(&state, &worker).await?;
    require_known_worker(&state, &worker, current.generation.is_some()).await?;
    Ok(Json(current))
}

async fn pause_worker(
    State(state): State<App>,
    Path((worker, generation)): Path<(String, NonZeroU32)>,
) -> ApiResult<Json<WorkerMaintenance>> {
    let current = recorded_worker(&state, &worker).await?;
    let same_pause = current.generation == Some(generation) && current.paused_since_ms.is_some();
    require_known_worker(&state, &worker, same_pause).await?;
    change_worker(&state, worker, generation, true).await
}

async fn resume_worker(
    State(state): State<App>,
    Path((worker, generation)): Path<(String, NonZeroU32)>,
) -> ApiResult<Json<WorkerMaintenance>> {
    change_worker(&state, worker, generation, false).await
}

async fn recorded_worker(state: &App, worker: &str) -> ApiResult<WorkerMaintenance> {
    validate_worker(worker)?;
    let worker = worker.to_owned();
    Ok(state
        .database
        .run(move |db| db.worker_maintenance(&worker))
        .await?)
}

fn validate_worker(worker: &str) -> ApiResult<()> {
    if valid_name(worker.strip_prefix("pull:").unwrap_or(worker)) {
        return Ok(());
    }
    Err(ApiError(
        StatusCode::BAD_REQUEST,
        "invalid worker name".into(),
    ))
}

async fn require_known_worker(state: &App, worker: &str, recorded: bool) -> ApiResult<()> {
    if recorded
        || state.pull_workers.iter().any(|name| name == worker)
        || state.pool.read().await.knows_worker(worker).await?
    {
        return Ok(());
    }
    Err(ApiError(StatusCode::NOT_FOUND, "unknown worker".into()))
}

async fn change_worker(
    state: &App,
    worker: String,
    generation: NonZeroU32,
    pause: bool,
) -> ApiResult<Json<WorkerMaintenance>> {
    validate_worker(&worker)?;
    state
        .database
        .run(move |db| db.change_worker_maintenance(&worker, generation, pause, now_ms()))
        .await?
        .map(Json)
        .ok_or_else(|| ApiError(StatusCode::CONFLICT, "worker maintenance conflict".into()))
}

async fn change(
    state: &App,
    generation: NonZeroU32,
    pause: bool,
) -> ApiResult<Json<ControllerMaintenance>> {
    state
        .database
        .run(move |db| db.change_maintenance(generation, pause, now_ms()))
        .await?
        .map(Json)
        .ok_or_else(|| {
            ApiError(
                StatusCode::CONFLICT,
                "maintenance generation conflict".into(),
            )
        })
}
