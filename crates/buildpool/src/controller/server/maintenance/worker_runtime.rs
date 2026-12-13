use super::require_known_worker;
use crate::{
    config::valid_name,
    controller::{
        WorkerDrainVerification, WorkerRuntimeObservation, WorkerRuntimePlan, WorkerRuntimeRollout,
        server::{ApiError, ApiResult, App, rejected},
    },
    queue::now_ms,
};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, State, rejection::JsonRejection},
    http::StatusCode,
    routing::{get, post},
};
use std::num::NonZeroU32;

pub(super) fn router() -> Router<App> {
    Router::new()
        .route(
            "/v1/maintenance/workers/{worker}/{generation}/runtime",
            get(status)
                .put(begin)
                .post(finish)
                .layer(DefaultBodyLimit::max(1024)),
        )
        .route(
            "/v1/maintenance/workers/{worker}/{generation}/runtime/drain",
            post(verify_drain).layer(DefaultBodyLimit::max(1024)),
        )
}

async fn status(
    State(state): State<App>,
    Path((worker, generation)): Path<(String, NonZeroU32)>,
) -> ApiResult<Json<WorkerRuntimeRollout>> {
    validate_worker(&worker)?;
    state
        .database
        .worker_runtime_rollout(&worker, generation)?
        .map(Json)
        .ok_or_else(|| {
            ApiError(
                StatusCode::NOT_FOUND,
                "worker runtime rollout not found".into(),
            )
        })
}

async fn begin(
    State(state): State<App>,
    Path((worker, generation)): Path<(String, NonZeroU32)>,
    input: Result<Json<WorkerRuntimePlan>, JsonRejection>,
) -> ApiResult<Json<WorkerRuntimeRollout>> {
    validate_worker(&worker)?;
    let Json(plan) = input.map_err(rejected)?;
    validate_digest(&plan.previous_runtime_sha256)?;
    validate_digest(&plan.expected_runtime_sha256)?;
    if plan.previous_runtime_sha256 == plan.expected_runtime_sha256 {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "worker rollout must change the runtime identity".into(),
        ));
    }
    let recorded = state
        .database
        .worker_runtime_rollout(&worker, generation)?
        .is_some();
    require_known_worker(&state, &worker, recorded).await?;
    state
        .database
        .begin_worker_runtime_rollout(&worker, generation, &plan, now_ms())?
        .map(Json)
        .ok_or_else(conflict)
}

async fn finish(
    State(state): State<App>,
    Path((worker, generation)): Path<(String, NonZeroU32)>,
    input: Result<Json<WorkerRuntimeObservation>, JsonRejection>,
) -> ApiResult<Json<WorkerRuntimeRollout>> {
    validate_worker(&worker)?;
    let Json(observation) = input.map_err(rejected)?;
    validate_digest(&observation.observed_runtime_sha256)?;
    state
        .database
        .finish_worker_runtime_rollout(&worker, generation, &observation)?
        .map(Json)
        .ok_or_else(conflict)
}

async fn verify_drain(
    State(state): State<App>,
    Path((worker, generation)): Path<(String, NonZeroU32)>,
    input: Result<Json<WorkerDrainVerification>, JsonRejection>,
) -> ApiResult<Json<WorkerRuntimeRollout>> {
    validate_worker(&worker)?;
    let Json(verification) = input.map_err(rejected)?;
    validate_digest(&verification.observed_runtime_sha256)?;
    if !valid_name(&verification.evidence_id) {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "invalid worker drain verification evidence ID".into(),
        ));
    }
    state
        .database
        .verify_worker_runtime_drain(&worker, generation, &verification)?
        .map(Json)
        .ok_or_else(conflict)
}

fn validate_worker(name: &str) -> ApiResult<()> {
    if !valid_name(name) {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "invalid runtime worker name".into(),
        ));
    }
    Ok(())
}

fn validate_digest(digest: &str) -> ApiResult<()> {
    if digest.len() == 64
        && digest
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Ok(());
    }
    Err(ApiError(
        StatusCode::BAD_REQUEST,
        "worker runtime identity must be a lowercase SHA-256 digest".into(),
    ))
}

fn conflict() -> ApiError {
    ApiError(
        StatusCode::CONFLICT,
        "worker runtime rollout conflict".into(),
    )
}
