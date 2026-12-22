use super::{
    super::fleet_runtime::{FleetRuntimePlan, FleetRuntimeStatus},
    ApiError, ApiResult, App, rejected,
};
use crate::{
    aws::LaunchTemplate,
    config::{instance_id, valid_name},
    controller::WorkerRuntimeOutcome,
};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, Query, State, rejection::JsonRejection},
    http::StatusCode,
    routing::{get, post, put},
};
use serde::Deserialize;
use std::num::NonZeroU32;

pub(super) fn router() -> Router<App> {
    Router::new()
        .route("/v1/maintenance/fleets/{fleet}", get(status))
        .route(
            "/v1/maintenance/fleets/{fleet}/capabilities",
            get(capabilities),
        )
        .route(
            "/v1/maintenance/fleets/{fleet}/{generation}",
            put(begin).post(finish).layer(DefaultBodyLimit::max(1024)),
        )
        .route(
            "/v1/maintenance/fleets/{fleet}/{generation}/members/{instance}",
            post(approve).layer(DefaultBodyLimit::max(1024)),
        )
        .route(
            "/v1/maintenance/fleets/{fleet}/{generation}/capacity",
            post(capacity).layer(DefaultBodyLimit::max(1024)),
        )
        .route(
            "/v1/maintenance/fleets/{fleet}/{generation}/retire/{instance}",
            get(retirement_status)
                .post(retirement)
                .layer(DefaultBodyLimit::max(1024)),
        )
}

async fn capabilities(
    State(state): State<App>,
    Path(fleet): Path<String>,
) -> ApiResult<Json<serde_json::Value>> {
    validate_name(&fleet)?;
    let pool = state.current_pool().await;
    let (name, group) = pool.fleet_group(&fleet).await?.ok_or_else(unknown)?;
    if state
        .database
        .run(move |db| db.fleet_runtime_status(&name))
        .await?
        .is_none()
        || !group.counts_instances
    {
        return Err(unknown());
    }
    Ok(Json(serde_json::json!({
        "controller_owned_replacement": true,
        "retirement_status": true
    })))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CapacityRequest {
    reserve: bool,
}

async fn capacity(
    State(state): State<App>,
    Path((fleet, generation)): Path<(String, NonZeroU32)>,
    input: Result<Json<CapacityRequest>, JsonRejection>,
) -> ApiResult<Json<serde_json::Value>> {
    validate_name(&fleet)?;
    let Json(request) = input.map_err(rejected)?;
    let pool = state.current_pool().await;
    let maximum = pool.fleet_capacity_limit(&fleet).ok_or_else(unknown)?;
    let (name, group) = pool.fleet_group(&fleet).await?.ok_or_else(unknown)?;
    let reserved = state
        .database
        .run(move |db| {
            let _pool = pool;
            db.reserve_fleet_capacity(&name, generation, request.reserve, &group, maximum)
        })
        .await?;
    Ok(Json(
        serde_json::json!({"generation":generation,"reserved":reserved}),
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RetirementRequest {
    worker_generation: NonZeroU32,
    spare_instance_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RetirementStatusQuery {
    worker_generation: NonZeroU32,
}

async fn retirement_status(
    State(state): State<App>,
    Path((fleet, generation, instance)): Path<(String, NonZeroU32, String)>,
    Query(query): Query<RetirementStatusQuery>,
) -> ApiResult<Json<serde_json::Value>> {
    validate_name(&fleet)?;
    if !instance_id(&instance) {
        return Err(invalid("invalid fleet retirement instance ID"));
    }
    let pool = state.current_pool().await;
    let group = pool
        .fleet_group_name(&fleet)
        .ok_or_else(unknown)?
        .to_owned();
    let retiring = instance.clone();
    let rejected = state
        .database
        .run(move |db| {
            db.fleet_retirement_rejected(&group, generation, &retiring, query.worker_generation)
        })
        .await?;
    Ok(Json(serde_json::json!({
        "generation": generation,
        "instance_id": instance,
        "worker_generation": query.worker_generation,
        "definitively_rejected": rejected,
    })))
}

async fn retirement(
    State(state): State<App>,
    Path((fleet, generation, instance)): Path<(String, NonZeroU32, String)>,
    input: Result<Json<RetirementRequest>, JsonRejection>,
) -> ApiResult<Json<serde_json::Value>> {
    validate_name(&fleet)?;
    let Json(request) = input.map_err(rejected)?;
    if !instance_id(&instance) || !instance_id(&request.spare_instance_id) {
        return Err(invalid("invalid fleet retirement instance ID"));
    }
    let pool = state.current_pool().await;
    let maximum = pool.fleet_capacity_limit(&fleet).ok_or_else(unknown)?;
    let (name, group) = pool.fleet_group(&fleet).await?.ok_or_else(unknown)?;
    let retiring = instance.clone();
    let requested = group.desired <= maximum
        && state
            .database
            .run(move |db| {
                let _pool = pool;
                db.request_fleet_retirement(
                    &name,
                    generation,
                    &group,
                    &retiring,
                    request.worker_generation,
                    &request.spare_instance_id,
                )
            })
            .await?;
    Ok(Json(serde_json::json!({
        "generation":generation, "instance_id":instance, "retirement_requested":requested
    })))
}

async fn status(
    State(state): State<App>,
    Path(fleet): Path<String>,
) -> ApiResult<Json<Option<FleetRuntimeStatus>>> {
    validate_name(&fleet)?;
    let pool = state.current_pool().await;
    let group = pool
        .fleet_group_name(&fleet)
        .ok_or_else(unknown)?
        .to_owned();
    Ok(Json(
        state
            .database
            .run(move |db| db.fleet_runtime_status(&group))
            .await?,
    ))
}

async fn begin(
    State(state): State<App>,
    Path((fleet, generation)): Path<(String, NonZeroU32)>,
    input: Result<Json<FleetRuntimePlan>, JsonRejection>,
) -> ApiResult<Json<FleetRuntimeStatus>> {
    validate_name(&fleet)?;
    let Json(plan) = input.map_err(rejected)?;
    validate_digest(&plan.current_runtime_sha256)?;
    if let Some(candidate) = &plan.candidate_runtime_sha256 {
        validate_digest(candidate)?;
        if candidate == &plan.current_runtime_sha256 {
            return Err(invalid(
                "candidate fleet runtime must differ from the current runtime",
            ));
        }
    }
    let pool = state.current_pool().await;
    let (name, group) = pool.fleet_group(&fleet).await?.ok_or_else(unknown)?;
    state
        .database
        .run(move |db| {
            let _pool = pool;
            db.start_fleet_runtime(&name, generation, &plan, &group.members)
        })
        .await?
        .map(Json)
        .ok_or_else(conflict)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FleetFinish {
    outcome: WorkerRuntimeOutcome,
}

async fn finish(
    State(state): State<App>,
    Path((fleet, generation)): Path<(String, NonZeroU32)>,
    input: Result<Json<FleetFinish>, JsonRejection>,
) -> ApiResult<Json<FleetRuntimeStatus>> {
    validate_name(&fleet)?;
    let Json(input) = input.map_err(rejected)?;
    let pool = state.current_pool().await;
    let group = pool
        .fleet_group_name(&fleet)
        .ok_or_else(unknown)?
        .to_owned();
    state
        .database
        .run(move |db| {
            let _pool = pool;
            db.settle_fleet_runtime(
                &group,
                generation,
                input.outcome == WorkerRuntimeOutcome::Activate,
            )
        })
        .await?
        .map(Json)
        .ok_or_else(conflict)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FleetProof {
    observed_runtime_sha256: String,
    launch_template: LaunchTemplate,
}

async fn approve(
    State(state): State<App>,
    Path((fleet, generation, instance)): Path<(String, NonZeroU32, String)>,
    input: Result<Json<FleetProof>, JsonRejection>,
) -> ApiResult<StatusCode> {
    validate_name(&fleet)?;
    if !instance_id(&instance) {
        return Err(invalid("invalid fleet instance ID"));
    }
    let Json(proof) = input.map_err(rejected)?;
    validate_digest(&proof.observed_runtime_sha256)?;
    let pool = state.current_pool().await;
    let (name, group) = pool.fleet_group(&fleet).await?.ok_or_else(unknown)?;
    let member = group
        .members
        .iter()
        .find(|member| member.id == instance)
        .cloned()
        .ok_or_else(unknown)?;
    if !state
        .database
        .run(move |db| {
            let _pool = pool;
            db.approve_fleet_member(
                &name,
                generation,
                &member,
                &proof.launch_template,
                &proof.observed_runtime_sha256,
            )
        })
        .await?
    {
        return Err(conflict());
    }
    Ok(StatusCode::NO_CONTENT)
}

fn validate_name(name: &str) -> ApiResult<()> {
    if !valid_name(name) {
        return Err(invalid("invalid fleet name"));
    }
    Ok(())
}

fn validate_digest(digest: &str) -> ApiResult<()> {
    if digest.len() != 64
        || !digest
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(invalid(
            "fleet runtime identity must be a lowercase SHA-256 digest",
        ));
    }
    Ok(())
}

fn invalid(message: &str) -> ApiError {
    ApiError(StatusCode::BAD_REQUEST, message.into())
}

fn unknown() -> ApiError {
    ApiError(StatusCode::NOT_FOUND, "unknown fleet or member".into())
}

fn conflict() -> ApiError {
    ApiError(StatusCode::CONFLICT, "fleet runtime conflict".into())
}
