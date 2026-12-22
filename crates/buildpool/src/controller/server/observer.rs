use super::{ApiError, ApiResult, App, authentication_required, token_matches, unavailable};
use crate::{
    controller::{
        Database,
        database::{observer::Worker, timestamp_ms},
    },
    observer_telemetry::ObserverTelemetry,
    queue::now_ms,
};
use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::{Query, Request, State},
    http::{StatusCode, header::CACHE_CONTROL},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
};
use serde::Deserialize;
use subtle::ConstantTimeEq;

pub(super) struct Access {
    token: String,
    controller_id: String,
    telemetry: ObserverTelemetry,
}

impl Access {
    pub(super) fn new(token: String, database: &Database) -> Result<Self> {
        Ok(Self {
            token,
            controller_id: database.observer_id()?,
            telemetry: ObserverTelemetry::default(),
        })
    }
}

pub(super) fn validate_token(
    api_token: &str,
    maintenance_token: Option<&str>,
    observer_token: Option<&str>,
) -> Result<()> {
    if let Some(token) = observer_token {
        ensure!(
            token.len() >= 24 && token.bytes().all(|byte| byte.is_ascii_graphic()),
            "BUILDPOOL_OBSERVER_TOKEN must contain at least 24 printable non-whitespace characters"
        );
        ensure!(
            [Some(api_token), maintenance_token]
                .into_iter()
                .flatten()
                .all(|other| !bool::from(token.as_bytes().ct_eq(other.as_bytes()))),
            "BUILDPOOL_OBSERVER_TOKEN must differ from the controller's other tokens"
        );
    }
    Ok(())
}

pub(super) fn router(state: App) -> Router<App> {
    Router::new()
        .route("/v1/observer/snapshot", get(snapshot))
        .route("/v1/observer/telemetry", get(telemetry))
        .route_layer(middleware::from_fn_with_state(state, authorize))
}

pub(super) async fn collect(state: App, database: &Database) {
    if let Some(access) = &state.observer {
        access.telemetry.run(database, state.shutdown.clone()).await;
    }
}

async fn authorize(State(state): State<App>, request: Request, next: Next) -> Response {
    if state
        .observer
        .as_ref()
        .is_some_and(|access| token_matches(&request, &access.token))
    {
        next.run(request).await
    } else {
        authentication_required()
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Range {
    from_ms: i64,
    to_ms: i64,
}

impl Range {
    fn validate(&self) -> ApiResult<()> {
        const MAX_RANGE_MS: i64 = 31 * 24 * 60 * 60 * 1_000;
        if self.from_ms >= 0
            && self.from_ms < self.to_ms
            && self.to_ms.saturating_sub(self.from_ms) <= MAX_RANGE_MS
        {
            return Ok(());
        }
        Err(ApiError(
            StatusCode::BAD_REQUEST,
            "observer range must be positive and at most 31 days".into(),
        ))
    }
}

async fn snapshot(
    State(state): State<App>,
    Query(range): Query<Range>,
) -> ApiResult<impl IntoResponse> {
    range.validate()?;
    let access = state.observer.as_ref().ok_or_else(unavailable)?;
    let controller_id = access.controller_id.clone();
    let workers = access.telemetry.workers();
    let read = move |database: &Database| {
        let observed_at_ms = timestamp_ms(now_ms());
        let workers = workers
            .into_iter()
            .map(|worker| Worker::from_provider(worker, observed_at_ms))
            .collect();
        database.observer_snapshot(
            controller_id,
            observed_at_ms,
            range.from_ms,
            range.to_ms,
            workers,
        )
    };
    let snapshot = state
        .database
        .run(read)
        .await
        .context("reading observer snapshot")?;
    Ok(([(CACHE_CONTROL, "no-store")], Json(snapshot)))
}

async fn telemetry(
    State(state): State<App>,
    Query(range): Query<Range>,
) -> ApiResult<impl IntoResponse> {
    range.validate()?;
    let access = state.observer.as_ref().ok_or_else(unavailable)?;
    let view = access.telemetry.view(range.from_ms, range.to_ms);
    Ok(([(CACHE_CONTROL, "no-store")], Json(view)))
}
