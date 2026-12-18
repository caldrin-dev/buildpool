use super::{
    ControllerCapacity, ControllerConfig, Database, JobEvent, JobTimings, JobView, StorageResult,
    database::Claimed,
};
use crate::{Attempt, ContainerSource, Pool, Stats, queue::Ticket};
use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::{Path, Query, Request, State, rejection::JsonRejection},
    http::{HeaderMap, StatusCode, header::AUTHORIZATION},
    middleware::{self, Next},
    response::{
        IntoResponse, Response, Sse,
        sse::{Event, KeepAlive},
    },
    routing::get,
};
use futures::{
    Stream, StreamExt,
    stream::{self, FuturesUnordered},
};
use serde::Deserialize;
use std::{
    collections::{HashMap, VecDeque},
    convert::Infallible,
    net::SocketAddr,
    num::{NonZeroU32, NonZeroUsize},
    path::{Path as FsPath, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use subtle::ConstantTimeEq;
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;

mod fleet_runtime;
mod maintenance;
mod observer;
mod pull;
pub use pull::PullListener;
mod submission;

pub struct ServeOptions {
    pub address: SocketAddr,
    pub database: PathBuf,
    pub workspace_root: PathBuf,
    pub initial_config: String,
    pub dagger: PathBuf,
    pub token: String,
    pub max_in_flight: NonZeroUsize,
}

/// Persisted pause that must exist before a replacement can start serving.
#[derive(Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StartupPause {
    pub generation: NonZeroU32,
    pub paused_since_ms: i64,
    pub database_device: u64,
    pub database_inode: u64,
}

struct StateData {
    database: Database,
    root: PathBuf,
    dagger: PathBuf,
    pool: RwLock<Arc<Pool>>,
    max_in_flight: Mutex<NonZeroUsize>,
    token: String,
    maintenance_token: Option<String>,
    observer: Option<observer::Access>,
    pull_workers: Vec<String>,
    aws_identities: pull::AwsIdentities,
    shutdown: CancellationToken,
    active: Mutex<HashMap<i64, CancellationToken>>,
}

type App = Arc<StateData>;

pub async fn serve(options: ServeOptions) -> Result<()> {
    serve_with_maintenance(options, None).await
}

/// Serve the controller with a separate credential for deployment maintenance.
pub async fn serve_with_maintenance(
    options: ServeOptions,
    maintenance_token: Option<String>,
) -> Result<()> {
    serve_with_observer(options, maintenance_token, None, None).await
}

/// Start a replacement only with the expected drain still recorded in its database.
pub async fn serve_with_startup_pause(
    options: ServeOptions,
    maintenance_token: String,
    pause: StartupPause,
) -> Result<()> {
    serve_with_observer(options, Some(maintenance_token), Some(pause), None).await
}

/// Serve with optional, separately authenticated read-only monitoring routes.
pub async fn serve_with_observer(
    options: ServeOptions,
    maintenance_token: Option<String>,
    startup_pause: Option<StartupPause>,
    observer_token: Option<String>,
) -> Result<()> {
    serve_with_pull(
        options,
        maintenance_token,
        startup_pause,
        observer_token,
        None,
    )
    .await
}

/// Add a separate loopback listener for a private Tailscale Serve proxy.
pub async fn serve_with_pull(
    options: ServeOptions,
    maintenance_token: Option<String>,
    startup_pause: Option<StartupPause>,
    observer_token: Option<String>,
    pull: Option<PullListener>,
) -> Result<()> {
    ensure!(
        options.address.ip().is_loopback(),
        "controller must bind to a loopback address"
    );
    ensure!(
        options.token.len() >= 24 && options.token.bytes().all(|byte| byte.is_ascii_graphic()),
        "BUILDPOOL_API_TOKEN must contain at least 24 printable non-whitespace characters"
    );
    maintenance::validate_token(&options.token, maintenance_token.as_deref())?;
    observer::validate_token(
        &options.token,
        maintenance_token.as_deref(),
        observer_token.as_deref(),
    )?;
    ensure!(
        startup_pause.is_none() || maintenance_token.is_some(),
        "a startup pause requires BUILDPOOL_MAINTENANCE_TOKEN"
    );
    let root = options
        .workspace_root
        .canonicalize()
        .context("resolving controller workspace root")?;
    ensure!(
        root.is_dir(),
        "controller workspace root must be a directory"
    );
    let listener = tokio::net::TcpListener::bind(options.address).await?;
    let outbound = match pull {
        Some(config) => Some(
            config
                .bind(
                    &options.token,
                    maintenance_token.as_deref(),
                    observer_token.as_deref(),
                )
                .await?,
        ),
        None => None,
    };
    let address = listener.local_addr()?;
    let database = match startup_pause {
        Some(pause) => {
            Database::open_for_startup(&options.database, &options.initial_config, pause)?
        }
        None => Database::open(&options.database, &options.initial_config)?,
    };
    let config = database.config()?;
    let max_in_flight = database.max_in_flight()?.unwrap_or(options.max_in_flight);
    let observer = observer_token
        .map(|token| observer::Access::new(token, &database))
        .transpose()?;
    let pool = Pool::managed(
        &config.toml,
        database.clone(),
        options.dagger.clone(),
        &root,
    )?;
    let aws_identities = outbound
        .as_ref()
        .map(pull::Bound::aws_identities)
        .unwrap_or_default();
    aws_identities.check(pool.aws_config())?;
    let state = Arc::new(StateData {
        pool: RwLock::new(Arc::new(pool)),
        database,
        max_in_flight: Mutex::new(max_in_flight),
        root,
        dagger: options.dagger,
        token: options.token,
        maintenance_token,
        observer,
        pull_workers: outbound
            .as_ref()
            .map(pull::Bound::names)
            .unwrap_or_default(),
        aws_identities,
        shutdown: CancellationToken::new(),
        active: Mutex::new(HashMap::new()),
    });
    state.pool.read().await.start_readiness();
    let router = router(state.clone());

    let signal = tokio::spawn({
        let stop = state.shutdown.clone();
        async move {
            if let Err(error) = wait_signal().await {
                eprintln!("buildpool: controller signal error: {error:#}");
            }
            stop.cancel();
        }
    });
    let scheduler = async {
        let result = schedule(state.clone()).await;
        state.shutdown.cancel();
        result
    };
    let http = async {
        let result = axum::serve(listener, router)
            .with_graceful_shutdown(state.shutdown.clone().cancelled_owned())
            .await;
        state.shutdown.cancel();
        result
    };
    eprintln!("buildpool: controller listening on {address}");
    let (http, scheduler, (), (), worker_http) = tokio::join!(
        http,
        scheduler,
        reconcile(state.clone()),
        observer::collect(state.clone()),
        pull::serve(state.clone(), outbound),
    );
    signal.abort();
    scheduler?;
    worker_http?;
    http?;
    Ok(())
}

fn router(state: App) -> Router {
    let router = Router::new()
        .route("/v1/jobs", get(list_jobs).post(submission::submit))
        .route(
            "/v1/storage-jobs",
            axum::routing::post(submission::submit_storage),
        )
        .route("/v1/submissions", get(submission::supports_replay))
        .route(
            "/v1/submissions/job/{key}",
            get(submission::lookup).delete(submission::cancel),
        )
        .route(
            "/v1/submissions/workspace",
            axum::routing::post(submission::submit_keyed),
        )
        .route(
            "/v1/submissions/storage",
            axum::routing::post(submission::submit_storage_keyed),
        )
        .route("/v1/jobs/{id}", get(get_job).delete(cancel))
        .route("/v1/jobs/{id}/result", get(get_result))
        .route("/v1/jobs/{id}/events", get(events))
        .route("/v1/jobs/{id}/logs", get(logs))
        .route("/v1/jobs/{id}/attempts", get(attempts))
        .route("/v1/jobs/{id}/timings", get(timings))
        .route("/v1/stats", get(stats))
        .route("/v1/config", get(get_config).put(put_config))
        .route("/v1/capacity", get(get_capacity).put(put_capacity))
        .route_layer(middleware::from_fn_with_state(state.clone(), authorize))
        .merge(maintenance::router(state.clone()));
    if state.observer.is_some() {
        router.merge(observer::router(state.clone()))
    } else {
        router
    }
    .with_state(state)
}

async fn wait_signal() -> Result<()> {
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        result = tokio::signal::ctrl_c() => result?,
        _ = terminate.recv() => {}
    }
    Ok(())
}

async fn authorize(State(state): State<App>, request: Request, next: Next) -> Response {
    if token_matches(&request, &state.token) {
        next.run(request).await
    } else {
        authentication_required()
    }
}

fn token_matches(request: &Request, expected: &str) -> bool {
    request
        .headers()
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|header| header.strip_prefix("Bearer "))
        .is_some_and(|token| bool::from(token.as_bytes().ct_eq(expected.as_bytes())))
}

fn authentication_required() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        [(axum::http::header::WWW_AUTHENTICATE, "Bearer")],
        Json(serde_json::json!({"error":"controller authentication required"})),
    )
        .into_response()
}

struct ApiError(StatusCode, String);
type ApiResult<T> = std::result::Result<T, ApiError>;

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(serde_json::json!({"error": self.1}))).into_response()
    }
}

impl From<anyhow::Error> for ApiError {
    fn from(error: anyhow::Error) -> Self {
        eprintln!("buildpool: controller error: {error:#}");
        Self(
            StatusCode::INTERNAL_SERVER_ERROR,
            "controller operation failed".into(),
        )
    }
}

fn invalid(error: anyhow::Error) -> ApiError {
    ApiError(StatusCode::BAD_REQUEST, format!("{error:#}"))
}
fn rejected(rejection: JsonRejection) -> ApiError {
    invalid(anyhow::anyhow!(rejection.body_text()))
}
fn not_found() -> ApiError {
    ApiError(StatusCode::NOT_FOUND, "job not found".into())
}

fn scoped(root: &FsPath, path: &FsPath) -> Result<PathBuf> {
    let absolute = if path.is_absolute() {
        path.to_owned()
    } else {
        root.join(path)
    };
    let resolved = absolute
        .canonicalize()
        .with_context(|| format!("resolving {}", absolute.display()))?;
    ensure!(
        resolved.starts_with(root),
        "{} is outside the controller workspace root",
        resolved.display()
    );
    Ok(resolved)
}

fn prepare(state: &StateData, pool: &Pool, submission: &mut super::StoredSubmission) -> Result<()> {
    submission.job.source = scoped(&state.root, &submission.job.source)?;
    if let ContainerSource::DockerContext(path) = &mut submission.job.container {
        *path = scoped(&state.root, path)?;
    }
    if let Some(output) = &mut submission.job.output {
        let parent = output
            .destination
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| FsPath::new("."));
        let parent = scoped(&state.root, parent)?;
        output.destination = parent.join(
            output
                .destination
                .file_name()
                .context("output file name is required")?,
        );
        ensure!(
            !state
                .database
                .internal_paths()
                .contains(&output.destination),
            "output destination is reserved for controller state"
        );
    }
    pool.prepare(&mut submission.job, &submission.options)?;
    if let Some(storage) = &submission.storage {
        pool.storage_transfer(
            &storage.source,
            storage.output.as_ref(),
            &submission.options,
        )?;
        if let Some(output) = &storage.output {
            crate::dagger::validate_output_path(&submission.job, &output.path)?;
        }
    }
    Ok(())
}

#[derive(Deserialize)]
struct List {
    before: Option<i64>,
    limit: Option<u32>,
}

async fn list_jobs(
    State(state): State<App>,
    Query(query): Query<List>,
) -> ApiResult<Json<Vec<JobView>>> {
    Ok(Json(state.database.list(
        query.before,
        query.limit.unwrap_or(100).clamp(1, 1000),
    )?))
}

async fn get_job(State(state): State<App>, Path(id): Path<i64>) -> ApiResult<Json<JobView>> {
    Ok(Json(state.database.job(id)?.ok_or_else(not_found)?))
}

async fn get_result(
    State(state): State<App>,
    Path(id): Path<i64>,
) -> ApiResult<Json<StorageResult>> {
    let view = state.database.job(id)?.ok_or_else(not_found)?;
    Ok(Json(state.database.result(id)?.ok_or_else(|| {
        ApiError(
            StatusCode::CONFLICT,
            format!("no command result for job {id} ({})", view.status),
        )
    })?))
}

async fn cancel(State(state): State<App>, Path(id): Path<i64>) -> ApiResult<Json<JobView>> {
    let job = state.database.cancel(id)?.ok_or_else(not_found)?;
    signal_cancellation(&state, &job)?;
    Ok(Json(job))
}

fn signal_cancellation(state: &StateData, job: &JobView) -> ApiResult<()> {
    if job.status == "cancelling"
        && let Some(cancel) = state.active.lock().map_err(|_| unavailable())?.get(&job.id)
    {
        cancel.cancel();
    }
    Ok(())
}

fn unavailable() -> ApiError {
    ApiError(
        StatusCode::INTERNAL_SERVER_ERROR,
        "controller state unavailable".into(),
    )
}

async fn get_capacity(State(state): State<App>) -> ApiResult<Json<ControllerCapacity>> {
    let max_in_flight = *state.max_in_flight.lock().map_err(|_| unavailable())?;
    Ok(Json(ControllerCapacity { max_in_flight }))
}

async fn put_capacity(
    State(state): State<App>,
    body: Result<Json<ControllerCapacity>, JsonRejection>,
) -> ApiResult<Json<ControllerCapacity>> {
    let Json(capacity) = body.map_err(rejected)?;
    let mut limit = state.max_in_flight.lock().map_err(|_| unavailable())?;
    state.database.set_max_in_flight(capacity.max_in_flight)?;
    *limit = capacity.max_in_flight;
    state.database.notify().notify_waiters();
    Ok(Json(capacity))
}

async fn get_config(State(state): State<App>) -> ApiResult<Json<ControllerConfig>> {
    Ok(Json(state.database.config()?))
}

async fn put_config(
    State(state): State<App>,
    body: Result<Json<ControllerConfig>, JsonRejection>,
) -> ApiResult<Json<ControllerConfig>> {
    let Json(config) = body.map_err(rejected)?;
    let replacement = Pool::managed(
        &config.toml,
        state.database.clone(),
        state.dagger.clone(),
        &state.root,
    )
    .map_err(invalid)?;
    // Without this, AWS tickets would count as demand that no lease can serve.
    state
        .aws_identities
        .check(replacement.aws_config())
        .map_err(invalid)?;
    let mut pool = state.pool.write().await;
    let updated = state
        .database
        .replace_config(config.version, &config.toml)?
        .ok_or_else(|| {
            ApiError(
                StatusCode::CONFLICT,
                "config version changed, jobs are active, or an enrolled fleet was removed".into(),
            )
        })?;
    *pool = Arc::new(replacement);
    pool.start_readiness();
    Ok(Json(updated))
}

async fn attempts(State(state): State<App>, Path(id): Path<i64>) -> ApiResult<Json<Vec<Attempt>>> {
    state.database.job(id)?.ok_or_else(not_found)?;
    Ok(Json(state.database.attempts(id)?))
}

async fn timings(State(state): State<App>, Path(id): Path<i64>) -> ApiResult<Json<JobTimings>> {
    Ok(Json(state.database.timings(id)?.ok_or_else(not_found)?))
}

#[derive(Deserialize)]
struct StatsQuery {
    since_seconds: Option<u64>,
}

async fn stats(
    State(state): State<App>,
    Query(query): Query<StatsQuery>,
) -> ApiResult<Json<Stats>> {
    let pool = state.pool.read().await;
    Ok(Json(pool.stats(Duration::from_secs(
        query.since_seconds.unwrap_or(86_400),
    ))?))
}

#[derive(Deserialize)]
struct EventQuery {
    after: Option<i64>,
}

struct Watch {
    cursor: i64,
    buffer: VecDeque<JobEvent>,
    state: App,
    job: i64,
}

async fn logs(
    State(state): State<App>,
    Path(id): Path<i64>,
    Query(query): Query<EventQuery>,
) -> ApiResult<Json<super::LogPage>> {
    let after = query.after.unwrap_or_default();
    if after < 0 {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "invalid log cursor".into(),
        ));
    }
    let job = state.database.job(id)?.ok_or_else(not_found)?;
    Ok(Json(state.database.logs(&job, after)?))
}

async fn events(
    State(state): State<App>,
    Path(id): Path<i64>,
    Query(query): Query<EventQuery>,
    headers: HeaderMap,
) -> ApiResult<Sse<impl Stream<Item = std::result::Result<Event, Infallible>>>> {
    state.database.job(id)?.ok_or_else(not_found)?;
    let header = headers
        .get("last-event-id")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<i64>().ok())
        .unwrap_or(0);
    let watch = Watch {
        cursor: header.max(query.after.unwrap_or(0)),
        buffer: VecDeque::new(),
        state,
        job: id,
    };
    Ok(Sse::new(stream::unfold(watch, next_event)).keep_alive(KeepAlive::default()))
}

async fn next_event(mut watch: Watch) -> Option<(std::result::Result<Event, Infallible>, Watch)> {
    loop {
        if let Some(event) = watch.buffer.pop_front() {
            watch.cursor = event.id;
            let message = Event::default()
                .id(event.id.to_string())
                .event(event.kind.clone())
                .json_data(&event)
                .ok()?;
            return Some((Ok(message), watch));
        }
        let notified = watch.state.database.notify().notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let job = watch.state.database.job(watch.job).ok()??;
        watch.buffer = watch
            .state
            .database
            .changes(watch.job, watch.cursor)
            .ok()?
            .into();
        if !watch.buffer.is_empty() {
            continue;
        }
        if job.is_terminal() {
            return None;
        }
        tokio::select! {
            _ = watch.state.shutdown.cancelled() => return None,
            _ = &mut notified => {}
        }
    }
}

fn claim_with_capacity(state: &StateData, in_flight: usize) -> Result<Option<Claimed>> {
    // Hold the same lock as the API writer so a lower limit takes effect
    // before the next claim. Existing work can finish under the new limit.
    let limit = state
        .max_in_flight
        .lock()
        .map_err(|_| anyhow::anyhow!("controller capacity lock poisoned"))?;
    if in_flight >= limit.get() {
        return Ok(None);
    }
    state.database.claim_limited(limit.get())
}

async fn schedule(state: App) -> Result<()> {
    let mut jobs = FuturesUnordered::new();
    let mut tick = tokio::time::interval(Duration::from_millis(250));
    loop {
        state.database.expire_pull(crate::queue::now_ms)?;
        while !state.shutdown.is_cancelled() {
            let Some(claim) = claim_with_capacity(&state, jobs.len())? else {
                break;
            };
            let token = state.shutdown.child_token();
            state
                .active
                .lock()
                .map_err(|_| anyhow::anyhow!("active job map poisoned"))?
                .insert(claim.id, token.clone());
            jobs.push(execute(state.clone(), claim, token));
        }
        tokio::select! {
            _ = state.shutdown.cancelled() => break,
            _ = state.database.notify().notified() => {},
            _ = tick.tick() => {},
            Some(result) = jobs.next(), if !jobs.is_empty() => { result?; }
        }
    }
    while let Some(result) = jobs.next().await {
        result?;
    }
    Ok(())
}

async fn execute(state: App, mut claim: Claimed, cancel: CancellationToken) -> Result<()> {
    let pool = state.pool.read().await.clone();
    let current = state
        .database
        .job(claim.id)?
        .context("claimed job disappeared")?;
    if current.status == "cancelling" {
        cancel.cancel();
    }
    let outcome = async {
        prepare(&state, &pool, &mut claim.job)?;
        let transfer = claim
            .job
            .storage
            .as_ref()
            .map(|storage| {
                pool.storage_transfer(&storage.source, storage.output.as_ref(), &claim.job.options)
            })
            .transpose()?;
        let ticket = Ticket::managed(
            state.database.clone(),
            claim.id,
            claim.request,
            claim.paused_queue_ms,
        );
        pool.run_ticket(claim.job.job, claim.job.options, &ticket, &cancel, transfer)
            .await
    }
    .await;
    let finished = state
        .database
        .finish(claim.id, outcome, state.shutdown.is_cancelled());
    state
        .active
        .lock()
        .map_err(|_| anyhow::anyhow!("active job map poisoned"))?
        .remove(&claim.id);
    finished
}

async fn reconcile(state: App) {
    let mut tick = tokio::time::interval(Duration::from_secs(5));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = state.shutdown.cancelled() => return,
            _ = tick.tick() => {}
        }
        if let Err(error) = state.database.expire_queued_spot(crate::queue::now_ms()) {
            eprintln!("buildpool: expiring queued Spot jobs failed: {error:#}");
        }
        tokio::select! {
            _ = state.shutdown.cancelled() => return,
            result = async { state.pool.read().await.reconcile().await } =>
                if let Err(error) = result { eprintln!("buildpool: controller reconciliation failed: {error:#}"); }
        }
    }
}

#[cfg(test)]
mod tests;
