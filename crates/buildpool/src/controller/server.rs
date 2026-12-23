use super::database::{Locked, is_locked};
use super::{
    AsyncDatabase, ControllerCapacity, ControllerConfig, Database, JobEvent, JobTimings, JobView,
    StorageResult,
};
use crate::{Attempt, ContainerSource, Pool, Stats, queue::JobLimit};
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
use futures::{Stream, stream};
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
use tokio::{
    runtime::Handle,
    sync::{OwnedRwLockReadGuard, RwLock},
};
use tokio_util::sync::CancellationToken;

mod fleet_runtime;
mod maintenance;
mod observer;
mod pull;
pub use pull::PullListener;
mod scheduler;
use scheduler::background;
mod submission;

pub struct ServeOptions {
    pub address: SocketAddr,
    pub database: PathBuf,
    pub workspace_root: PathBuf,
    pub initial_config: String,
    pub dagger: PathBuf,
    pub token: String,
    /// The most jobs that have a slot at once, and the most of each kind that wait for one.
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
    database: AsyncDatabase,
    root: PathBuf,
    dagger: PathBuf,
    pool: Arc<RwLock<Arc<Pool>>>,
    /// Held during database work, so lock it only inside such work.
    max_in_flight: JobLimit,
    token: String,
    maintenance_token: Option<String>,
    observer: Option<observer::Access>,
    pull_workers: Vec<String>,
    aws_identities: pull::AwsIdentities,
    shutdown: CancellationToken,
    active: Mutex<HashMap<i64, CancellationToken>>,
}

type App = Arc<StateData>;

impl StateData {
    /// The configuration cannot be replaced while this guard lives. Move it into the database
    /// work that depends on it: a disconnected client drops everything the handler still holds.
    async fn current_pool(&self) -> OwnedRwLockReadGuard<Arc<Pool>> {
        self.pool.clone().read_owned().await
    }
}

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
        pool: Arc::new(RwLock::new(Arc::new(pool))),
        database: AsyncDatabase::new(database),
        max_in_flight: Arc::new(Mutex::new(max_in_flight)),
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
    run(state, listener, outbound).await
}

/// Serve until shutdown, then return once every job and all started database work has ended.
async fn run(
    state: App,
    listener: tokio::net::TcpListener,
    outbound: Option<pull::Bound>,
) -> Result<()> {
    let address = listener.local_addr()?;
    state.current_pool().await.start_readiness(&state.database);
    let router = router(state.clone());

    let signal = tokio::spawn({
        let stop = state.shutdown.clone();
        async move {
            if let Err(error) = wait_signal().await {
                crate::log_line!("buildpool: controller signal error: {error:#}");
            }
            stop.cancel();
        }
    });
    // Background work outlives this future, so dropping this one must stop it.
    let _stop = state.shutdown.clone().drop_guard();
    let http = async {
        let result = axum::serve(listener, router)
            .with_graceful_shutdown(state.shutdown.clone().cancelled_owned())
            .await;
        state.shutdown.cancel();
        result
    };
    crate::log_line!("buildpool: controller listening on {address}");
    // Ending the controller's own jobs can outlast a pull lease, so agents can
    // renew and complete theirs until that is done. Their connections outlive
    // this future too, so dropping it must also stop them.
    let pull_stop = CancellationToken::new();
    let _pull_stop = pull_stop.clone().drop_guard();
    let own = async {
        let ended = tokio::join!(http, background(state.clone()));
        pull_stop.cancel();
        ended
    };
    let agents = pull::serve(state.clone(), outbound, pull_stop.clone());
    let expiry = scheduler::expire_while_stopping(&state, &pull_stop);
    let ((http, background), worker_http, ()) = tokio::join!(own, agents, expiry);
    signal.abort();
    state.current_pool().await.finish_refreshes().await;
    // The scheduler has ended, so it no longer repeats the releases that failed.
    let released = state
        .database
        .run(|db| db.repeat_releases(None).transpose())
        .await;
    if let Err(error) = released {
        crate::log_line!("buildpool: repeating failed slot releases failed: {error:#}");
    }
    state.database.finish().await;
    background?;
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
        // The database logs a lockout itself. Agents repeat a request after any 5xx status, and
        // so do the commands that use `Link`, for up to 60 seconds. Others see this error.
        if is_locked(&error) {
            return Self(StatusCode::SERVICE_UNAVAILABLE, Locked.to_string());
        }
        crate::log_line!("buildpool: controller error: {error:#}");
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

fn prepare(
    state: &StateData,
    database: &Database,
    pool: &Pool,
    submission: &mut super::StoredSubmission,
) -> Result<()> {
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
            !database.internal_paths().contains(&output.destination),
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
    Ok(Json(
        state
            .database
            .run(move |db| db.list(query.before, query.limit.unwrap_or(100).clamp(1, 1000)))
            .await?,
    ))
}

async fn get_job(State(state): State<App>, Path(id): Path<i64>) -> ApiResult<Json<JobView>> {
    Ok(Json(
        state
            .database
            .run(move |db| db.job(id))
            .await?
            .ok_or_else(not_found)?,
    ))
}

async fn get_result(
    State(state): State<App>,
    Path(id): Path<i64>,
) -> ApiResult<Json<StorageResult>> {
    let view = state
        .database
        .run(move |db| db.job(id))
        .await?
        .ok_or_else(not_found)?;
    Ok(Json(
        state
            .database
            .run(move |db| db.result(id))
            .await?
            .ok_or_else(|| {
                ApiError(
                    StatusCode::CONFLICT,
                    format!("no command result for job {id} ({})", view.status),
                )
            })?,
    ))
}

async fn cancel(State(state): State<App>, Path(id): Path<i64>) -> ApiResult<Json<JobView>> {
    let app = state.clone();
    state
        .database
        .run(move |db| {
            let job = db.cancel(id)?.ok_or_else(not_found)?;
            signal_cancellation(&app, &job)?;
            Ok(Json(job))
        })
        .await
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
    let app = state.clone();
    state
        .database
        .run(move |_| {
            let max_in_flight = *app.max_in_flight.lock().map_err(|_| unavailable())?;
            Ok(Json(ControllerCapacity { max_in_flight }))
        })
        .await
}

async fn put_capacity(
    State(state): State<App>,
    body: Result<Json<ControllerCapacity>, JsonRejection>,
) -> ApiResult<Json<ControllerCapacity>> {
    let Json(capacity) = body.map_err(rejected)?;
    let app = state.clone();
    state
        .database
        .run(move |db| {
            let mut limit = app.max_in_flight.lock().map_err(|_| unavailable())?;
            db.set_max_in_flight(capacity.max_in_flight)?;
            *limit = capacity.max_in_flight;
            db.notify().notify_waiters();
            Ok(Json(capacity))
        })
        .await
}

async fn get_config(State(state): State<App>) -> ApiResult<Json<ControllerConfig>> {
    Ok(Json(state.database.run(move |db| db.config()).await?))
}

async fn put_config(
    State(state): State<App>,
    body: Result<Json<ControllerConfig>, JsonRejection>,
) -> ApiResult<Json<ControllerConfig>> {
    let Json(config) = body.map_err(rejected)?;
    let app = state.clone();
    let (config, replacement) = state
        .database
        .run(move |db| {
            let pool = Pool::managed(&config.toml, db.clone(), app.dagger.clone(), &app.root)
                .map_err(invalid)?;
            // Without this, AWS tickets would count as demand that no lease can serve.
            app.aws_identities
                .check(pool.aws_config())
                .map_err(invalid)?;
            Ok::<_, ApiError>((config, pool))
        })
        .await?;
    let mut pool = state.pool.clone().write_owned().await;
    let database = state.database.clone();
    state
        .database
        .run(move |db| {
            let updated = db
                .replace_config(config.version, &config.toml)?
                .ok_or_else(|| {
                    ApiError(
                        StatusCode::CONFLICT,
                        "config version changed, jobs are active, or an enrolled fleet was removed"
                            .into(),
                    )
                })?;
            // No job is left, but a refresh one of them started may still act on the old config.
            Handle::current().block_on(pool.finish_refreshes());
            *pool = Arc::new(replacement);
            pool.start_readiness(&database);
            Ok(Json(updated))
        })
        .await
}

async fn attempts(State(state): State<App>, Path(id): Path<i64>) -> ApiResult<Json<Vec<Attempt>>> {
    state
        .database
        .run(move |db| db.job(id))
        .await?
        .ok_or_else(not_found)?;
    Ok(Json(state.database.run(move |db| db.attempts(id)).await?))
}

async fn timings(State(state): State<App>, Path(id): Path<i64>) -> ApiResult<Json<JobTimings>> {
    Ok(Json(
        state
            .database
            .run(move |db| db.timings(id))
            .await?
            .ok_or_else(not_found)?,
    ))
}

#[derive(Deserialize)]
struct StatsQuery {
    since_seconds: Option<u64>,
}

async fn stats(
    State(state): State<App>,
    Query(query): Query<StatsQuery>,
) -> ApiResult<Json<Stats>> {
    let since = Duration::from_secs(query.since_seconds.unwrap_or(86_400));
    let pool = state.current_pool().await;
    Ok(Json(state.database.run(move |_| pool.stats(since)).await?))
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
    let job = state
        .database
        .run(move |db| db.job(id))
        .await?
        .ok_or_else(not_found)?;
    Ok(Json(
        state.database.run(move |db| db.logs(&job, after)).await?,
    ))
}

async fn events(
    State(state): State<App>,
    Path(id): Path<i64>,
    Query(query): Query<EventQuery>,
    headers: HeaderMap,
) -> ApiResult<Sse<impl Stream<Item = std::result::Result<Event, Infallible>>>> {
    state
        .database
        .run(move |db| db.job(id))
        .await?
        .ok_or_else(not_found)?;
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
        let (id, cursor) = (watch.job, watch.cursor);
        let (job, changes) = watch
            .state
            .database
            .run(move |db| anyhow::Ok((db.job(id)?, db.changes(id, cursor)?)))
            .await
            .ok()?;
        let job = job?;
        watch.buffer = changes.into();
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

#[cfg(test)]
mod tests;
