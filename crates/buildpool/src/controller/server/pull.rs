use super::{ApiError, ApiResult, App, StateData, authentication_required, not_found, unavailable};
use crate::{
    Pool,
    config::valid_name,
    controller::{
        Admission, Database, EngineFault, SystemClock,
        pull::{Completion, Cut, Lease, LocalTicket, Poll, identifier},
    },
};
use anyhow::{Context, Result, bail, ensure};
use axum::{
    Extension, Json, Router,
    extract::{DefaultBodyLimit, Query, Request, State},
    http::{StatusCode, header::AUTHORIZATION},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::post,
};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    net::SocketAddr,
    num::{NonZeroU16, NonZeroUsize},
    sync::Arc,
};
use subtle::ConstantTimeEq;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

/// Only expose this listener to the tailnet. The administrative router stays separate.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PullListener {
    listen: SocketAddr,
    workers: Vec<Identity>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Identity {
    name: String,
    platform: String,
    slots: NonZeroU16,
    worker_sha256: String,
    submit_sha256: String,
    /// Deny by default: only an `aws` identity may lease AWS slots.
    #[serde(default)]
    placement: Placement,
    #[serde(default)]
    spot: bool,
}

#[derive(Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
enum Placement {
    #[default]
    Local,
    Aws,
}

impl Identity {
    fn market(&self) -> Option<crate::Market> {
        (self.placement == Placement::Aws).then_some(if self.spot {
            crate::Market::Spot
        } else {
            crate::Market::OnDemand
        })
    }
}

pub(super) struct Bound {
    pub(super) socket: TcpListener,
    workers: Vec<Arc<Identity>>,
}

impl Bound {
    pub(super) fn names(&self) -> Vec<String> {
        self.workers.iter().map(|id| id.name.clone()).collect()
    }

    pub(super) fn aws_identities(&self) -> AwsIdentities {
        AwsIdentities(
            self.workers
                .iter()
                .filter(|id| id.placement == Placement::Aws)
                .cloned()
                .collect(),
        )
    }
}

/// The policy's AWS identities, which the controller configuration must keep
/// able to serve at startup and on every replacement.
#[derive(Default)]
pub(super) struct AwsIdentities(Vec<Arc<Identity>>);

impl AwsIdentities {
    /// Fail when an AWS identity's agents could not drive a leased engine.
    pub(super) fn check(&self, aws: Option<&crate::config::AwsConfig>) -> Result<()> {
        for identity in &self.0 {
            let aws = aws.with_context(|| format!("{} requires [aws]", identity.name))?;
            crate::fleet::check_pull_endpoint(aws, &identity.platform, identity.spot)
                .with_context(|| format!("{} cannot lease AWS slots", identity.name))?;
        }
        Ok(())
    }
}

fn digest(value: &str) -> String {
    crate::digest_hex(&Sha256::digest(value.as_bytes()))
}

impl PullListener {
    pub(super) async fn bind(
        self,
        admin: &str,
        maintenance: Option<&str>,
        observer: Option<&str>,
    ) -> Result<Bound> {
        ensure!(
            self.listen.ip().is_loopback(),
            "pull listener requires loopback"
        );
        ensure!(!self.workers.is_empty(), "empty pull policy");
        let mut names = HashSet::new();
        let mut hashes: HashSet<_> = [Some(admin), maintenance, observer]
            .into_iter()
            .flatten()
            .map(digest)
            .collect();
        let mut workers = Vec::new();
        for mut worker in self.workers {
            ensure!(
                valid_name(&worker.name) && names.insert(worker.name.clone()),
                "invalid or duplicate pull worker"
            );
            // macOS guests run only on the agent's own Tart base, never on a
            // leased AWS slot, and a Mac runs at most two of them.
            match worker.platform.as_str() {
                "linux/arm64" | "linux/amd64" => {}
                "darwin/arm64" => {
                    ensure!(
                        worker.placement == Placement::Local,
                        "a darwin/arm64 pull worker must use local placement"
                    );
                    ensure!(
                        worker.slots.get() <= 2,
                        "a darwin/arm64 pull worker has at most two slots"
                    );
                }
                _ => bail!("unsupported pull platform"),
            }
            ensure!(
                !worker.spot || worker.placement == Placement::Aws,
                "only an AWS pull worker can use Spot capacity"
            );
            for hash in [&worker.worker_sha256, &worker.submit_sha256] {
                ensure!(
                    identifier(hash) && hashes.insert(hash.clone()),
                    "invalid or reused pull credential"
                );
            }
            // ':' cannot occur in a configured push worker name.
            worker.name = format!("pull:{}", worker.name);
            workers.push(Arc::new(worker));
        }
        Ok(Bound {
            socket: TcpListener::bind(self.listen).await?,
            workers,
        })
    }
}

/// Serve agents and submitters until `stop`. A controller that is shutting
/// down leases nothing, but still renews and completes the leases it gave out.
pub(super) async fn serve(
    app: App,
    listener: Option<Bound>,
    stop: CancellationToken,
) -> Result<()> {
    let Some(Bound { socket, workers }) = listener else {
        return Ok(());
    };
    let result = axum::serve(socket, routes(app.clone(), workers))
        .with_graceful_shutdown(stop.cancelled_owned())
        .await;
    app.shutdown.cancel();
    Ok(result?)
}

#[derive(Clone)]
struct Access {
    workers: Arc<[Arc<Identity>]>,
    worker_route: bool,
}

async fn authorize(State(access): State<Access>, mut request: Request, next: Next) -> Response {
    let mut values = request.headers().get_all(AUTHORIZATION).iter();
    let Some(token) = values
        .next()
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
    else {
        return authentication_required();
    };
    if values.next().is_some() || !identifier(token) {
        return authentication_required();
    }
    let hash = digest(token);
    let mut identity = None;
    for worker in access.workers.iter() {
        let expected = if access.worker_route {
            &worker.worker_sha256
        } else {
            &worker.submit_sha256
        };
        if bool::from(hash.as_bytes().ct_eq(expected.as_bytes())) {
            identity = Some(worker.clone());
        }
    }
    let Some(identity) = identity else {
        return authentication_required();
    };
    request.extensions_mut().insert(identity);
    next.run(request).await
}

fn routes(app: App, workers: Vec<Arc<Identity>>) -> Router {
    let access = Access {
        workers: workers.into(),
        worker_route: true,
    };
    let workers = Router::new()
        .route("/v1/worker/poll", post(poll))
        .route("/v1/worker/renew", post(renew))
        .route("/v1/worker/complete", post(complete))
        .route_layer(middleware::from_fn_with_state(access.clone(), authorize));
    Router::new()
        .route("/v1/local/submit", post(submit))
        .route("/v1/local/status", post(status))
        .route("/v1/local/cancel", post(cancel))
        .route_layer(middleware::from_fn_with_state(
            Access {
                worker_route: false,
                ..access
            },
            authorize,
        ))
        .merge(workers)
        .layer(DefaultBodyLimit::max(16384))
        .with_state(app)
}

fn check(valid: bool) -> ApiResult<()> {
    valid
        .then_some(())
        .ok_or_else(|| ApiError(StatusCode::BAD_REQUEST, "invalid pull request".into()))
}

impl Identity {
    fn ticket(&self, value: &LocalTicket) -> ApiResult<()> {
        check(
            identifier(&value.handle)
                && identifier(&value.digest)
                && self.platform == value.platform
                && (1..=86_400_000).contains(&value.wait_ms)
                // Only leased AWS slots need controller-signed egress.
                && value.egress.as_ref().is_none_or(|request| {
                    self.placement == Placement::Aws && request.validate().is_ok()
                }),
        )
    }

    fn slot(&self, session: &str, slot: u16) -> ApiResult<()> {
        check(identifier(session) && (1..=self.slots.get()).contains(&slot))
    }

    fn lease(&self, lease: &Lease) -> ApiResult<()> {
        self.ticket(&lease.ticket)?;
        self.slot(&lease.session, lease.slot)?;
        check(lease.job_id > 0 && identifier(&lease.token))
    }
}

type Principal = Extension<Arc<Identity>>;

async fn submit(
    State(app): State<App>,
    Extension(id): Principal,
    Json(ticket): Json<LocalTicket>,
) -> ApiResult<Json<i64>> {
    id.ticket(&ticket)?;
    // Held until the ticket is stored, so the signer it needs cannot be removed in between.
    let signing = match &ticket.egress {
        Some(_) => Some(app.current_pool().await),
        None => None,
    };
    if signing.as_ref().is_some_and(|pool| pool.egress().is_none()) {
        return Err(ApiError(
            StatusCode::UNPROCESSABLE_ENTITY,
            "this controller has no egress signing key for jobs that allow hosts".into(),
        ));
    }
    let submitted = app
        .database
        .run(move |db| {
            let _signing = signing;
            db.submit_local(&id.name, &ticket, id.market())
        })
        .await;
    match submitted {
        Ok(job) => Ok(Json(job)),
        Err(error) if error.is::<crate::controller::database::LocalConflict>() => Err(ApiError(
            StatusCode::CONFLICT,
            "ticket already in use".into(),
        )),
        Err(error) => Err(error.into()),
    }
}

#[derive(Deserialize)]
struct StatusQuery {
    #[serde(default)]
    detail: bool,
}

/// The bare status string, or with `?detail=true` the
/// [`LocalStatus`](crate::controller::pull::LocalStatus) object
/// that also says how the controller ended the job. Clients that predate it
/// never ask for the object.
async fn status(
    State(app): State<App>,
    Extension(id): Principal,
    Query(query): Query<StatusQuery>,
    Json(ticket): Json<LocalTicket>,
) -> ApiResult<Response> {
    id.ticket(&ticket)?;
    let status = app
        .database
        .run(move |db| db.local_status(&id.name, &ticket))
        .await?
        .ok_or_else(not_found)?;
    Ok(if query.detail {
        Json(status).into_response()
    } else {
        Json(status.status).into_response()
    })
}

async fn cancel(
    State(app): State<App>,
    Extension(id): Principal,
    Json(ticket): Json<LocalTicket>,
) -> ApiResult<Json<bool>> {
    id.ticket(&ticket)?;
    let job = app
        .database
        .run(move |db| db.local_job(&id.name, &ticket, true))
        .await?
        .ok_or_else(not_found)?;
    Ok(Json(matches!(
        job.status.as_str(),
        "cancelling" | "cancelled"
    )))
}

/// `limit` is the locked `max_in_flight`. Hold it until the claim is over: an
/// earlier try of the same poll has then either leased its job, or sees the
/// stop and leases none.
///
/// Room that is kept for waiting controller jobs is offered to them first. A slot one of them
/// can use then goes to it, however often agents poll, and the poll gets what is left.
fn admission(
    app: &StateData,
    (database, pool): (&Database, &Pool),
    limit: &NonZeroUsize,
    (worker, poll): (&str, &Poll),
    caller_gone: CancellationToken,
) -> Result<Admission> {
    let limit = limit.get();
    let stopping = app.shutdown.is_cancelled();
    let kept = if stopping || caller_gone.is_cancelled() {
        0
    } else {
        database.kept_room(worker, poll, limit)?
    };
    Ok(Admission {
        limit,
        served: kept > 0 && pool.serve_waiting(kept) > 0,
        stopping,
        caller_gone,
    })
}

async fn poll(
    State(app): State<App>,
    Extension(id): Principal,
    Json(poll): Json<Poll>,
) -> ApiResult<Json<Option<Lease>>> {
    id.slot(&poll.session, poll.slot)?;
    check(
        identifier(&poll.nonce)
            && id.platform == poll.platform
            && poll.remote == (id.placement == Placement::Aws),
    )?;
    // Axum drops this future when the agent disconnects, for example because its request timed
    // out during a stall. The agent then retries with the same nonce, which recovers a lease
    // claimed before it left and otherwise claims afresh.
    let caller_gone = CancellationToken::new();
    let _caller = caller_gone.clone().drop_guard();
    let state = app.clone();
    let pool = app.current_pool().await;
    if id.placement == Placement::Aws {
        return app
            .database
            .run(move |db| {
                let slots = id.slots.get();
                remote::claim(&state, db, &pool, &id.name, slots, &poll, caller_gone)
            })
            .await
            .map(Json);
    }
    app.database
        .run(move |db| {
            let limit = state.max_in_flight.lock().map_err(|_| unavailable())?;
            let admission = admission(&state, (db, &pool), &limit, (&id.name, &poll), caller_gone)?;
            Ok(Json(db.claim_pull(
                &id.name,
                &poll,
                admission,
                SystemClock,
            )?))
        })
        .await
}

/// Also while the controller stops: its successor honours the renewed lease.
async fn renew(
    State(app): State<App>,
    Extension(id): Principal,
    Json(lease): Json<Lease>,
) -> ApiResult<Json<bool>> {
    id.lease(&lease)?;
    Ok(Json(
        app.database
            .run(move |db| db.renew_pull(&id.name, &lease, SystemClock))
            .await?,
    ))
}

#[derive(Deserialize)]
struct CompleteQuery {
    engine: Option<String>,
    ended: Option<String>,
}

/// `?engine=` says how the leased engine failed the job, and `?ended=` why the
/// job was ended without a result. A value this controller does not know reads
/// as none, so that the job still ends.
async fn complete(
    State(app): State<App>,
    Extension(id): Principal,
    Query(query): Query<CompleteQuery>,
    Json(mut completion): Json<Completion>,
) -> ApiResult<Json<bool>> {
    id.lease(&completion.lease)?;
    completion.engine = query.engine.as_deref().and_then(EngineFault::parse);
    completion.cut = query.ended.as_deref().and_then(Cut::parse);
    Ok(Json(
        app.database
            .run(move |db| db.complete_pull(&id.name, &completion, SystemClock))
            .await?,
    ))
}

mod remote;
#[cfg(test)]
mod tests;
