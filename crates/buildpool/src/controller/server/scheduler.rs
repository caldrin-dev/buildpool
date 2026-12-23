//! The controller's own work: running queued jobs, reconciling capacity and collecting telemetry.
use super::{App, StateData, observer, prepare};
use crate::{
    controller::{Database, SystemClock, database::Claimed},
    log::Failures,
    queue::{Ticket, now_ms},
};
use anyhow::{Context, Result};
use futures::{StreamExt, stream::FuturesUnordered};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// The scheduler, its jobs, reconciliation and telemetry use the database throughout, so they
/// share one blocking thread. The controller stops when the scheduler does.
pub(super) async fn background(state: App) -> Result<()> {
    let database = state.database.clone();
    database
        .drive(move |db| async move {
            let _stop = state.shutdown.clone().drop_guard();
            let scheduler = async {
                let result = schedule(state.clone(), &db).await;
                state.shutdown.cancel();
                result
            };
            let (scheduler, (), ()) = tokio::join!(
                scheduler,
                reconcile(state.clone(), &db),
                observer::collect(state.clone(), &db),
            );
            scheduler
        })
        .await
}

pub(super) fn claim_with_capacity(
    state: &StateData,
    database: &Database,
    in_flight: usize,
) -> Result<Option<Claimed>> {
    // Hold the same lock as the API writer so a lower limit takes effect
    // before the next claim. Existing work can finish under the new limit.
    let limit = state
        .max_in_flight
        .lock()
        .map_err(|_| anyhow::anyhow!("controller capacity lock poisoned"))?;
    if in_flight >= limit.get() {
        return Ok(None);
    }
    database.claim_limited(limit.get())
}

/// How often the controller looks for expired leases and queue deadlines.
const TICK: Duration = Duration::from_millis(250);

/// Goes on ending expired pull leases from shutdown until `stop`, because the scheduler no
/// longer does. Agents can still renew then, so a lease that expires has no agent that keeps it.
pub(super) async fn expire_while_stopping(state: &App, stop: &CancellationToken) {
    state.shutdown.cancelled().await;
    let mut tick = tokio::time::interval(TICK);
    let mut expiry = Failures::new("buildpool: expiring pull leases", "failed");
    loop {
        tokio::select! {
            _ = stop.cancelled() => return,
            _ = tick.tick() => {}
        }
        expiry.report(&state.database.run(|db| db.expire_pull(SystemClock)).await);
    }
}

async fn schedule(state: App, database: &Database) -> Result<()> {
    let mut jobs = FuturesUnordered::new();
    let mut tick = tokio::time::interval(TICK);
    loop {
        database.expire_pull(SystemClock)?;
        while !state.shutdown.is_cancelled() {
            let Some(claim) = claim_with_capacity(&state, database, jobs.len())? else {
                break;
            };
            let token = CancellationToken::new();
            state
                .active
                .lock()
                .map_err(|_| anyhow::anyhow!("active job map poisoned"))?
                .insert(claim.id, token.clone());
            jobs.push(execute(state.clone(), database, claim, token));
        }
        tokio::select! {
            _ = state.shutdown.cancelled() => break,
            _ = database.notify().notified() => {},
            _ = tick.tick() => {},
            Some(result) = jobs.next(), if !jobs.is_empty() => { result?; }
        }
    }
    while let Some(result) = jobs.next().await {
        result?;
    }
    Ok(())
}

/// Runs a claimed job until it ends. When the controller stops, a job that has started nothing
/// goes back to the queue for the next controller, and any other job is cancelled.
async fn execute(
    state: App,
    database: &Database,
    mut claim: Claimed,
    cancel: CancellationToken,
) -> Result<()> {
    let id = claim.id;
    let pool = state.current_pool().await.clone();
    let current = database.job(id)?.context("claimed job disappeared")?;
    if current.status == "cancelling" {
        cancel.cancel();
    }
    let work = async {
        prepare(&state, database, &pool, &mut claim.job)?;
        let transfer = claim
            .job
            .storage
            .as_ref()
            .map(|storage| {
                pool.storage_transfer(&storage.source, storage.output.as_ref(), &claim.job.options)
            })
            .transpose()?;
        let ticket = Ticket::managed(
            database.clone(),
            claim.id,
            claim.request,
            claim.paused_queue_ms,
        );
        pool.run_ticket(claim.job.job, claim.job.options, &ticket, &cancel, transfer)
            .await
    };
    let outcome = {
        tokio::pin!(work);
        // The stop comes first: cancelled work records an attempt, and then the job has ended.
        tokio::select! {
            biased;
            _ = state.shutdown.cancelled() => {
                if database.requeue(id)? {
                    None
                } else {
                    cancel.cancel();
                    Some(work.await)
                }
            }
            outcome = &mut work => Some(outcome),
        }
    };
    let finished = match outcome {
        Some(outcome) => database.finish(id, outcome, state.shutdown.is_cancelled()),
        None => Ok(()),
    };
    state
        .active
        .lock()
        .map_err(|_| anyhow::anyhow!("active job map poisoned"))?
        .remove(&id);
    finished
}

async fn reconcile(state: App, database: &Database) {
    let mut tick = tokio::time::interval(Duration::from_secs(5));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut expiry = Failures::new("buildpool: expiring queued Spot jobs", "failed");
    let mut reconciliation = Failures::new("buildpool: controller reconciliation", "failed");
    loop {
        tokio::select! {
            _ = state.shutdown.cancelled() => return,
            _ = tick.tick() => {}
        }
        expiry.report(&database.expire_queued_spot(now_ms()));
        tokio::select! {
            _ = state.shutdown.cancelled() => return,
            result = async { state.pool.read().await.reconcile().await } =>
                reconciliation.report(&result),
        }
    }
}
