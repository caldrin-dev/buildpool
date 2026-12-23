//! The controller's own work: running queued jobs, reconciling capacity and collecting telemetry.
use super::{App, StateData, observer, prepare};
use crate::{
    controller::{
        Database, SystemClock,
        database::{Claimed, is_locked, unless_locked},
    },
    log::Failures,
    queue::{Ticket, now_ms},
};
use anyhow::{Context, Result};
use futures::{StreamExt, stream::FuturesUnordered};
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;

/// The scheduler, its jobs, reconciliation and telemetry use the database throughout, so they
/// share one blocking thread. The controller stops when the scheduler does.
pub(super) async fn background(state: App) -> Result<()> {
    let database = state.database.clone();
    database
        .drive(move |db| async move {
            let _stop = state.shutdown.clone().drop_guard();
            let (scheduler, (), ()) = tokio::join!(
                schedule(state.clone(), &db),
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
) -> Result<Option<Claimed>> {
    // Hold the same lock as the API writer so a lower limit takes effect
    // before the next claim. Jobs that have a slot can finish under the new limit.
    let limit = state
        .max_in_flight
        .lock()
        .map_err(|_| anyhow::anyhow!("controller capacity lock poisoned"))?;
    database.claim_limited(limit.get())
}

/// How often the controller looks for expired leases and queue deadlines.
const TICK: Duration = Duration::from_millis(250);

/// How long a stopping controller waits for a locked database before it leaves the rest to its
/// successor, which returns the jobs that ran nothing to the queue and interrupts the others.
const STOP_PATIENCE: Duration = if cfg!(test) {
    Duration::from_secs(2)
} else {
    Duration::from_secs(10)
};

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
        let expired = state.database.run(|db| db.expire_pull(SystemClock)).await;
        expiry.report(&unless_locked(expired));
    }
}

/// Runs jobs until the controller stops or an error stops it. After an error the other jobs
/// still get the same orderly stop. Returns the first error.
async fn schedule(state: App, database: &Database) -> Result<()> {
    let mut jobs = FuturesUnordered::new();
    let mut tick = tokio::time::interval(TICK);
    let mut releases = Failures::new("buildpool: repeating failed slot releases", "failed");
    let mut outcome = async {
        loop {
            // While the database is locked, nothing is claimed and the jobs that run go on.
            let writable = unless_locked(database.expire_pull(SystemClock))?.is_some();
            let claim = if writable && !state.shutdown.is_cancelled() {
                unless_locked(claim_with_capacity(&state, database))?.flatten()
            } else {
                None
            };
            let claimed = claim.is_some();
            if let Some(claim) = claim {
                let token = CancellationToken::new();
                state
                    .active
                    .lock()
                    .map_err(|_| anyhow::anyhow!("active job map poisoned"))?
                    .insert(claim.id, token.clone());
                jobs.push(execute(state.clone(), database, claim, token));
            }
            // The writes above went through, so the database is most likely not locked now.
            if writable && let Some(released) = database.repeat_releases(Some(Instant::now())) {
                releases.report(&released);
            }
            // A claimed job starts before the next claim. One that no worker can run ends at
            // once then, so a long queue of those is never in memory together.
            tokio::select! {
                biased;
                _ = state.shutdown.cancelled() => return Ok(()),
                Some(result) = jobs.next(), if !jobs.is_empty() => { result?; }
                _ = tokio::task::yield_now(), if claimed => {},
                _ = database.notify().notified() => {},
                _ = tick.tick() => {},
            }
        }
    }
    .await;
    if let Err(error) = &outcome {
        crate::log_line!("buildpool: stopping the controller: {error:#}");
    }
    state.shutdown.cancel();
    let rest = async {
        while let Some(result) = jobs.next().await {
            if let Err(error) = &result {
                crate::log_line!("buildpool: ending a job while the controller stops: {error:#}");
            }
            outcome = std::mem::replace(&mut outcome, Ok(())).and(result);
        }
    };
    let patience = async {
        tokio::time::sleep(STOP_PATIENCE).await;
        database.stop_waiting();
        std::future::pending().await
    };
    tokio::select! {
        () = rest => {}
        () = patience => {}
    }
    outcome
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
        )
        .within(state.max_in_flight.clone());
        pool.run_ticket(claim.job.job, claim.job.options, &ticket, &cancel, transfer)
            .await
    };
    let (outcome, requeued) = {
        tokio::pin!(work);
        // The stop comes first: cancelled work records an attempt, and then the job has ended.
        tokio::select! {
            biased;
            _ = state.shutdown.cancelled() => {
                let requeued = return_to_queue(database, id)
                    .await
                    .with_context(|| format!("returning job {id} to the queue"));
                match &requeued {
                    Ok(true) => (None, requeued),
                    // The job has run nothing. Without a record of an attempt or an end, the
                    // next controller returns it to the queue.
                    Err(error) if is_locked(error) => (None, requeued),
                    _ => {
                        cancel.cancel();
                        (Some(work.await), requeued)
                    }
                }
            }
            outcome = &mut work => (Some(outcome), Ok(false)),
        }
    };
    let finished = match outcome {
        Some(outcome) => {
            let shutdown = state.shutdown.is_cancelled();
            database
                .patiently(|| database.finish(id, &outcome, shutdown))
                .await
                .with_context(|| format!("saving how job {id} ended"))
        }
        None => Ok(()),
    };
    state
        .active
        .lock()
        .map_err(|_| anyhow::anyhow!("active job map poisoned"))?
        .remove(&id);
    requeued.and(finished)
}

/// Returns a job to the queue if nothing of it has run, and says whether it did. Only such a job
/// waits for a locked database here: any other one still has a command to stop.
///
/// The caller must not poll the job's work meanwhile, or the job could start. The write checks
/// again, because the job can be cancelled while this waits.
async fn return_to_queue(database: &Database, id: i64) -> Result<bool> {
    if !database.has_run_nothing(id)? {
        return Ok(false);
    }
    database.patiently(|| database.requeue(id)).await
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
        expiry.report(&unless_locked(database.expire_queued_spot(now_ms())));
        tokio::select! {
            _ = state.shutdown.cancelled() => return,
            result = async { state.pool.read().await.reconcile().await } =>
                reconciliation.report(&unless_locked(result)),
        }
    }
}
