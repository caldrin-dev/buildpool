//! Claims of AWS identities: the controller leases an EC2 slot and the agent
//! drives its engine.
use super::super::{ApiResult, App, unavailable};
use crate::{
    controller::pull::{Lease, Poll},
    queue::now_ms,
};
use anyhow::Context;

pub(super) async fn claim(
    app: &App,
    worker: &str,
    slots: u16,
    poll: &Poll,
) -> ApiResult<Option<Lease>> {
    if app.shutdown.is_cancelled() {
        return Ok(None);
    }
    let pool = app.pool.read().await.clone();
    // The oldest ticket's own market and age decide the offers, so a ticket
    // that waited past a fleet's fallback delay is offered On-Demand capacity.
    // The claim takes only that ticket. A replayed poll needs no capacity.
    // A ticket asking for egress stays queued while this controller has no
    // signer, rather than holding a slot it cannot authorize.
    let waiting = match app.database.pull_waiting(worker, &poll.platform)? {
        Some((_, _, true)) if pool.egress().is_none() => None,
        Some((job, request, _)) => Some((job, pool.pull_offers(&request)?)),
        None => None,
    };
    let mut lease = {
        let limit = app.max_in_flight.lock().map_err(|_| unavailable())?;
        if app.shutdown.is_cancelled() {
            return Ok(None);
        }
        let waiting = waiting
            .as_ref()
            .map(|(job, offers)| (*job, offers.as_slice()));
        app.database
            .claim_remote_pull(worker, slots, poll, limit.get(), waiting, now_ms)?
    };
    // Sign exactly what the ticket asked for, for this job only. A replayed
    // poll gets fresh credentials for the same job and hosts. A claim that
    // cannot be signed, such as a replay after the signer was removed, fails
    // its job and frees both slots instead of failing every poll.
    if let Some(claimed) = &mut lease
        && let Some(request) = &claimed.ticket.egress
    {
        let granted = pool
            .egress()
            .context("this controller has no egress signing key")
            .and_then(|signer| signer.grant(request, claimed.job_id));
        match granted {
            Ok(grant) => claimed.egress = Some(grant),
            Err(error) => {
                let reason = format!("signing the leased job's egress failed: {error:#}");
                eprintln!("buildpool: job {}: {reason}", claimed.job_id);
                app.database.fail_pull(worker, claimed, &reason, now_ms)?;
                return Ok(None);
            }
        }
    }
    Ok(lease)
}
