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
    let waiting = match app.database.pull_waiting(worker, &poll.platform)? {
        Some((job, request)) => Some((job, pool.pull_offers(&request)?)),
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
    // poll gets fresh credentials for the same job and hosts.
    if let Some(lease) = &mut lease
        && let Some(request) = &lease.ticket.egress
    {
        let signer = pool
            .egress()
            .context("this controller has no egress signing key for the leased job")?;
        lease.egress = Some(signer.grant(request, lease.job_id)?);
    }
    Ok(lease)
}
