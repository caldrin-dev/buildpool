//! Claims of AWS identities: the controller leases an EC2 slot and the agent
//! drives its engine.
use super::super::{ApiResult, App, unavailable};
use crate::{
    controller::pull::{Lease, Poll},
    queue::now_ms,
};

pub(super) async fn claim(
    app: &App,
    worker: &str,
    slots: u16,
    poll: &Poll,
) -> ApiResult<Option<Lease>> {
    if app.shutdown.is_cancelled() {
        return Ok(None);
    }
    // The oldest ticket's own market and age decide the offers, so a ticket
    // that waited past a fleet's fallback delay is offered On-Demand capacity.
    // The claim takes only that ticket. A replayed poll needs no capacity.
    let waiting = match app.database.pull_waiting(worker, &poll.platform)? {
        Some((job, request)) => Some((job, app.pool.read().await.pull_offers(&request)?)),
        None => None,
    };
    let limit = app.max_in_flight.lock().map_err(|_| unavailable())?;
    if app.shutdown.is_cancelled() {
        return Ok(None);
    }
    let waiting = waiting
        .as_ref()
        .map(|(job, offers)| (*job, offers.as_slice()));
    Ok(app
        .database
        .claim_remote_pull(worker, slots, poll, limit.get(), waiting, now_ms)?)
}
