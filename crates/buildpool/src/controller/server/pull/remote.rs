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
    // A replayed poll needs no capacity.
    let offers = match app.database.pull_waiting(worker, &poll.platform)? {
        Some(request) => app.pool.read().await.pull_offers(&request)?,
        None => Vec::new(),
    };
    let limit = app.max_in_flight.lock().map_err(|_| unavailable())?;
    if app.shutdown.is_cancelled() {
        return Ok(None);
    }
    Ok(app
        .database
        .claim_remote_pull(worker, slots, poll, limit.get(), &offers, now_ms)?)
}
