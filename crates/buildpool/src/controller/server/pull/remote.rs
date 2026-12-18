//! Claims of AWS identities: the controller leases an EC2 slot and the agent
//! drives its engine.
use super::super::{ApiResult, App, unavailable};
use crate::{
    Market,
    controller::pull::{Lease, Poll},
    queue::{Request, now_ms},
};

pub(super) async fn claim(
    app: &App,
    worker: &str,
    market: Market,
    poll: &Poll,
) -> ApiResult<Option<Lease>> {
    if app.shutdown.is_cancelled() {
        return Ok(None);
    }
    // A replayed poll needs no capacity.
    let offers = if app.database.pull_waiting(worker, &poll.platform)? {
        let request = Request {
            platform: poll.platform.clone(),
            provider: Some(crate::Provider::Aws),
            spot: market == Market::Spot,
            submitted_ms: now_ms(),
        };
        app.pool.read().await.pull_offers(&request)?
    } else {
        Vec::new()
    };
    let limit = app.max_in_flight.lock().map_err(|_| unavailable())?;
    if app.shutdown.is_cancelled() {
        return Ok(None);
    }
    Ok(app
        .database
        .claim_remote_pull(worker, poll, limit.get(), &offers, now_ms)?)
}
