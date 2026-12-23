//! Claims of AWS identities: the controller leases an EC2 slot and the agent
//! drives its engine.
use super::{
    super::{ApiResult, StateData, unavailable},
    admission,
};
use crate::{
    Pool,
    controller::{
        Database, SystemClock,
        pull::{Lease, Poll},
    },
};
use anyhow::Context;
use tokio_util::sync::CancellationToken;

/// Runs as one unit of database work, so a claim that cannot be signed is
/// failed even when the agent has stopped waiting for its poll.
pub(super) fn claim(
    app: &StateData,
    database: &Database,
    pool: &Pool,
    worker: &str,
    slots: u16,
    poll: &Poll,
    caller_gone: CancellationToken,
) -> ApiResult<Option<Lease>> {
    // The oldest ticket's own market and age decide the offers, so a ticket
    // that waited past a fleet's fallback delay is offered On-Demand capacity.
    // The claim takes only that ticket. A replayed poll needs no capacity, and
    // a stopping controller answers no other. A ticket asking for egress fails
    // at once while this controller has no signer, as its submission would now.
    // Left queued, it would hold back younger tickets, count as AWS demand, and
    // block the configuration change that restores the signer.
    let waiting = loop {
        if app.shutdown.is_cancelled() {
            break None;
        }
        match database.pull_waiting(worker, &poll.platform)? {
            Some((job, _, true)) if pool.egress().is_none() => {
                let reason = "this controller has no egress signing key for jobs that allow hosts";
                if !database.refuse_pull(job, reason, SystemClock)? {
                    break None;
                }
                crate::log_line!("buildpool: job {job}: {reason}");
            }
            Some((job, request, _)) => break Some((job, pool.pull_offers(&request)?)),
            None => break None,
        }
    };
    let mut lease = {
        let limit = app.max_in_flight.lock().map_err(|_| unavailable())?;
        let waiting = waiting
            .as_ref()
            .map(|(job, offers)| (*job, offers.as_slice()));
        let admission = admission(app, &limit, caller_gone);
        database.claim_remote_pull(worker, slots, poll, admission, waiting, SystemClock)?
    };
    // Sign exactly what the ticket asked for, for this job on this EC2 worker
    // only. A replayed poll gets the credentials of the original claim again,
    // with the same expiry. A claim that cannot be signed, such as a replay
    // after the signer was removed, fails its job and frees both slots instead
    // of failing every poll. A failed read of the claim's time fails only the
    // poll, which the agent repeats.
    if let Some(claimed) = &mut lease
        && let Some(remote) = &claimed.remote
        && let Some(request) = &claimed.ticket.egress
    {
        let since = database.pull_claimed(claimed.job_id)?;
        let granted = pool
            .egress()
            .context("this controller has no egress signing key")
            .and_then(|signer| signer.grant(request, claimed.job_id, &remote.worker, since));
        match granted {
            Ok(grant) => claimed.egress = Some(grant),
            Err(error) => {
                let reason = format!("signing the leased job's egress failed: {error:#}");
                crate::log_line!("buildpool: job {}: {reason}", claimed.job_id);
                database.fail_pull(worker, claimed, &reason, SystemClock)?;
                return Ok(None);
            }
        }
    }
    Ok(lease)
}
