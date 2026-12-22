//! AWS slots a controller can lease to a pull agent, which drives the engine.
use super::{Pool, admission::matches_request};
use crate::{
    Market,
    config::Transport,
    controller::Offer,
    fleet::{self, Inventory},
    queue::{Request, now_ms},
    slots::Slots,
};
use anyhow::Result;

/// Reconciliation refreshes the inventory every 5 s, and a refresh reuses one
/// up to 2 s old. A claim may therefore see an instance that left AWS up to
/// this long ago. Its lease fails at the next reconciliation, which fences
/// pull leases on workers no longer running.
const MAX_INVENTORY_AGE_MS: u64 = 20_000;

fn current(inventory: &Inventory, now_ms: u64) -> bool {
    inventory.refreshed_ms > 0
        && now_ms.saturating_sub(inventory.refreshed_ms) <= MAX_INVENTORY_AGE_MS
}

impl Pool {
    /// Ready AWS workers for a remote pull claim, Spot first where allowed.
    /// Reads the inventory that reconciliation keeps current, so a poll never
    /// calls AWS. The claim transaction rechecks drain, gates and readiness.
    pub(crate) fn pull_offers(&self, request: &Request) -> Result<Vec<Offer>> {
        let Some(config) = &self.config.aws else {
            return Ok(Vec::new());
        };
        let inventory = fleet::cached(config, &self.slots)?;
        if !current(&inventory, now_ms()) {
            return Ok(Vec::new());
        }
        let spot_first = fleet::spot_first(config, request);
        let mut offers: Vec<Offer> = inventory
            .candidates
            .into_iter()
            .filter(|candidate| matches_request(candidate, request, spot_first))
            .filter_map(|candidate| {
                let target = candidate.target?;
                // An agent drives the engine over Tailscale only; an entry
                // behind SSM, or gone from the configuration, is not offered.
                let Ok(Transport::Tailscale(suffix)) = fleet::transport(config, &target) else {
                    return None;
                };
                Some(Offer {
                    worker: candidate.worker.name,
                    slots: candidate.worker.slots.get(),
                    host: format!("buildpool-{}.{suffix}", target.id),
                    target,
                })
            })
            .collect();
        if spot_first {
            offers.sort_by_key(|offer| offer.target.market != Market::Spot);
        }
        Ok(offers)
    }

    /// Fence pull leases on EC2 workers that left the inventory. Without AWS
    /// configuration no EC2 worker is present. A stale or missing inventory
    /// fences nothing.
    pub(super) fn fence_departed(&self) -> Result<()> {
        let Slots::Sqlite(database) = &self.slots else {
            return Ok(());
        };
        let present = match &self.config.aws {
            None => Vec::new(),
            Some(config) => {
                let inventory = fleet::cached(config, &self.slots)?;
                if !current(&inventory, now_ms()) {
                    return Ok(());
                }
                inventory.present
            }
        };
        database.fence_departed_pull(&present)
    }
}

#[cfg(test)]
mod tests;
