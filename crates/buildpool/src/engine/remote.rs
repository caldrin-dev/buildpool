//! AWS slots a controller can lease to a pull agent, which drives the engine.
use super::{Pool, admission::matches_request};
use crate::{
    Market,
    controller::Offer,
    fleet,
    queue::{Request, now_ms},
};
use anyhow::{Context, Result};

/// Reconciliation refreshes the inventory every 5 s. Older views are not offered.
const MAX_INVENTORY_AGE_MS: u64 = 20_000;

impl Pool {
    /// Ready AWS workers for a remote pull claim, Spot first where allowed.
    /// Reads the inventory that reconciliation keeps current, so a poll never
    /// calls AWS. The claim transaction rechecks drain, gates and readiness.
    pub(crate) fn pull_offers(&self, request: &Request) -> Result<Vec<Offer>> {
        let Some(config) = &self.config.aws else {
            return Ok(Vec::new());
        };
        let suffix = config
            .tailscale_dns_suffix
            .as_deref()
            .context("AWS pull leases require tailscale_dns_suffix")?;
        let inventory = fleet::cached(config, &self.slots)?;
        if now_ms().saturating_sub(inventory.refreshed_ms) > MAX_INVENTORY_AGE_MS {
            return Ok(Vec::new());
        }
        let spot_first = fleet::spot_first(config, request);
        let mut offers: Vec<Offer> = inventory
            .candidates
            .into_iter()
            .filter(|candidate| matches_request(candidate, request, spot_first))
            .filter_map(|candidate| {
                let target = candidate.target?;
                Some(Offer {
                    worker: candidate.worker.name,
                    slots: candidate.worker.slots.get(),
                    fleet: target.fleet,
                    host: format!("buildpool-{}.{suffix}", target.id),
                    port: target.port,
                    per_slot_ports: target.slot_resources.is_some(),
                    market: target.market,
                    slot_resources: target.slot_resources,
                })
            })
            .collect();
        if spot_first {
            offers.sort_by_key(|offer| offer.market != Market::Spot);
        }
        Ok(offers)
    }
}
