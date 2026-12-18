use super::*;
use crate::{
    Provider,
    config::{Config, Worker},
    fleet::{Candidate, FleetMembership, Target},
};
use std::{num::NonZeroU16, path::Path};

const CONFIG: &str = "default_platform = 'linux/amd64'
[aws]
region = 'us-east-2'
tailscale_dns_suffix = 'tail.ts.net'
[[aws.instances]]
name = 'behind-ssm'
instance_id = 'i-00000000000000001'
platform = 'linux/amd64'
slots = 1
transport = 'ssm'
[[aws.fleets]]
name = 'spot'
group = 'buildpool-spot'
market = 'spot'
platform = 'linux/amd64'
slots_per_instance = 2
max_instances = 2
[[aws.fleets]]
name = 'fallback'
group = 'buildpool-on-demand'
market = 'on-demand'
platform = 'linux/amd64'
slots_per_instance = 2
max_instances = 1
fallback_after_seconds = 60
tailscale_dns_suffix = 'other.ts.net'
";

fn candidate(id: &str, market: Market, group: Option<&str>) -> Candidate {
    Candidate {
        worker: Worker {
            name: format!("ec2-{id}"),
            provider: Provider::Aws,
            platform: "linux/amd64".into(),
            slots: NonZeroU16::new(2).unwrap(),
            engine: None,
        },
        target: Some(Target {
            id: id.into(),
            market,
            port: 8080,
            slot_resources: None,
            capacity_requested_ms: None,
            fallback_after_seconds: (market == Market::OnDemand).then_some(60),
            fleet: group.map(|group| FleetMembership {
                group: group.into(),
                launch_template: None,
            }),
        }),
    }
}

/// A pool whose cached inventory, refreshed at `refreshed_ms`, holds an SSM
/// instance, an On-Demand fallback member and a Spot member, in that order.
fn pool(dir: &Path, refreshed_ms: u64) -> Pool {
    let pool = Pool::new(Config::parse(CONFIG).unwrap(), dir, "dagger".into()).unwrap();
    let config = pool.config.aws.as_ref().unwrap();
    let inventory = Inventory::fixture(
        config,
        refreshed_ms,
        vec![
            candidate("i-00000000000000001", Market::OnDemand, None),
            candidate(
                "i-0000000000000000d",
                Market::OnDemand,
                Some("buildpool-on-demand"),
            ),
            candidate("i-0000000000000000s", Market::Spot, Some("buildpool-spot")),
        ],
    );
    pool.slots
        .save_state("aws-inventory.json", &inventory)
        .unwrap();
    pool
}

fn request(platform: &str, age_seconds: u64) -> Request {
    Request {
        platform: platform.into(),
        provider: Some(Provider::Aws),
        spot: true,
        submitted_ms: now_ms() - age_seconds * 1_000,
    }
}

fn hosts(offers: &[Offer]) -> Vec<&str> {
    offers.iter().map(|offer| offer.host.as_str()).collect()
}

#[test]
fn a_fresh_spot_ticket_is_offered_only_spot_capacity_over_tailscale() {
    let dir = tempfile::tempdir().unwrap();
    let offers = pool(dir.path(), now_ms())
        .pull_offers(&request("linux/amd64", 0))
        .unwrap();
    assert_eq!(
        hosts(&offers),
        ["buildpool-i-0000000000000000s.tail.ts.net"]
    );
}

#[test]
fn an_aged_spot_ticket_falls_back_to_on_demand_after_spot() {
    let dir = tempfile::tempdir().unwrap();
    let offers = pool(dir.path(), now_ms())
        .pull_offers(&request("linux/amd64", 600))
        .unwrap();
    // Spot first; the fallback fleet uses its own suffix; SSM is never offered.
    assert_eq!(
        hosts(&offers),
        [
            "buildpool-i-0000000000000000s.tail.ts.net",
            "buildpool-i-0000000000000000d.other.ts.net",
        ]
    );
}

#[test]
fn a_stale_inventory_or_another_platform_gets_no_offer() {
    let dir = tempfile::tempdir().unwrap();
    let stale = pool(dir.path(), now_ms() - MAX_INVENTORY_AGE_MS - 1_000);
    assert!(
        stale
            .pull_offers(&request("linux/amd64", 600))
            .unwrap()
            .is_empty()
    );
    let dir = tempfile::tempdir().unwrap();
    let current = pool(dir.path(), now_ms());
    assert!(
        current
            .pull_offers(&request("linux/arm64", 600))
            .unwrap()
            .is_empty()
    );
}
