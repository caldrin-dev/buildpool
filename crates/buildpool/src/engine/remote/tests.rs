use super::*;
use crate::{
    Provider,
    config::{Config, Worker},
    controller::Admission,
    engine::admission::admits,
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
transport = 'tailscale'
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
    pool_with(CONFIG, dir, refreshed_ms)
}

fn pool_with(config: &str, dir: &Path, refreshed_ms: u64) -> Pool {
    let pool = Pool::new(Config::parse(config).unwrap(), dir, "dagger".into()).unwrap();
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
        pull: true,
    }
}

fn hosts(offers: &[Offer]) -> Vec<&str> {
    offers.iter().map(|offer| offer.host.as_str()).collect()
}

#[test]
fn a_fresh_spot_ticket_is_offered_only_spot_capacity_over_tailscale() {
    let dir = tempfile::tempdir().unwrap();
    let offers = pool(dir.path(), Inventory::ALWAYS_CURRENT)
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
    let offers = pool(dir.path(), Inventory::ALWAYS_CURRENT)
        .pull_offers(&request("linux/amd64", 600))
        .unwrap();
    // Spot first; SSM is never offered.
    assert_eq!(
        hosts(&offers),
        [
            "buildpool-i-0000000000000000s.tail.ts.net",
            "buildpool-i-0000000000000000d.tail.ts.net",
        ]
    );
}

#[test]
fn a_spot_ticket_is_not_spot_first_when_its_only_spot_fleet_is_behind_ssm() {
    let config = CONFIG.replace(
        "slots_per_instance = 2\nmax_instances = 2\n",
        "slots_per_instance = 2\nmax_instances = 2\ntransport = 'ssm'\n",
    );
    let dir = tempfile::tempdir().unwrap();
    let pool = pool_with(&config, dir.path(), Inventory::ALWAYS_CURRENT);
    // The Spot fleet is unreachable for a pull lease, so the ticket is not
    // Spot-first: the Tailscale On-Demand member is offered at once.
    for age in [0, 600] {
        let offers = pool.pull_offers(&request("linux/amd64", age)).unwrap();
        assert_eq!(
            hosts(&offers),
            ["buildpool-i-0000000000000000d.tail.ts.net"],
            "age {age}"
        );
    }
}

/// Both Tailscale fleets serve pull leases only: a controller-run job may use
/// the SSM instance alone, while a pull lease is still offered both fleets.
#[test]
fn a_controller_job_never_lands_on_a_pull_leases_only_entry() {
    let config = CONFIG
        .replace(
            "max_instances = 2\n",
            "max_instances = 2\npull_leases_only = true\n",
        )
        .replace(
            "transport = 'tailscale'\n",
            "transport = 'tailscale'\npull_leases_only = true\n",
        );
    let dir = tempfile::tempdir().unwrap();
    let pool = pool_with(&config, dir.path(), Inventory::ALWAYS_CURRENT);
    let aws = pool.config.aws.as_ref().unwrap();
    let candidates = || fleet::cached(aws, &pool.slots).unwrap().candidates;
    for (spot, age) in [(true, 0), (true, 600), (false, 0)] {
        let push = Request {
            spot,
            pull: false,
            ..request("linux/amd64", age)
        };
        let names: Vec<_> = candidates()
            .into_iter()
            .filter(|candidate| admits(Some(aws), candidate, &push))
            .map(|candidate| candidate.worker.name)
            .collect();
        assert_eq!(names, ["ec2-i-00000000000000001"], "spot {spot} age {age}");
    }
    let offers = pool.pull_offers(&request("linux/amd64", 600)).unwrap();
    assert_eq!(
        hosts(&offers),
        [
            "buildpool-i-0000000000000000s.tail.ts.net",
            "buildpool-i-0000000000000000d.tail.ts.net",
        ]
    );
    // Without the flag the controller may use every entry.
    let dir = tempfile::tempdir().unwrap();
    let unflagged = self::pool(dir.path(), Inventory::ALWAYS_CURRENT);
    let push = Request {
        pull: false,
        ..request("linux/amd64", 600)
    };
    let aws = unflagged.config.aws.as_ref();
    let candidates = fleet::cached(aws.unwrap(), &unflagged.slots)
        .unwrap()
        .candidates;
    let admitted = candidates.iter().filter(|c| admits(aws, c, &push));
    assert_eq!(admitted.count(), 3);
}

/// The scheduler itself, not just the `admits` filter, keeps a controller
/// job off a pull-leases-only entry: admission tries the SSM instance and
/// never attempts a connection to the flagged fleets.
#[tokio::test]
async fn acquire_never_connects_a_controller_job_to_a_pull_leases_only_entry() {
    let config = CONFIG
        .replace(
            "max_instances = 2\n",
            "max_instances = 2\npull_leases_only = true\n",
        )
        .replace(
            "transport = 'tailscale'\n",
            "transport = 'tailscale'\npull_leases_only = true\n",
        );
    let dir = tempfile::tempdir().unwrap();
    let pool = pool_with(&config, dir.path(), Inventory::ALWAYS_CURRENT);
    let job = crate::Job {
        source: dir.path().into(),
        container: crate::ContainerSource::Image("alpine".into()),
        argv: vec!["true".into()],
        env: Default::default(),
        exclude: vec![],
        caches: Default::default(),
        output: None,
        fresh: false,
        network: crate::Networks {
            run: crate::Network::None {},
            build: crate::Network::None {},
        },
    };
    let push = Request {
        pull: false,
        ..request("linux/amd64", 600)
    };
    let ticket = crate::queue::Ticket::new(dir.path(), push).unwrap();
    let error = pool
        .acquire(
            &job,
            &ticket,
            1,
            std::time::Duration::ZERO,
            std::time::Duration::from_secs(60),
            false,
        )
        .await
        .err()
        .unwrap();
    let error = format!("{error:#}");
    assert!(error.contains("ec2-i-00000000000000001"), "{error}");
    // It got as far as starting the AWS CLI, which unit tests do not have.
    assert!(error.contains("starting AWS Session Manager"), "{error}");
    for flagged in ["ec2-i-0000000000000000s", "ec2-i-0000000000000000d"] {
        assert!(!error.contains(flagged), "{error}");
    }
}

/// The mistake the guard exists for: a fixture inventory gone stale sends the
/// scheduler to AWS, which must fail before any credentials are loaded.
#[tokio::test]
#[should_panic(expected = "this test reached AWS in us-east-2")]
async fn a_stale_inventory_cannot_be_refreshed_from_real_aws() {
    let dir = tempfile::tempdir().unwrap();
    let pool = pool(dir.path(), Inventory::ALWAYS_STALE);
    let _ = pool.reconcile().await;
}

#[test]
fn an_inventory_is_current_for_twenty_seconds() {
    for (refreshed_ms, now_ms, expected) in [
        (100_000, 100_000, true),
        (100_000, 100_000 + MAX_INVENTORY_AGE_MS, true),
        (100_000, 100_001 + MAX_INVENTORY_AGE_MS, false),
        // Another process's clock may be slightly ahead.
        (100_000, 99_000, true),
        // Never refreshed.
        (0, 1, false),
    ] {
        let mut inventory = Inventory::default();
        inventory.refreshed_ms = refreshed_ms;
        assert_eq!(
            current(&inventory, now_ms),
            expected,
            "refreshed at {refreshed_ms}, read at {now_ms}"
        );
    }
}

#[test]
fn a_stale_inventory_or_another_platform_gets_no_offer() {
    let dir = tempfile::tempdir().unwrap();
    let stale = pool(dir.path(), Inventory::ALWAYS_STALE);
    assert!(
        stale
            .pull_offers(&request("linux/amd64", 600))
            .unwrap()
            .is_empty()
    );
    let dir = tempfile::tempdir().unwrap();
    let current = pool(dir.path(), Inventory::ALWAYS_CURRENT);
    assert!(
        current
            .pull_offers(&request("linux/arm64", 600))
            .unwrap()
            .is_empty()
    );
}

/// A pull lease on `ec2-i-0123456789abcdef0`, which no fixture inventory holds.
fn leased(database: &crate::controller::Database) -> crate::controller::pull::Lease {
    use crate::controller::pull::{LocalTicket, Poll};
    let worker = "pull:studio-aws";
    let ticket = LocalTicket {
        handle: "h".repeat(64),
        digest: "d".repeat(64),
        platform: "linux/amd64".into(),
        wait_ms: 600_000,
        egress: None,
    };
    database
        .submit_local(worker, &ticket, Some(Market::OnDemand))
        .unwrap();
    let (job, ..) = database
        .pull_waiting(worker, "linux/amd64")
        .unwrap()
        .unwrap();
    let mut target = candidate("i-0123456789abcdef0", Market::OnDemand, None)
        .target
        .unwrap();
    target.fallback_after_seconds = None;
    let offer = Offer {
        worker: "ec2-i-0123456789abcdef0".into(),
        slots: 1,
        host: "buildpool-i-0123456789abcdef0.tail.ts.net".into(),
        target,
    };
    let poll = Poll {
        session: "s".repeat(64),
        nonce: "n".repeat(64),
        slot: 1,
        platform: "linux/amd64".into(),
        remote: true,
    };
    database
        .claim_remote_pull(
            worker,
            1,
            &poll,
            Admission::open(8),
            Some((job, &[offer][..])),
            now_ms,
        )
        .unwrap()
        .unwrap()
}

/// Fence with a pool of `config`, after saving an inventory refreshed at
/// `refreshed_ms` if given, and report whether the lease survived.
fn survives(config: &str, refreshed_ms: Option<u64>) -> bool {
    let dir = tempfile::tempdir().unwrap();
    let database =
        crate::controller::Database::open(&dir.path().join("controller.sqlite"), config).unwrap();
    let lease = leased(&database);
    let pool = Pool::managed(config, database.clone(), "dagger".into(), dir.path()).unwrap();
    if let (Some(refreshed_ms), Some(aws)) = (refreshed_ms, pool.config.aws.as_ref()) {
        pool.slots
            .save_state(
                "aws-inventory.json",
                &Inventory::fixture(aws, refreshed_ms, Vec::new()),
            )
            .unwrap();
    }
    pool.fence_departed().unwrap();
    database
        .renew_pull("pull:studio-aws", &lease, now_ms)
        .unwrap()
}

#[test]
fn only_a_current_inventory_or_no_aws_configuration_fences_pull_leases() {
    // A missing or stale inventory proves nothing about the worker.
    assert!(survives(CONFIG, None));
    assert!(survives(CONFIG, Some(Inventory::ALWAYS_STALE)));
    // A current inventory without the worker fences its lease.
    assert!(!survives(CONFIG, Some(Inventory::ALWAYS_CURRENT)));
    // Without [aws] no EC2 worker exists, so every pull lease is fenced.
    let local = "default_platform = 'linux/amd64'\n[[workers]]\nname = 'engine'\n\
                 provider = 'mac'\nplatform = 'linux/amd64'\nslots = 1\n";
    assert!(!survives(local, None));
}
