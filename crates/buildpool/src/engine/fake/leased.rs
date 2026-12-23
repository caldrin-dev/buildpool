//! A job on a leased AWS slot, as a pull agent runs it.
use crate::{
    ContainerSource, Job, Market, Network, Networks, Pool, Provider, RunOptions, config::Worker,
    controller::StorageResult, engine::Placement, fleet::Target, queue::Ticket, slots::Slot,
};
use anyhow::Result;
use std::path::{Path, PathBuf};
use tokio_util::sync::CancellationToken;

pub(crate) const CONFIG: &str = "default_platform = 'linux/amd64'
[[workers]]
name = 'aws'
provider = 'aws'
platform = 'linux/amd64'
slots = 1
engine = 'tailscale://tail.ts.net:1234'";

/// Slot 1 of a worker whose slots share the engine at `engine`.
pub(crate) fn leased(engine: &str) -> (Slot, Target) {
    let worker = Worker {
        name: "ec2-i-0123456789abcdef0".into(),
        provider: Provider::Aws,
        platform: "linux/amd64".into(),
        slots: 1.try_into().unwrap(),
        engine: Some(engine.into()),
    };
    let target = Target {
        id: "i-0123456789abcdef0".into(),
        market: Market::OnDemand,
        port: 1234,
        slot_resources: None,
        capacity_requested_ms: None,
        fallback_after_seconds: None,
        fleet: None,
    };
    (Slot::remote(worker, 1), target)
}

pub(crate) fn job(source: &Path) -> Job {
    Job {
        source: source.into(),
        container: ContainerSource::Image("alpine".into()),
        argv: vec!["true".into()],
        env: Default::default(),
        exclude: vec![],
        caches: Default::default(),
        output: None,
        fresh: false,
        network: Networks {
            run: Network::None {},
            build: Network::None {},
        },
    }
}

/// Runs [`job`] on a slot from [`leased`].
pub(crate) async fn execute(
    pool: &Pool,
    dir: &Path,
    (slot, target): (Slot, Target),
    cancel: &CancellationToken,
) -> Result<StorageResult> {
    let options = RunOptions::default();
    let ticket = Ticket::reserved(7, pool.request(&options), dir.join("logs"));
    let placement = Placement::Remote {
        slot,
        worktree: PathBuf::from(dir),
        target,
        egress: None,
    };
    pool.execute_ticket(job(dir), options, &ticket, cancel, placement)
        .await
}
