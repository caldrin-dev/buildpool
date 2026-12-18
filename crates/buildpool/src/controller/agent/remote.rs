//! Validate an AWS slot a controller leased to this agent. The agent sends its
//! source to that engine, so it trusts only its own tailnet's worker names.
use crate::{
    Provider, Worker, config::instance_id, controller::pull::Remote, fleet::Target, slots::Slot,
};
use anyhow::{Context, Result, ensure};
use std::num::NonZeroU16;

/// The engine and slot of a remote lease, checked against the agent's suffix.
pub(super) fn placement(suffix: &str, platform: &str, remote: &Remote) -> Result<(Slot, Target)> {
    let id = remote
        .worker
        .strip_prefix("ec2-")
        .filter(|id| instance_id(id))
        .context("leased worker is not an EC2 instance")?;
    let address = remote
        .endpoint
        .strip_prefix("tcp://")
        .context("leased engine must use TCP")?;
    let (host, port) = address
        .rsplit_once(':')
        .context("leased engine has no port")?;
    let port: u16 = port.parse().context("invalid leased engine port")?;
    ensure!(
        host == format!("buildpool-{id}.{suffix}") && port >= 1024,
        "leased engine is outside this agent's tailnet"
    );
    let slots = NonZeroU16::new(remote.slot).context("invalid leased slot")?;
    let worker = Worker {
        name: remote.worker.clone(),
        provider: Provider::Aws,
        platform: platform.into(),
        slots,
        engine: Some(remote.endpoint.clone()),
    };
    let target = Target {
        id: id.into(),
        market: remote.market,
        port,
        slot_resources: remote.slot_resources,
        capacity_requested_ms: None,
        fallback_after_seconds: None,
        fleet: None,
    };
    Ok((Slot::remote(worker, remote.slot), target))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Market;

    fn remote(worker: &str, endpoint: &str) -> Remote {
        Remote {
            worker: worker.into(),
            slot: 2,
            endpoint: endpoint.into(),
            market: Market::Spot,
            slot_resources: None,
        }
    }

    #[test]
    fn accepts_only_the_leased_instance_on_the_agents_tailnet() {
        let suffix = "tail1234.ts.net";
        let id = "i-0123456789abcdef0";
        let (slot, target) = placement(
            suffix,
            "linux/amd64",
            &remote(
                &format!("ec2-{id}"),
                &format!("tcp://buildpool-{id}.{suffix}:1235"),
            ),
        )
        .unwrap();
        assert_eq!(slot.worker.name, format!("ec2-{id}"));
        assert_eq!(slot.number, 2);
        assert_eq!(
            slot.worker.engine.as_deref(),
            Some("tcp://buildpool-i-0123456789abcdef0.tail1234.ts.net:1235")
        );
        assert_eq!((target.id.as_str(), target.market), (id, Market::Spot));
        for (worker, endpoint) in [
            (
                "ec2-i-0123456789abcdef1",
                format!("tcp://buildpool-{id}.{suffix}:1235"),
            ),
            (
                &format!("ec2-{id}"),
                format!("tcp://buildpool-{id}.evil.ts.net:1235"),
            ),
            (
                &format!("ec2-{id}"),
                format!("tcp://buildpool-{id}.{suffix}.evil:1235"),
            ),
            (
                &format!("ec2-{id}"),
                format!("unix://buildpool-{id}.{suffix}:1235"),
            ),
            (
                &format!("ec2-{id}"),
                format!("tcp://buildpool-{id}.{suffix}:22"),
            ),
            (
                &format!("ec2-{id}"),
                format!("tcp://buildpool-{id}.{suffix}"),
            ),
            ("pull:studio", format!("tcp://buildpool-{id}.{suffix}:1235")),
        ] {
            assert!(
                placement(suffix, "linux/amd64", &remote(worker, &endpoint)).is_err(),
                "{worker} {endpoint}"
            );
        }
    }
}
