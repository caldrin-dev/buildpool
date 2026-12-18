//! Validate an AWS slot a controller leased to this agent. The agent sends its
//! source to that engine, so it trusts only its own tailnet's worker names.
use crate::{
    Provider, Worker, config::instance_id, controller::pull::Remote, fleet::Target, slots::Slot,
};
use anyhow::{Context, Result, bail, ensure};
use std::num::NonZeroU16;

/// AWS egress proxies trust only the controller's signing key, so an agent
/// cannot authorize egress on a leased slot. Such jobs stay local.
pub(super) fn egress_free(network: &crate::Networks) -> Result<()> {
    ensure!(
        network.run == crate::Network::None {} && network.build == crate::Network::None {},
        "jobs that allow egress hosts cannot run on leased AWS slots; use a local pull agent"
    );
    Ok(())
}

/// The AWS slot of a lease, if any. A remote agent accepts only remote leases
/// and a local agent only local ones, whatever the controller sends.
pub(super) fn matching(remote: Option<&Remote>, leases_aws: bool) -> Result<Option<&Remote>> {
    match (remote, leases_aws) {
        (None, false) => Ok(None),
        (Some(remote), true) => Ok(Some(remote)),
        _ => bail!("lease placement does not match this agent"),
    }
}

/// The engine and slot of a remote lease, checked against the agent's suffix
/// and the engine port its own config derives for that slot.
pub(super) fn placement(
    (suffix, base): (&str, u16),
    platform: &str,
    remote: &Remote,
) -> Result<(Slot, Target)> {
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
        host == format!("buildpool-{id}.{suffix}"),
        "leased engine is outside this agent's tailnet"
    );
    let slots = NonZeroU16::new(remote.slot).context("invalid leased slot")?;
    let target = Target {
        id: id.into(),
        market: remote.market,
        port: base,
        slot_resources: remote.slot_resources,
        capacity_requested_ms: None,
        fallback_after_seconds: None,
        fleet: None,
    };
    ensure!(
        target.engine_port(remote.slot)? == port,
        "leased engine port does not match the slot"
    );
    let worker = Worker {
        name: remote.worker.clone(),
        provider: Provider::Aws,
        platform: platform.into(),
        slots,
        engine: Some(remote.endpoint.clone()),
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
            slot_resources: Some(crate::SlotResources {
                cpus: 4.try_into().unwrap(),
                memory_mib: 7168.try_into().unwrap(),
            }),
        }
    }

    #[test]
    fn a_lease_must_match_the_agents_placement() {
        let leased = remote("ec2-i-0123456789abcdef0", "tcp://x:1");
        assert!(matching(None, false).unwrap().is_none());
        assert!(matching(Some(&leased), true).unwrap().is_some());
        assert!(matching(Some(&leased), false).is_err());
        assert!(matching(None, true).is_err());
    }

    #[test]
    fn refuses_egress_allowlists_on_leased_slots() {
        let mut network = crate::Networks {
            run: crate::Network::None {},
            build: crate::Network::None {},
        };
        assert!(egress_free(&network).is_ok());
        network.run = crate::Network::Allow {
            hosts: vec!["example.org".into()],
        };
        assert!(egress_free(&network).is_err());
    }

    #[test]
    fn derives_the_port_from_its_own_config_and_rejects_bad_slots() {
        let suffix = "tail1234.ts.net";
        let id = "i-0123456789abcdef0";
        let good = remote(
            &format!("ec2-{id}"),
            &format!("tcp://buildpool-{id}.{suffix}:1235"),
        );
        assert!(placement((suffix, 1234), "linux/amd64", &good).is_ok());
        // Slot 2 of a resource worker uses base + 1, never another slot's port.
        assert!(placement((suffix, 1235), "linux/amd64", &good).is_err());
        let mut shared = good.clone();
        shared.slot_resources = None;
        assert!(placement((suffix, 1234), "linux/amd64", &shared).is_err());
        let mut zero = good.clone();
        zero.slot = 0;
        assert!(placement((suffix, 1234), "linux/amd64", &zero).is_err());
        let mut bad_id = good;
        bad_id.worker = "ec2-i-xyz".into();
        bad_id.endpoint = format!("tcp://buildpool-i-xyz.{suffix}:1235");
        assert!(placement((suffix, 1234), "linux/amd64", &bad_id).is_err());
    }

    #[test]
    fn accepts_only_the_leased_instance_on_the_agents_tailnet() {
        let suffix = "tail1234.ts.net";
        let id = "i-0123456789abcdef0";
        let (slot, target) = placement(
            (suffix, 1234),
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
                placement((suffix, 1234), "linux/amd64", &remote(worker, &endpoint)).is_err(),
                "{worker} {endpoint}"
            );
        }
    }
}
