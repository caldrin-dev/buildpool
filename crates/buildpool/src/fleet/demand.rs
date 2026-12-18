//! Assign queued AWS demand to fixed instances and fleets.
use super::{AwsView, allows_on_demand};
use crate::{
    Market,
    aws::InstanceState,
    config::{AwsConfig, Transport},
    queue::Request,
};

#[derive(Clone, Copy)]
pub(super) struct Capacity {
    pub(super) desired: u32,
    pub(super) ready: u32,
    pub(super) busy_slots: u32,
    pub(super) draining_slots: u32,
    pub(super) slots: u32,
    pub(super) floor: u32,
    pub(super) ceiling: u32,
}

impl Capacity {
    pub(super) fn available(self) -> u32 {
        self.desired
            .max(self.ready)
            .saturating_mul(self.slots)
            .saturating_sub(self.busy_slots.saturating_add(self.draining_slots))
    }

    pub(super) fn scale_target(self, waiting: u32, oldest: u64, scale_after_seconds: u64) -> u32 {
        if waiting > 0 && self.desired == 0 {
            return 1.max(self.floor).min(self.ceiling);
        }
        if waiting > self.available() && oldest >= scale_after_seconds {
            return self
                .desired
                .max(self.ready)
                .saturating_add((waiting - self.available()).div_ceil(self.slots))
                .min(self.ceiling)
                .max(self.desired);
        }
        self.desired
    }
}

#[derive(Default)]
pub(super) struct Demand {
    pub(super) count: u32,
    pub(super) oldest: u64,
}

impl Demand {
    fn add(&mut self, request: &Request) {
        self.count = self.count.saturating_add(1);
        self.oldest = self.oldest.max(request.age_seconds());
    }
}

/// Whether `request` may count toward an entry on `transport`. A pull lease
/// reaches its engine over Tailscale only, as `Pool::pull_offers` requires, so
/// pull demand never scales an entry behind SSM. Push demand reaches both.
fn reachable(request: &Request, transport: Transport<'_>) -> bool {
    !request.pull || matches!(transport, Transport::Tailscale(_))
}

pub(super) fn assign(
    requests: &[Request],
    config: &AwsConfig,
    view: &AwsView<'_>,
    instance_capacity: &[u32],
    capacities: &[Capacity],
) -> (Vec<Demand>, Vec<Demand>) {
    let mut instances: Vec<Demand> = view.instances.iter().map(|_| Demand::default()).collect();
    let mut fleets: Vec<Demand> = view.fleets.iter().map(|_| Demand::default()).collect();
    for request in requests {
        let group_choices: Vec<usize> = view
            .fleets
            .iter()
            .enumerate()
            .filter(|(_, (fleet, _))| {
                fleet.platform == request.platform
                    && fleet.market == Market::Spot
                    && request.spot
                    && reachable(request, config.fleet_transport(fleet))
            })
            .map(|(i, _)| i)
            .collect();
        let fleet_options = view
            .fleets
            .iter()
            .enumerate()
            .filter(|(i, (fleet, _))| {
                fleet.market == Market::OnDemand
                    && fleet.platform == request.platform
                    && reachable(request, config.fleet_transport(fleet))
                    && allows_on_demand(
                        request,
                        !group_choices.is_empty(),
                        fleet.fallback_after_seconds,
                    )
                    && capacities[*i].ceiling > 0
            })
            .map(|(i, _)| i);
        let on_demand: Vec<usize> = fleet_options.collect();
        // A queued job can outlive the fallback threshold even when EC2
        // reports a Spot host InService. The Dagger engine may be unreachable.
        // Admission still tries usable Spot slots first.
        if on_demand.is_empty()
            && let Some(i) = group_choices
                .iter()
                .copied()
                .find(|&i| fleets[i].count < capacities[i].available())
        {
            fleets[i].add(request);
            continue;
        }
        let standalone = view
            .instances
            .iter()
            .enumerate()
            .filter(|(i, (instance, _))| {
                instance.platform == request.platform
                    && reachable(request, config.instance_transport(instance))
                    && group_choices.is_empty()
                    && instances[*i].count < instance_capacity[*i]
            })
            .min_by_key(|(_, (_, state))| match state {
                InstanceState::Running => 0,
                InstanceState::Starting => 1,
                _ => 2,
            })
            .map(|(i, _)| i);
        let fleet = on_demand
            .iter()
            .copied()
            .find(|&i| fleets[i].count < capacities[i].available());
        if let Some(i) = fleet {
            fleets[i].add(request);
        } else if let Some(i) = standalone {
            instances[i].add(request);
        } else if let Some(i) = on_demand
            .into_iter()
            .chain(group_choices)
            .find(|&i| capacities[i].desired < capacities[i].ceiling)
        {
            fleets[i].add(request);
        }
    }
    (instances, fleets)
}
