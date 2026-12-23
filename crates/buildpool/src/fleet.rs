use crate::{
    Market, Provider, SlotResources, Worker,
    aws::{Aws, Group, InstanceState, LaunchTemplate, RetirementRequestOutcome},
    config::{AwsConfig, AwsFleet, AwsInstance, Transport},
    controller::Retirement,
    queue::{Request, now_ms},
    slots::{Exclusive, Slots},
};
use anyhow::{Context, Result, ensure};
use futures::{StreamExt, stream};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, future::Future, time::Duration};

mod interruptions;

mod demand;
use demand::{Capacity, assign};

pub(crate) const RECONCILE_GATE: &str = ".fleet-reconcile";

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Candidate {
    pub worker: Worker,
    pub target: Option<Target>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Target {
    pub id: String,
    pub market: Market,
    pub port: u16,
    #[serde(default)]
    pub slot_resources: Option<SlotResources>,
    pub capacity_requested_ms: Option<u64>,
    #[serde(default)]
    pub fallback_after_seconds: Option<u64>,
    #[serde(default)]
    pub fleet: Option<FleetMembership>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub(crate) struct FleetMembership {
    pub group: String,
    pub launch_template: Option<LaunchTemplate>,
}

impl Target {
    pub(crate) fn engine_port(&self, slot: u16) -> Result<u16> {
        if self.slot_resources.is_none() {
            return Ok(self.port);
        }
        let offset = slot
            .checked_sub(1)
            .context("invalid resource slot number")?;
        self.port
            .checked_add(offset)
            .context("resource slot port is out of range")
    }
}

#[derive(Default, Serialize, Deserialize)]
pub(crate) struct Inventory {
    #[serde(default)]
    config: Option<AwsConfig>,
    #[serde(default)]
    has_fleet_membership: bool,
    pub refreshed_ms: u64,
    pub candidates: Vec<Candidate>,
    /// Why some configured capacity was held back from this inventory.
    #[serde(default)]
    pub problems: Vec<String>,
    /// EC2 workers running in AWS at refresh, ready or not, held back or not.
    /// A pull lease on any other EC2 worker is fenced.
    #[serde(default)]
    pub present: Vec<String>,
}

#[cfg(test)]
impl Inventory {
    /// A `refreshed_ms` no clock passes, so a slow machine cannot age the
    /// fixture into a refresh from AWS.
    pub(crate) const ALWAYS_CURRENT: u64 = u64::MAX;
    /// A `refreshed_ms` in 1970, too old for every use of an inventory.
    pub(crate) const ALWAYS_STALE: u64 = 1;

    /// An inventory of `config` that `cached` accepts.
    pub(crate) fn fixture(
        config: &AwsConfig,
        refreshed_ms: u64,
        candidates: Vec<Candidate>,
    ) -> Self {
        Self {
            config: Some(config.clone()),
            has_fleet_membership: true,
            refreshed_ms,
            candidates,
            ..Self::default()
        }
    }
}

/// The transport and `pull_leases_only` flag of the entry that produced
/// `target`, if it is still configured.
fn entry<'a>(config: &'a AwsConfig, target: &Target) -> Option<(Transport<'a>, bool)> {
    match &target.fleet {
        Some(membership) => config
            .fleets
            .iter()
            .find(|fleet| fleet.group == membership.group)
            .map(|fleet| (config.fleet_transport(fleet), fleet.pull_leases_only)),
        None => config
            .instances
            .iter()
            .find(|instance| instance.instance_id == target.id)
            .map(|instance| {
                (
                    config.instance_transport(instance),
                    instance.pull_leases_only,
                )
            }),
    }
}

/// How to reach the engines of `target`, from the entry that produced it.
pub(crate) fn transport<'a>(config: &'a AwsConfig, target: &Target) -> Result<Transport<'a>> {
    entry(config, target)
        .map(|(transport, _)| transport)
        .with_context(|| format!("{} is no longer in the AWS configuration", target.id))
}

/// Whether the controller may run `request` on `target`. A target whose entry
/// left the configuration stays a candidate and fails at connection, where
/// `transport` reports it.
pub(crate) fn admits(config: &AwsConfig, request: &Request, target: &Target) -> bool {
    entry(config, target)
        .is_none_or(|(transport, pull_leases_only)| reachable(request, transport, pull_leases_only))
}

/// Whether some AWS entry could run `request`. An entry kept for pull leases
/// only does not count for a controller-run job, so a platform with no other
/// entry fails fast instead of waiting for capacity that never serves it.
pub(crate) fn supports(config: &AwsConfig, request: &Request) -> bool {
    request.needs_aws()
        && (config.instances.iter().any(|instance| {
            instance.platform == request.platform && instance_reachable(config, instance, request)
        }) || config.fleets.iter().any(|fleet| {
            fleet.platform == request.platform
                && (fleet.market == Market::OnDemand || request.spot)
                && fleet_reachable(config, fleet, request)
        }))
}

/// Check that a pull agent can drive every engine a remote lease for
/// `platform` may name. The agent's config holds one MagicDNS suffix and one
/// base port, so every Tailscale entry for the platform, among the markets the
/// identity may use, must share both. Entries behind SSM never serve a lease
/// and `reachable` keeps pull demand off them, Spot fleets included.
pub(crate) fn check_pull_endpoint(config: &AwsConfig, platform: &str, spot: bool) -> Result<()> {
    let instances = config
        .instances
        .iter()
        .filter(|instance| instance.platform == platform)
        .map(|instance| {
            let transport = config.instance_transport(instance);
            (&instance.name, transport, instance.port)
        });
    let fleets = config
        .fleets
        .iter()
        .filter(|fleet| fleet.platform == platform && (fleet.market == Market::OnDemand || spot))
        .map(|fleet| {
            let transport = config.fleet_transport(fleet);
            (&fleet.name, transport, fleet.port)
        });
    let mut endpoint = None;
    for (name, transport, port) in instances.chain(fleets) {
        let Transport::Tailscale(suffix) = transport else {
            continue;
        };
        match endpoint {
            None => endpoint = Some((suffix, port)),
            Some(first) => ensure!(
                first == (suffix, port),
                "{platform} entries on Tailscale must share one MagicDNS suffix and engine \
                 port to serve pull leases; {name} differs"
            ),
        }
    }
    ensure!(
        endpoint.is_some(),
        "no AWS instance or fleet for {platform} is reachable over Tailscale"
    );
    Ok(())
}

/// Whether `request` may count toward or run on an entry on `transport`. A
/// pull lease reaches its engine over Tailscale only, as `Pool::pull_offers`
/// requires, so pull demand never scales or holds an entry behind SSM. Push
/// reaches both, except an entry kept for pull leases only.
pub(crate) fn reachable(
    request: &Request,
    transport: Transport<'_>,
    pull_leases_only: bool,
) -> bool {
    if request.pull {
        matches!(transport, Transport::Tailscale(_))
    } else {
        !pull_leases_only
    }
}

/// Whether `request` waits for Spot capacity before On-Demand. Demand
/// assignment, idle retirement and pull offers all use this, so they agree.
/// Only a Spot fleet the request can reach counts.
pub(crate) fn spot_first(config: &AwsConfig, request: &Request) -> bool {
    request.spot
        && request.needs_aws()
        && config.fleets.iter().any(|fleet| {
            fleet.market == Market::Spot
                && fleet.platform == request.platform
                && fleet_reachable(config, fleet, request)
        })
}

fn instance_reachable(config: &AwsConfig, instance: &AwsInstance, request: &Request) -> bool {
    reachable(
        request,
        config.instance_transport(instance),
        instance.pull_leases_only,
    )
}

fn fleet_reachable(config: &AwsConfig, fleet: &AwsFleet, request: &Request) -> bool {
    reachable(
        request,
        config.fleet_transport(fleet),
        fleet.pull_leases_only,
    )
}

/// Whether `request` keeps a fixed instance from idling out.
fn instance_serves(config: &AwsConfig, instance: &AwsInstance, request: &Request) -> bool {
    instance_reachable(config, instance, request)
        && allows_on_demand(request, spot_first(config, request), None)
}

/// Whether `request` keeps a member of `fleet` from idling out.
fn fleet_serves(config: &AwsConfig, fleet: &AwsFleet, request: &Request) -> bool {
    fleet_reachable(config, fleet, request)
        && if fleet.market == Market::Spot {
            request.spot
        } else {
            allows_on_demand(
                request,
                spot_first(config, request),
                fleet.fallback_after_seconds,
            )
        }
}

pub(crate) fn allows_on_demand(
    request: &Request,
    spot_first: bool,
    fallback_after_seconds: Option<u64>,
) -> bool {
    !spot_first || fallback_after_seconds.is_some_and(|delay| request.age_seconds() >= delay)
}

pub(crate) async fn contains_member(
    config: &AwsConfig,
    aws: &Aws,
    instance_id: &str,
) -> Result<bool> {
    for fleet in &config.fleets {
        let group = aws.group(&fleet.group).await?;
        if group.members.iter().any(|member| member.id == instance_id) {
            return Ok(true);
        }
    }
    Ok(false)
}

struct AwsView<'a> {
    instances: Vec<(&'a AwsInstance, InstanceState)>,
    fleets: Vec<(&'a AwsFleet, Group)>,
    /// Indexes into `fleets` of the Spot fleets whose interruption queue could
    /// not be read. They still count as the Spot choice when demand is assigned,
    /// as in admission, so Spot demand does not leak to On-Demand capacity
    /// before its fallback delay. They get no placement or capacity changes.
    held: BTreeSet<usize>,
}

async fn inspect<'a>(config: &'a AwsConfig, aws: &Aws) -> Result<AwsView<'a>> {
    let instances = stream::iter(&config.instances)
        .map(|instance| async move {
            Ok::<_, anyhow::Error>((instance, aws.state(&instance.instance_id).await?))
        })
        .buffered(8)
        .collect::<Vec<_>>();
    let fleets = stream::iter(&config.fleets)
        .map(|fleet| async move { Ok::<_, anyhow::Error>((fleet, aws.group(&fleet.group).await?)) })
        .buffered(8)
        .collect::<Vec<_>>();
    let (instances, fleets) = tokio::join!(instances, fleets);
    Ok(AwsView {
        instances: instances.into_iter().collect::<Result<_, _>>()?,
        fleets: fleets.into_iter().collect::<Result<_, _>>()?,
        held: BTreeSet::new(),
    })
}

fn instance_worker(instance: &AwsInstance) -> Worker {
    Worker {
        name: format!("ec2-{}", instance.instance_id),
        provider: Provider::Aws,
        platform: instance.platform.clone(),
        slots: instance.slots,
        engine: None,
    }
}

fn instance_available(instance: &AwsInstance, state: InstanceState, slots: &Slots) -> Result<u32> {
    let capacity = u32::from(instance.slots.get());
    match state {
        InstanceState::Running => {
            let worker = instance_worker(instance);
            if slots.worker_flags(&worker.name)?.0 {
                return Ok(0);
            }
            Ok(capacity.saturating_sub(slots.occupied(&worker)?))
        }
        InstanceState::Starting | InstanceState::Stopped => {
            if slots.worker_maintenance_paused(&instance_worker(instance).name)? {
                return Ok(0);
            }
            Ok(capacity)
        }
        InstanceState::Stopping | InstanceState::Gone => Ok(0),
    }
}

fn fleet_worker(fleet: &AwsFleet, id: &str) -> Worker {
    Worker {
        name: format!("ec2-{id}"),
        provider: Provider::Aws,
        platform: fleet.platform.clone(),
        slots: fleet.slots_per_instance,
        engine: None,
    }
}

fn candidate(
    worker: Worker,
    mut target: Target,
    slots: &Slots,
    owner: &str,
) -> Result<Option<Candidate>> {
    if slots.worker_flags(&worker.name)?.0
        || !slots.fleet_runtime_ready(&worker.name, target.fleet.as_ref())?
    {
        return Ok(None);
    }
    target.capacity_requested_ms = slots.state(&format!("capacity-{owner}"))?;
    Ok(Some(Candidate {
        worker,
        target: Some(target),
    }))
}

/// The last inventory a refresh saved for this exact configuration.
pub(crate) fn cached(config: &AwsConfig, slots: &Slots) -> Result<Inventory> {
    Ok(slots
        .state::<Inventory>("aws-inventory.json")?
        .filter(|inventory| {
            inventory.config.as_ref() == Some(config) && inventory.has_fleet_membership
        })
        .unwrap_or_default())
}

pub(crate) enum Refresh {
    /// The saved inventory will do, or another refresh is running.
    Current(Box<Inventory>),
    /// The caller must ask AWS.
    Due(DueRefresh),
}

/// A refresh that only its holder may do.
pub(crate) struct DueRefresh {
    _gate: Exclusive,
    /// The problems the previous refresh saved.
    problems: Vec<String>,
}

/// Decides without AWS whether the saved inventory is too old.
pub(crate) fn begin_refresh(config: &AwsConfig, slots: &Slots) -> Result<Refresh> {
    let cached = || cached(config, slots);
    let inventory = cached()?;
    if now_ms().saturating_sub(inventory.refreshed_ms) < 2_000 {
        return Ok(Refresh::Current(inventory.into()));
    }
    let Some(gate) = slots.exclusive(RECONCILE_GATE)? else {
        let usable = now_ms().saturating_sub(inventory.refreshed_ms) <= 20_000;
        let inventory = if usable {
            inventory
        } else {
            Inventory::default()
        };
        return Ok(Refresh::Current(inventory.into()));
    };
    let previous = cached()?;
    if now_ms().saturating_sub(previous.refreshed_ms) < 2_000 {
        return Ok(Refresh::Current(previous.into()));
    }
    Ok(Refresh::Due(DueRefresh {
        _gate: gate,
        problems: previous.problems,
    }))
}

/// Asks AWS for the inventory, applies the capacity changes it calls for and saves it.
pub(crate) async fn refresh(
    config: &AwsConfig,
    aws: &Aws,
    slots: &Slots,
    due: DueRefresh,
) -> Result<Inventory> {
    let mut view = inspect(config, aws).await?;
    let problems = interruptions::apply(config, aws, slots, &mut view).await;
    log_changed_problems(&due.problems, &problems);
    for (i, (fleet, group)) in view.fleets.iter().enumerate() {
        if !view.held.contains(&i) {
            slots.observe_fleet_members(&fleet.group, &group.members)?;
        }
    }
    let requests = slots.pending()?;
    let capacities = view
        .fleets
        .iter()
        .map(|(fleet, group)| {
            ensure!(
                u32::from(fleet.max_instances.get()) >= group.min,
                "{} has an AWS minimum above max_instances",
                fleet.group
            );
            let mut ready = 0;
            let mut busy_slots = 0;
            let mut draining_slots = 0;
            for member in group.members.iter().filter(|member| member.in_service) {
                let worker = fleet_worker(fleet, &member.id);
                let membership = FleetMembership {
                    group: fleet.group.clone(),
                    launch_template: member.launch_template.clone(),
                };
                if slots.worker_flags(&worker.name)?.0
                    || !slots.fleet_runtime_ready(&worker.name, Some(&membership))?
                {
                    draining_slots += u32::from(fleet.slots_per_instance.get());
                } else {
                    ready += 1;
                    busy_slots += slots.occupied(&worker)?;
                }
            }
            Ok::<_, anyhow::Error>(Capacity {
                desired: group.desired,
                ready,
                busy_slots,
                draining_slots,
                slots: u32::from(fleet.slots_per_instance.get()),
                floor: group.min,
                ceiling: group.max.min(u32::from(fleet.max_instances.get())),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let instance_capacity = view
        .instances
        .iter()
        .map(|(instance, state)| instance_available(instance, *state, slots))
        .collect::<Result<Vec<_>>>()?;
    let (instance_demand, fleet_demand) =
        assign(&requests, config, &view, &instance_capacity, &capacities);

    let mut candidates = Vec::new();
    for ((instance, state), demand) in view.instances.iter().zip(instance_demand) {
        let worker = instance_worker(instance);
        if *state == InstanceState::Stopped && demand.count > 0 {
            let Some(_gate) = slots.exclusive(&worker.name)? else {
                continue;
            };
            slots.clear_draining(&worker.name)?;
            slots.reset_idle(&worker.name)?;
            let requested = now_ms();
            aws.start(&instance.instance_id).await?;
            slots
                .briefly(|| slots.save_state(&format!("capacity-{}", instance.name), &requested))?;
        } else if *state == InstanceState::Running {
            if retire_idle(
                slots,
                &worker,
                instance.idle_seconds,
                &requests,
                |request| instance_serves(config, instance, request),
            )? {
                aws.stop(&instance.instance_id).await?;
                continue;
            }
            candidates.extend(candidate(
                worker,
                Target {
                    id: instance.instance_id.clone(),
                    market: Market::OnDemand,
                    port: instance.port.get(),
                    slot_resources: instance.slot_resources,
                    capacity_requested_ms: None,
                    fallback_after_seconds: None,
                    fleet: None,
                },
                slots,
                &instance.name,
            )?);
        }
    }
    for (i, (fleet, group)) in view.fleets.iter().enumerate() {
        if view.held.contains(&i) {
            continue;
        }
        let replacement = slots.fleet_replacement(&fleet.group, group)?;
        let demand = &fleet_demand[i];
        let desired = capacities[i]
            .scale_target(demand.count, demand.oldest, fleet.scale_after_seconds)
            .max(replacement.minimum_desired(capacities[i].ceiling));
        let scaling_out = desired > group.desired;
        if scaling_out {
            let requested = now_ms();
            aws.resize(&fleet.group, desired).await?;
            slots.briefly(|| slots.save_state(&format!("capacity-{}", fleet.name), &requested))?;
        }
        if !scaling_out && let Some(intent) = &replacement.retirement {
            dispatch_replacement(
                slots,
                &fleet.group,
                u32::from(fleet.max_instances.get()),
                intent,
                aws.group(&fleet.group),
                aws.retire_for_replacement(&intent.instance),
            )
            .await?;
        }
        let allow_idle_retirement = replacement.allows_idle_retirement();
        let mut removed = false;
        for member in group.members.iter().filter(|member| member.in_service) {
            let worker = fleet_worker(fleet, &member.id);
            if !scaling_out
                && allow_idle_retirement
                && !removed
                && group.desired > group.min
                && retire_idle(slots, &worker, fleet.idle_seconds, &requests, |request| {
                    fleet_serves(config, fleet, request)
                })?
            {
                aws.retire(&member.id).await?;
                removed = true;
                continue;
            }
            candidates.extend(candidate(
                worker,
                Target {
                    id: member.id.clone(),
                    market: fleet.market,
                    port: fleet.port.get(),
                    slot_resources: fleet.slot_resources,
                    capacity_requested_ms: None,
                    fallback_after_seconds: fleet.fallback_after_seconds,
                    fleet: Some(FleetMembership {
                        group: fleet.group.clone(),
                        launch_template: member.launch_template.clone(),
                    }),
                },
                slots,
                &fleet.name,
            )?);
        }
    }

    let running = view
        .instances
        .iter()
        .filter(|(_, state)| *state == InstanceState::Running);
    let present = running.map(|(instance, _)| instance_worker(instance).name);
    let members = view.fleets.iter().flat_map(|(fleet, group)| {
        let in_service = group.members.iter().filter(|member| member.in_service);
        in_service.map(|member| fleet_worker(fleet, &member.id).name)
    });
    let inventory = Inventory {
        config: Some(config.clone()),
        has_fleet_membership: true,
        refreshed_ms: now_ms(),
        candidates,
        problems,
        present: present.chain(members).collect(),
    };
    slots.briefly(|| slots.save_state("aws-inventory.json", &inventory))?;
    Ok(inventory)
}

/// Log a problem when it appears or changes, and once when all have cleared,
/// so a queue that stays unreadable does not log on every pass.
fn log_changed_problems(previous: &[String], current: &[String]) {
    for problem in changed_problems(previous, current) {
        crate::log_line!("buildpool: controller reconciliation failed for {problem}");
    }
    if current.is_empty() && !previous.is_empty() {
        crate::log_line!("buildpool: every interruption queue is readable again");
    }
}

/// Problems whose subject (the queue and the fleets it holds) was not reported on
/// the previous pass. The AWS error after the subject carries a request id that
/// differs on every call, so it is not compared.
fn changed_problems<'a>(previous: &[String], current: &'a [String]) -> Vec<&'a String> {
    let subject = |problem: &str| {
        problem
            .split_once(": ")
            .map_or(problem, |(head, _)| head)
            .to_owned()
    };
    let seen: Vec<String> = previous.iter().map(|problem| subject(problem)).collect();
    current
        .iter()
        .filter(|problem| !seen.contains(&subject(problem)))
        .collect()
}

// The caller holds RECONCILE_GATE. Recheck AWS while the spare is also fenced.
pub(crate) async fn dispatch_replacement(
    slots: &Slots,
    group: &str,
    configured_max: u32,
    intent: &Retirement,
    observe: impl Future<Output = Result<Group>>,
    retire: impl Future<Output = Result<RetirementRequestOutcome>>,
) -> Result<()> {
    if intent.definitively_rejected {
        return Ok(());
    }
    let Some(_spare_gate) = slots.exclusive(&format!("ec2-{}", intent.spare_instance))? else {
        return Ok(());
    };
    let actual = observe.await?;
    let ceiling = actual.max.min(configured_max);
    if actual.min <= ceiling
        && actual.desired <= ceiling
        && let Some(attempt) = slots.start_replacement_request(
            group,
            &actual,
            intent,
            i64::try_from(now_ms()).unwrap_or(i64::MAX),
        )?
    {
        match retire.await? {
            RetirementRequestOutcome::Accepted => {}
            RetirementRequestOutcome::Rejected => {
                slots.briefly(|| slots.reject_replacement_request(group, intent, attempt))?;
            }
        }
    }
    Ok(())
}

fn retire_idle(
    slots: &Slots,
    worker: &Worker,
    idle: Option<u64>,
    requests: &[Request],
    allows_market: impl Fn(&Request) -> bool,
) -> Result<bool> {
    let Some(seconds) = idle else {
        return Ok(false);
    };
    let Some(_gate) = slots.exclusive(&worker.name)? else {
        return Ok(false);
    };
    let (draining, retiring) = slots.worker_flags(&worker.name)?;
    if draining {
        return Ok(retiring);
    }
    let compatible =
        |request: &Request| request.platform == worker.platform && allows_market(request);
    if requests.iter().any(compatible) || slots.pending()?.iter().any(compatible) {
        slots.reset_idle(&worker.name)?;
        return Ok(false);
    }
    if slots.idle_for(&worker.name)? < Duration::from_secs(seconds) {
        return Ok(false);
    }
    // The marker survives the gate until provider inventory reflects the stop.
    slots
        .mark_retiring(&worker.name)
        .context("marking the idle worker as draining")?;
    Ok(true)
}

#[cfg(test)]
mod tests;
