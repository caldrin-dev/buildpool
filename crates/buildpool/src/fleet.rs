use crate::{
    Market, Provider, SlotResources, Worker,
    aws::{Aws, Group, InstanceState, LaunchTemplate, RetirementRequestOutcome},
    config::{AwsConfig, AwsFleet, AwsInstance},
    controller::Retirement,
    queue::{Request, now_ms},
    slots::Slots,
};
use anyhow::{Context, Result, ensure};
use futures::{StreamExt, stream};
use serde::{Deserialize, Serialize};
use std::{future::Future, time::Duration};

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

#[derive(Clone, Debug, Deserialize, Serialize)]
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
}

pub(crate) fn supports(config: &AwsConfig, request: &Request) -> bool {
    request.needs_aws()
        && (config
            .instances
            .iter()
            .any(|item| item.platform == request.platform)
            || config.fleets.iter().any(|fleet| {
                fleet.platform == request.platform
                    && (fleet.market == Market::OnDemand || request.spot)
            }))
}

pub(crate) fn spot_first(config: &AwsConfig, request: &Request) -> bool {
    request.spot
        && request.needs_aws()
        && config
            .fleets
            .iter()
            .any(|fleet| fleet.market == Market::Spot && fleet.platform == request.platform)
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

#[derive(Clone, Copy)]
struct Capacity {
    desired: u32,
    ready: u32,
    busy_slots: u32,
    draining_slots: u32,
    slots: u32,
    floor: u32,
    ceiling: u32,
}

impl Capacity {
    fn available(self) -> u32 {
        self.desired
            .max(self.ready)
            .saturating_mul(self.slots)
            .saturating_sub(self.busy_slots.saturating_add(self.draining_slots))
    }

    fn scale_target(self, waiting: u32, oldest: u64, scale_after_seconds: u64) -> u32 {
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
struct Demand {
    count: u32,
    oldest: u64,
}

impl Demand {
    fn add(&mut self, request: &Request) {
        self.count = self.count.saturating_add(1);
        self.oldest = self.oldest.max(request.age_seconds());
    }
}

fn assign(
    requests: &[Request],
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
                fleet.platform == request.platform && fleet.market == Market::Spot && request.spot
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

/// The last inventory a refresh saved for this exact configuration.
pub(crate) fn cached(config: &AwsConfig, slots: &Slots) -> Result<Inventory> {
    Ok(slots
        .state::<Inventory>("aws-inventory.json")?
        .filter(|inventory| {
            inventory.config.as_ref() == Some(config) && inventory.has_fleet_membership
        })
        .unwrap_or_default())
}

pub(crate) async fn refresh(config: &AwsConfig, aws: &Aws, slots: &Slots) -> Result<Inventory> {
    let cached = || cached(config, slots);
    let inventory = cached()?;
    if now_ms().saturating_sub(inventory.refreshed_ms) < 2_000 {
        return Ok(inventory);
    }
    let Some(_guard) = slots.exclusive(RECONCILE_GATE)? else {
        return Ok(
            if now_ms().saturating_sub(inventory.refreshed_ms) <= 20_000 {
                inventory
            } else {
                Inventory::default()
            },
        );
    };
    let inventory = cached()?;
    if now_ms().saturating_sub(inventory.refreshed_ms) < 2_000 {
        return Ok(inventory);
    }

    if let Some(queue) = &config.interruption_queue {
        aws.notices(queue, |id| slots.mark_draining(&format!("ec2-{id}")))
            .await?;
    }
    let view = inspect(config, aws).await?;
    for (fleet, group) in &view.fleets {
        slots.observe_fleet_members(&fleet.group, &group.members)?;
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
    let (instance_demand, fleet_demand) = assign(&requests, &view, &instance_capacity, &capacities);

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
            slots.save_state(&format!("capacity-{}", instance.name), &requested)?;
        } else if *state == InstanceState::Running {
            if retire_idle(
                slots,
                &worker,
                instance.idle_seconds,
                &requests,
                |request| allows_on_demand(request, spot_first(config, request), None),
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
        let replacement = slots.fleet_replacement(&fleet.group, group)?;
        let demand = &fleet_demand[i];
        let desired = capacities[i]
            .scale_target(demand.count, demand.oldest, fleet.scale_after_seconds)
            .max(replacement.minimum_desired(capacities[i].ceiling));
        let scaling_out = desired > group.desired;
        if scaling_out {
            let requested = now_ms();
            aws.resize(&fleet.group, desired).await?;
            slots.save_state(&format!("capacity-{}", fleet.name), &requested)?;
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
                    if fleet.market == Market::Spot {
                        request.spot
                    } else {
                        allows_on_demand(
                            request,
                            spot_first(config, request),
                            fleet.fallback_after_seconds,
                        )
                    }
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

    let inventory = Inventory {
        config: Some(config.clone()),
        has_fleet_membership: true,
        refreshed_ms: now_ms(),
        candidates,
    };
    slots.save_state("aws-inventory.json", &inventory)?;
    Ok(inventory)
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
                slots.reject_replacement_request(group, intent, attempt)?;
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
mod tests {
    use super::*;

    #[test]
    fn routes_resource_leases_to_separate_engine_ports() {
        let mut target: Target = serde_json::from_value(serde_json::json!({
            "id": "i-00000000000000001", "market": "on-demand", "port": 1234
        }))
        .unwrap();
        assert_eq!(target.engine_port(2).unwrap(), 1234);
        target.slot_resources = Some(SlotResources {
            cpus: 4.try_into().unwrap(),
            memory_mib: 7168.try_into().unwrap(),
        });
        assert_eq!(target.engine_port(1).unwrap(), 1234);
        assert_eq!(target.engine_port(2).unwrap(), 1235);
        assert!(target.engine_port(0).is_err());
        target.port = u16::MAX;
        assert!(target.engine_port(2).is_err());
    }

    #[test]
    fn assigns_backlog_to_standby_when_running_slots_are_reserved() {
        let directory = tempfile::tempdir().unwrap();
        let slots = Slots::Files(directory.path().into());
        let pilot = AwsInstance {
            name: "pilot".into(),
            instance_id: "i-00000000000000001".into(),
            platform: "linux/amd64".into(),
            slots: 2.try_into().unwrap(),
            port: 1234.try_into().unwrap(),
            slot_resources: None,
            idle_seconds: None,
        };
        let standby = AwsInstance {
            name: "standby".into(),
            instance_id: "i-00000000000000002".into(),
            slots: 6.try_into().unwrap(),
            ..pilot.clone()
        };
        let request = Request {
            platform: pilot.platform.clone(),
            provider: Some(Provider::Aws),
            spot: false,
            submitted_ms: now_ms(),
        };
        let mut view = AwsView {
            instances: vec![
                (&pilot, InstanceState::Running),
                (&standby, InstanceState::Stopped),
            ],
            fleets: Vec::new(),
        };
        let demand = |view: &AwsView<'_>| {
            let available = view
                .instances
                .iter()
                .map(|(instance, state)| instance_available(instance, *state, &slots).unwrap())
                .collect::<Vec<_>>();
            assign(std::slice::from_ref(&request), view, &available, &[])
                .0
                .into_iter()
                .map(|demand| demand.count)
                .collect::<Vec<_>>()
        };

        let pilot_worker = instance_worker(&pilot);
        let _first = slots.try_acquire(&pilot_worker).unwrap().unwrap();
        assert_eq!(demand(&view), [1, 0]);
        let _second = slots.try_acquire(&pilot_worker).unwrap().unwrap();
        assert_eq!(demand(&view), [0, 1]);

        view.instances[0].1 = InstanceState::Stopped;
        view.instances[1].1 = InstanceState::Starting;
        assert_eq!(demand(&view), [0, 1]);
        view.instances[1].1 = InstanceState::Running;
        assert_eq!(demand(&view), [0, 1]);
    }

    #[test]
    fn spot_demand_requests_fallback_at_the_threshold_even_with_in_service_hosts() {
        let config = crate::Config::parse(
            r#"default_platform = "linux/amd64"
[aws]
region = "us-east-2"
[[aws.fleets]]
name = "fallback"
group = "test-on-demand"
market = "on-demand"
platform = "linux/amd64"
slots_per_instance = 1
max_instances = 1
fallback_after_seconds = 60
[[aws.fleets]]
name = "spot"
group = "test-spot"
market = "spot"
platform = "linux/amd64"
slots_per_instance = 1
max_instances = 1"#,
        )
        .unwrap()
        .aws
        .unwrap();
        let view = AwsView {
            instances: vec![],
            fleets: config
                .fleets
                .iter()
                .map(|fleet| {
                    (
                        fleet,
                        Group {
                            desired: 1,
                            min: 0,
                            max: 1,
                            members: vec![],
                            counts_instances: true,
                        },
                    )
                })
                .collect(),
        };
        let mut request = Request {
            platform: "linux/amd64".into(),
            provider: Some(Provider::Aws),
            spot: true,
            submitted_ms: now_ms(),
        };
        let ready = Capacity {
            desired: 1,
            ready: 1,
            busy_slots: 0,
            draining_slots: 0,
            slots: 1,
            floor: 0,
            ceiling: 1,
        };
        let booting = Capacity { ready: 0, ..ready };
        let demand = |request: &Request, spot: Capacity| {
            assign(std::slice::from_ref(request), &view, &[], &[ready, spot])
                .1
                .into_iter()
                .map(|demand| demand.count)
                .collect::<Vec<_>>()
        };

        assert_eq!(demand(&request, ready), [0, 1]);
        assert_eq!(demand(&request, booting), [0, 1]);
        request.submitted_ms = now_ms().saturating_sub(61_000);
        assert_eq!(demand(&request, ready), [1, 0]);
        assert_eq!(demand(&request, booting), [1, 0]);
        request.spot = false;
        assert_eq!(demand(&request, ready), [1, 0]);
    }

    #[test]
    fn idle_retirement_and_aws_drain_preserve_active_leases() {
        let directory = tempfile::tempdir().unwrap();
        let config = r#"default_platform = "linux/amd64"
[[workers]]
name = "test-engine"
provider = "aws"
platform = "linux/amd64"
slots = 2
engine = "tcp://127.0.0.1:1234""#;
        let worker = crate::Config::parse(config).unwrap().workers.remove(0);
        let slots = Slots::Sqlite(
            crate::controller::Database::open(&directory.path().join("test.sqlite"), config)
                .unwrap(),
        );
        let lease = slots.try_acquire(&worker).unwrap().unwrap();
        let eligible = |_: &Request| true;
        assert!(!retire_idle(&slots, &worker, Some(0), &[], eligible).unwrap());

        slots.mark_draining(&worker.name).unwrap();
        assert_eq!(slots.occupied(&worker).unwrap(), 1);
        assert!(slots.try_acquire(&worker).unwrap().is_none());
        drop(lease);
        assert_eq!(slots.occupied(&worker).unwrap(), 0);
        assert!(!retire_idle(&slots, &worker, Some(0), &[], eligible).unwrap());
        assert_eq!(slots.worker_flags(&worker.name).unwrap(), (true, false));

        slots.clear_draining(&worker.name).unwrap();
        assert!(retire_idle(&slots, &worker, Some(0), &[], eligible).unwrap());
        assert_eq!(slots.worker_flags(&worker.name).unwrap(), (true, true));
        assert!(slots.try_acquire(&worker).unwrap().is_none());
    }

    #[test]
    fn starts_one_worker_from_zero_and_accounts_for_pending_slots() {
        let empty = Capacity {
            desired: 0,
            ready: 0,
            busy_slots: 0,
            draining_slots: 0,
            slots: 8,
            floor: 0,
            ceiling: 4,
        };
        assert_eq!(empty.scale_target(16, 0, 20), 1);
        let starting = Capacity {
            desired: 1,
            ..empty
        };
        assert_eq!(starting.scale_target(8, 25, 20), 1);
        assert_eq!(starting.scale_target(9, 10, 20), 1);
        assert_eq!(starting.scale_target(9, 25, 20), 2);
        assert_eq!(starting.scale_target(1000, 25, 20), 4);
    }
}
