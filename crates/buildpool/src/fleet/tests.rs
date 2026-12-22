use super::*;

#[test]
fn an_unreadable_queue_is_reported_once_whatever_its_request_ids() {
    let queue =
        "interruption queue https://sqs.us-east-2.amazonaws.com/1/q is unreadable, holding spot";
    let first = vec![format!("{queue}: AccessDenied (aws_request_id: a)")];
    let again = vec![format!("{queue}: AccessDenied (aws_request_id: b)")];
    let more = vec![
        again[0].clone(),
        "interruption queue https://sqs.us-east-2.amazonaws.com/1/r is unreadable: timeout"
            .to_owned(),
    ];
    let cases: [(&[String], &[String], usize); 4] = [
        (&[], &first, 1),
        (&first, &again, 0),
        (&again, &more, 1),
        (&more, &[], 0),
    ];
    for (previous, current, logged) in cases {
        assert_eq!(
            changed_problems(previous, current).len(),
            logged,
            "{previous:?} -> {current:?}"
        );
    }
}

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
fn reaches_each_target_through_the_transport_of_its_entry() {
    let config = crate::Config::parse(
        "default_platform = 'linux/amd64'\n[aws]\nregion = 'us-east-2'\n\
         tailscale_dns_suffix = 'example.ts.net'\n\
         [[aws.instances]]\nname = 'ci-linux'\ninstance_id = 'i-00000000000000001'\n\
         platform = 'linux/amd64'\nslots = 2\ntransport = 'ssm'\n\
         [[aws.fleets]]\nname = 'dev-spot'\ngroup = 'dev-spot'\nmarket = 'spot'\n\
         platform = 'linux/amd64'\nslots_per_instance = 2\nmax_instances = 2\n",
    )
    .unwrap()
    .aws
    .unwrap();
    let target = |id: &str, group: Option<&str>| Target {
        id: id.into(),
        market: Market::OnDemand,
        port: 1234,
        slot_resources: None,
        capacity_requested_ms: None,
        fallback_after_seconds: None,
        fleet: group.map(|group| FleetMembership {
            group: group.into(),
            launch_template: None,
        }),
    };
    assert_eq!(
        transport(&config, &target("i-00000000000000001", None)).unwrap(),
        Transport::Ssm
    );
    assert_eq!(
        transport(&config, &target("i-00000000000000002", Some("dev-spot"))).unwrap(),
        Transport::Tailscale("example.ts.net")
    );
    let removed = transport(&config, &target("i-00000000000000003", Some("gone")));
    assert!(format!("{:#}", removed.unwrap_err()).contains("no longer in the AWS configuration"));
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
        transport: None,
        tailscale_dns_suffix: None,
        pull_leases_only: false,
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
        pull: false,
    };
    let config = crate::Config::parse(
        "default_platform = 'linux/amd64'\n[aws]\nregion = 'us-east-2'\n\
         [[aws.instances]]\nname = 'pilot'\ninstance_id = 'i-00000000000000001'\n\
         platform = 'linux/amd64'\nslots = 2\n",
    )
    .unwrap()
    .aws
    .unwrap();
    let mut view = AwsView {
        instances: vec![
            (&pilot, InstanceState::Running),
            (&standby, InstanceState::Stopped),
        ],
        fleets: Vec::new(),
        held: BTreeSet::new(),
    };
    let demand = |view: &AwsView<'_>| {
        let available = view
            .instances
            .iter()
            .map(|(instance, state)| instance_available(instance, *state, &slots).unwrap())
            .collect::<Vec<_>>();
        assign(
            std::slice::from_ref(&request),
            &config,
            view,
            &available,
            &[],
        )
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
fn demand_goes_elsewhere_while_an_engine_found_dead_cools_down() {
    let directory = tempfile::tempdir().unwrap();
    let instance = |id: u8| {
        format!(
            "[[aws.instances]]\nname = 'ci-{id}'\ninstance_id = 'i-0000000000000000{id}'\n\
             platform = 'linux/amd64'\nslots = 2\n"
        )
    };
    let text = format!(
        "default_platform = 'linux/amd64'\n[aws]\nregion = 'us-east-2'\n\
         tailscale_dns_suffix = 'example.ts.net'\n{}{}",
        instance(1),
        instance(2)
    );
    let config = crate::Config::parse(&text).unwrap().aws.unwrap();
    let database =
        crate::controller::Database::open(&directory.path().join("test.sqlite"), &text).unwrap();
    let dead = instance_worker(&config.instances[0]);
    database.found_dead(&dead.name);
    let slots = Slots::Sqlite(database);
    let states = [InstanceState::Running, InstanceState::Stopped];
    let view = AwsView {
        instances: config.instances.iter().zip(states).collect(),
        fleets: Vec::new(),
        held: BTreeSet::new(),
    };
    let available: Vec<u32> = view
        .instances
        .iter()
        .map(|(instance, state)| instance_available(instance, *state, &slots).unwrap())
        .collect();
    let requests = [aws_request(false, true, 0)];
    let (demand, _) = assign(&requests, &config, &view, &available, &[]);
    let demand: Vec<u32> = demand.iter().map(|demand| demand.count).collect();
    assert_eq!(demand, [0, 1]);
    // A fleet scales out as it does when that member is busy.
    let fleet = Capacity {
        desired: 1,
        ready: 1,
        busy_slots: slots.occupied(&dead).unwrap(),
        draining_slots: 0,
        slots: 2,
        floor: 0,
        ceiling: 4,
    };
    assert_eq!(fleet.scale_target(1, 20, 20), 2);
    // Nothing marks the worker for a stop.
    assert_eq!(slots.worker_flags(&dead.name).unwrap(), (false, false));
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
        held: BTreeSet::new(),
    };
    let mut request = Request {
        platform: "linux/amd64".into(),
        provider: Some(Provider::Aws),
        spot: true,
        submitted_ms: now_ms(),
        pull: false,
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
        assign(
            std::slice::from_ref(request),
            &config,
            &view,
            &[],
            &[ready, spot],
        )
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
fn pull_demand_counts_only_toward_entries_reachable_over_tailscale() {
    let config = crate::Config::parse(
        "default_platform = 'linux/amd64'\n[aws]\nregion = 'us-east-2'\n\
         tailscale_dns_suffix = 'example.ts.net'\n\
         [[aws.instances]]\nname = 'ci-linux'\ninstance_id = 'i-00000000000000001'\n\
         platform = 'linux/amd64'\nslots = 2\ntransport = 'ssm'\n\
         [[aws.fleets]]\nname = 'ci-on-demand'\ngroup = 'ci-on-demand'\n\
         market = 'on-demand'\nplatform = 'linux/amd64'\nslots_per_instance = 2\n\
         max_instances = 1\ntransport = 'ssm'\n\
         [[aws.fleets]]\nname = 'dev-on-demand'\ngroup = 'dev-on-demand'\n\
         market = 'on-demand'\nplatform = 'linux/amd64'\nslots_per_instance = 2\n\
         max_instances = 1\n",
    )
    .unwrap()
    .aws
    .unwrap();
    let group = || Group {
        desired: 0,
        min: 0,
        max: 1,
        members: vec![],
        counts_instances: true,
    };
    let view = AwsView {
        instances: vec![(&config.instances[0], InstanceState::Stopped)],
        fleets: vec![(&config.fleets[0], group()), (&config.fleets[1], group())],
        held: BTreeSet::new(),
    };
    let capacity = Capacity {
        desired: 0,
        ready: 0,
        busy_slots: 0,
        draining_slots: 0,
        slots: 2,
        floor: 0,
        ceiling: 1,
    };
    let demand = |pull: bool| {
        let request = Request {
            platform: "linux/amd64".into(),
            provider: Some(Provider::Aws),
            spot: false,
            submitted_ms: now_ms(),
            pull,
        };
        let (instances, fleets) = assign(
            std::slice::from_ref(&request),
            &config,
            &view,
            &[2],
            &[capacity, capacity],
        );
        (
            instances
                .iter()
                .map(|demand| demand.count)
                .collect::<Vec<_>>(),
            fleets.iter().map(|demand| demand.count).collect::<Vec<_>>(),
        )
    };

    // Both fleets are at zero, so push demand lands on the SSM instance.
    assert_eq!(demand(false), (vec![1], vec![0, 0]));
    // Pull demand skips the SSM instance and the SSM fleet listed before the
    // Tailscale fleet, and scales only the Tailscale fleet.
    assert_eq!(demand(true), (vec![0], vec![0, 1]));
}

const AWS_HEAD: &str = "default_platform = 'linux/amd64'\n[aws]\nregion = 'us-east-2'\n\
    tailscale_dns_suffix = 'example.ts.net'\n\
    [[aws.instances]]\nname = 'ci-linux'\ninstance_id = 'i-00000000000000001'\n\
    platform = 'linux/amd64'\nslots = 2\ntransport = 'ssm'\n";
const SSM_SPOT: &str = "[[aws.fleets]]\nname = 'ssm-spot'\ngroup = 'ssm-spot'\nmarket = 'spot'\n\
    platform = 'linux/amd64'\nslots_per_instance = 2\nmax_instances = 1\ntransport = 'ssm'\n";
const TAILSCALE_SPOT: &str = "[[aws.fleets]]\nname = 'ts-spot'\ngroup = 'ts-spot'\nmarket = 'spot'\n\
    platform = 'linux/amd64'\nslots_per_instance = 2\nmax_instances = 1\n";
const TAILSCALE_ON_DEMAND: &str = "[[aws.fleets]]\nname = 'ts-on-demand'\ngroup = 'ts-on-demand'\n\
    market = 'on-demand'\nplatform = 'linux/amd64'\nslots_per_instance = 2\nmax_instances = 1\n\
    fallback_after_seconds = 60\n";
fn aws_request(spot: bool, pull: bool, age_seconds: u64) -> Request {
    Request {
        platform: "linux/amd64".into(),
        provider: Some(Provider::Aws),
        spot,
        submitted_ms: now_ms() - age_seconds * 1_000,
        pull,
    }
}

#[test]
fn spot_demand_for_a_pull_lease_chooses_only_tailscale_fleets() {
    let config = aws_config(&[SSM_SPOT, TAILSCALE_SPOT, TAILSCALE_ON_DEMAND]);
    let group = || Group {
        desired: 0,
        min: 0,
        max: 1,
        members: vec![],
        counts_instances: true,
    };
    let view = AwsView {
        instances: vec![],
        fleets: config.fleets.iter().map(|fleet| (fleet, group())).collect(),
        held: BTreeSet::new(),
    };
    let capacity = Capacity {
        desired: 0,
        ready: 0,
        busy_slots: 0,
        draining_slots: 0,
        slots: 2,
        floor: 0,
        ceiling: 1,
    };
    let demand = |request: Request| {
        assign(&[request], &config, &view, &[], &[capacity; 3])
            .1
            .iter()
            .map(|demand| demand.count)
            .collect::<Vec<_>>()
    };
    // Push Spot demand takes the first Spot fleet, which sits behind SSM.
    assert_eq!(demand(aws_request(true, false, 0)), [1, 0, 0]);
    // Pull Spot demand skips it for the Tailscale Spot fleet.
    assert_eq!(demand(aws_request(true, true, 0)), [0, 1, 0]);
}

fn aws_config(fleets: &[&str]) -> AwsConfig {
    crate::Config::parse(&format!("{AWS_HEAD}{}", fleets.concat()))
        .unwrap()
        .aws
        .unwrap()
}

fn fleet_demand(config: &AwsConfig, request: Request) -> Vec<u32> {
    let group = || Group {
        desired: 0,
        min: 0,
        max: 1,
        members: vec![],
        counts_instances: true,
    };
    let view = AwsView {
        instances: vec![],
        fleets: config.fleets.iter().map(|fleet| (fleet, group())).collect(),
        held: BTreeSet::new(),
    };
    let capacity = Capacity {
        desired: 0,
        ready: 0,
        busy_slots: 0,
        draining_slots: 0,
        slots: 2,
        floor: 0,
        ceiling: 1,
    };
    let capacities = vec![capacity; config.fleets.len()];
    assign(&[request], config, &view, &[], &capacities)
        .1
        .iter()
        .map(|demand| demand.count)
        .collect()
}

#[test]
fn a_pull_request_is_not_spot_first_when_only_an_ssm_spot_fleet_exists() {
    let config = aws_config(&[SSM_SPOT, TAILSCALE_ON_DEMAND]);
    for age in [0, 600] {
        // The SSM Spot fleet cannot serve a pull lease, so On-Demand scales at
        // once, as pull offers allow, before and after the fallback age.
        assert!(
            !spot_first(&config, &aws_request(true, true, age)),
            "age {age}"
        );
        assert_eq!(fleet_demand(&config, aws_request(true, true, age)), [0, 1]);
    }
    // A push request still waits for its Spot fleet until the fallback age.
    assert!(spot_first(&config, &aws_request(true, false, 0)));
    assert_eq!(fleet_demand(&config, aws_request(true, false, 0)), [1, 0]);
    assert_eq!(fleet_demand(&config, aws_request(true, false, 600)), [0, 1]);
}

#[test]
fn pull_demand_does_not_keep_an_ssm_entry_from_idling() {
    let config = aws_config(&[SSM_SPOT, TAILSCALE_SPOT, TAILSCALE_ON_DEMAND]);
    let instance = &config.instances[0];
    let (ssm_spot, ts_spot, ts_on_demand) =
        (&config.fleets[0], &config.fleets[1], &config.fleets[2]);
    let push = aws_request(false, false, 0);
    let pull = aws_request(false, true, 0);
    assert!(instance_serves(&config, instance, &push));
    assert!(!instance_serves(&config, instance, &pull));
    assert!(fleet_serves(
        &config,
        ssm_spot,
        &aws_request(true, false, 0)
    ));
    assert!(!fleet_serves(
        &config,
        ssm_spot,
        &aws_request(true, true, 0)
    ));
    assert!(fleet_serves(&config, ts_spot, &aws_request(true, true, 0)));
    assert!(fleet_serves(&config, ts_on_demand, &pull));

    let directory = tempfile::tempdir().unwrap();
    let worker = instance_worker(instance);
    let database = crate::controller::Database::open(
        &directory.path().join("test.sqlite"),
        &format!("{AWS_HEAD}{SSM_SPOT}{TAILSCALE_SPOT}{TAILSCALE_ON_DEMAND}"),
    )
    .unwrap();
    let slots = Slots::Sqlite(database);
    let serves = |request: &Request| instance_serves(&config, instance, request);
    assert!(!retire_idle(&slots, &worker, Some(0), &[push], serves).unwrap());
    slots.reset_idle(&worker.name).unwrap();
    assert!(retire_idle(&slots, &worker, Some(0), &[pull], serves).unwrap());
}

/// An entry kept for pull leases counts only pull demand: it scales, waits for
/// Spot and stays up for pull tickets as any Tailscale entry, never for push.
#[test]
fn a_pull_leases_only_entry_counts_only_pull_demand() {
    let flag = |entry: &str| format!("{entry}pull_leases_only = true\n");
    let config = aws_config(&[&flag(TAILSCALE_SPOT), &flag(TAILSCALE_ON_DEMAND)]);
    let (spot, on_demand) = (&config.fleets[0], &config.fleets[1]);
    // Pull demand behaves as on unflagged Tailscale fleets: Spot first, then
    // On-Demand after the fallback age.
    for (age, pull_demand) in [(0, [1, 0]), (600, [0, 1])] {
        let push = aws_request(true, false, age);
        let pull = aws_request(true, true, age);
        // Push demand has no fleet left, so it waits for the SSM instance.
        assert!(!spot_first(&config, &push), "age {age}");
        assert_eq!(fleet_demand(&config, push.clone()), [0, 0], "age {age}");
        assert!(!fleet_serves(&config, spot, &push));
        assert!(!fleet_serves(&config, on_demand, &push));
        assert!(spot_first(&config, &pull), "age {age}");
        assert_eq!(
            fleet_demand(&config, pull.clone()),
            pull_demand,
            "age {age}"
        );
        assert!(fleet_serves(&config, spot, &pull));
    }
    assert!(fleet_serves(
        &config,
        on_demand,
        &aws_request(true, true, 600)
    ));

    let instance = crate::Config::parse(&format!(
        "{}tailscale_dns_suffix = 'example.ts.net'\npull_leases_only = true\n",
        AWS_HEAD.replace("transport = 'ssm'\n", "")
    ))
    .unwrap()
    .aws
    .unwrap();
    let push = aws_request(false, false, 0);
    let pull = aws_request(false, true, 0);
    assert!(!instance_serves(&instance, &instance.instances[0], &push));
    assert!(instance_serves(&instance, &instance.instances[0], &pull));

    // Admission looks the flag up from the entry that produced the target.
    let target = |id: &str, group: Option<&str>| Target {
        id: id.into(),
        market: Market::OnDemand,
        port: 1234,
        slot_resources: None,
        capacity_requested_ms: None,
        fallback_after_seconds: None,
        fleet: group.map(|group| FleetMembership {
            group: group.into(),
            launch_template: None,
        }),
    };
    let fixed = target("i-00000000000000001", None);
    assert!(!admits(&instance, &push, &fixed));
    assert!(admits(&instance, &pull, &fixed));
    let member = target("i-0000000000000000a", Some("ts-on-demand"));
    assert!(!admits(&config, &push, &member));
    // The unflagged SSM instance and a target gone from the configuration
    // stay candidates; the latter fails at connection as before.
    assert!(admits(&config, &push, &fixed));
    assert!(admits(&config, &push, &target("i-0000000000000000b", None)));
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
        crate::controller::Database::open(&directory.path().join("test.sqlite"), config).unwrap(),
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

/// A controller-run job fails fast when every AWS entry for its platform
/// serves pull leases only; a pull lease and an unflagged entry still count.
#[test]
fn a_platform_with_only_pull_leases_only_entries_is_unsupported_for_controller_jobs() {
    let flag = |entry: &str| format!("{entry}pull_leases_only = true\n");
    let tailscale_head = AWS_HEAD.replace("transport = 'ssm'\n", "");
    let parse = |head: &str, fleets: &[&str]| {
        crate::Config::parse(&format!("{head}{}", fleets.concat()))
            .unwrap()
            .aws
            .unwrap()
    };
    let flagged_head = flag(&tailscale_head);
    let only_flagged = parse(
        &flagged_head,
        &[&flag(TAILSCALE_SPOT), &flag(TAILSCALE_ON_DEMAND)],
    );
    for spot in [false, true] {
        assert!(!supports(&only_flagged, &aws_request(spot, false, 0)));
        assert!(supports(&only_flagged, &aws_request(spot, true, 0)));
    }
    // One unflagged fleet, an SSM instance or an unflagged instance is enough.
    let unflagged_fleet = parse(&flagged_head, &[&flag(TAILSCALE_SPOT), TAILSCALE_ON_DEMAND]);
    assert!(supports(&unflagged_fleet, &aws_request(false, false, 0)));
    let ssm_instance = parse(AWS_HEAD, &[&flag(TAILSCALE_ON_DEMAND)]);
    assert!(supports(&ssm_instance, &aws_request(false, false, 0)));
    let unflagged_instance = parse(&tailscale_head, &[&flag(TAILSCALE_ON_DEMAND)]);
    assert!(supports(&unflagged_instance, &aws_request(false, false, 0)));
    // A flagged Spot fleet alone gives an On-Demand request nothing either.
    let spot_only = parse(&flagged_head, &[&flag(TAILSCALE_SPOT)]);
    assert!(!supports(&spot_only, &aws_request(false, false, 0)));
}
