use super::*;

const CI_QUEUE: &str = "https://sqs.us-east-2.amazonaws.com/123456789012/ci-interruptions";
const DEV_QUEUE: &str = "https://sqs.us-east-2.amazonaws.com/123456789012/dev-interruptions";

fn aws(contents: &str) -> AwsConfig {
    Config::parse(contents).unwrap().aws.unwrap()
}

fn rejection(contents: &str) -> String {
    format!("{:#}", Config::parse(contents).unwrap_err())
}

/// One fixed instance named `builder` and one fleet named `pool` under `[aws]`.
fn single(aws_lines: &str, instance_lines: &str, market: &str, fleet_lines: &str) -> String {
    format!(
        "default_platform = 'linux/amd64'\n[aws]\nregion = 'us-east-2'\n{aws_lines}\n\
         [[aws.instances]]\nname = 'builder'\ninstance_id = 'i-00000000000000001'\n\
         platform = 'linux/amd64'\nslots = 1\n{instance_lines}\n\
         [[aws.fleets]]\nname = 'pool'\ngroup = 'buildpool-pool'\nmarket = '{market}'\n\
         platform = 'linux/amd64'\nslots_per_instance = 2\nmax_instances = 2\n{fleet_lines}\n"
    )
}

#[test]
fn leased_egress_needs_a_leasing_worker_and_defaults_its_proxy() {
    let config = |provider: &str, engine: &str| {
        format!(
            "default_platform = 'linux/amd64'\n[[workers]]\nname = 'agent'\n\
             provider = '{provider}'\nplatform = 'linux/amd64'\nslots = 1\n{engine}\n\
             [leased_egress]\npublic_key = 'key'\n"
        )
    };
    // An agent that leases nothing would never use the key it pins.
    let error = rejection(&config("mac", ""));
    assert!(
        error.contains("[leased_egress] belongs in a pull agent config"),
        "{error}"
    );
    let leasing = config("aws", "engine = 'tailscale://tail.ts.net:1234'");
    let pinned = |contents: &str| {
        let file = Config::parse_file(contents).unwrap();
        let settings = file.leased_egress.unwrap();
        (settings.public_key, settings.proxy)
    };
    let key = || "key".to_owned();
    assert_eq!(pinned(&leasing), (key(), "http://10.87.0.1:3128".into()));
    let elsewhere = format!("{leasing}proxy = 'http://10.0.0.1:1'\n");
    assert_eq!(pinned(&elsewhere), (key(), "http://10.0.0.1:1".into()));
}

#[test]
fn the_example_configuration_still_parses() {
    let example = include_str!("../../../../buildpool.example.toml");
    Config::parse(example).unwrap();
    // The commented AWS section is the documented shape: it must parse too.
    let aws_section = example
        .lines()
        .skip_while(|line| *line != "# [aws]")
        .map(|line| {
            line.strip_prefix("# ")
                .unwrap_or(line.trim_start_matches('#'))
        })
        // Keep settings and tables and leave out prose comments.
        .filter(|line| {
            line.starts_with('[')
                || line.split_once(" = ").is_some_and(|(key, _)| {
                    key.bytes()
                        .all(|byte| byte.is_ascii_lowercase() || byte == b'_')
                })
        })
        .collect::<Vec<_>>()
        .join("\n");
    let config =
        Config::parse(&format!("default_platform = 'linux/arm64'\n{aws_section}")).unwrap();
    let aws = config.aws.unwrap();
    // The documented overrides take effect.
    let ci_builder = aws.instances.iter().find(|i| i.name == "ci-builder");
    assert_eq!(
        ci_builder.map(|instance| aws.instance_transport(instance)),
        Some(Transport::Ssm),
        "{aws_section}"
    );
    let ci_spot = aws.fleets.iter().find(|f| f.name == "ci-spot-builders");
    assert!(
        ci_spot.is_some_and(|fleet| aws.fleet_queue(fleet) != aws.interruption_queue.as_deref()),
        "{aws_section}"
    );
}

#[test]
fn resolves_each_entry_transport_and_queue_from_its_overrides_and_the_defaults() {
    let studio =
        format!("tailscale_dns_suffix = 'example.ts.net'\ninterruption_queue = '{DEV_QUEUE}'");
    let own_queue = format!("interruption_queue = '{CI_QUEUE}'");
    let tailscale = Transport::Tailscale("example.ts.net");
    let own = Transport::Tailscale("own.ts.net");
    for (aws_lines, instance_lines, market, fleet_lines, instance, fleet, queue) in [
        // Single-block configurations resolve exactly as before.
        (
            studio.as_str(),
            "",
            "spot",
            "",
            tailscale,
            tailscale,
            Some(DEV_QUEUE),
        ),
        ("", "", "spot", "", Transport::Ssm, Transport::Ssm, None),
        // Entry overrides.
        (
            studio.as_str(),
            "transport = 'ssm'",
            "spot",
            own_queue.as_str(),
            Transport::Ssm,
            tailscale,
            Some(CI_QUEUE),
        ),
        (
            "",
            "tailscale_dns_suffix = 'own.ts.net'",
            "spot",
            "transport = 'tailscale'\ntailscale_dns_suffix = 'own.ts.net'",
            own,
            own,
            None,
        ),
        // On-Demand capacity gets no Spot notices and relies on no queue.
        (
            studio.as_str(),
            "",
            "on-demand",
            "",
            tailscale,
            tailscale,
            None,
        ),
    ] {
        let source = single(aws_lines, instance_lines, market, fleet_lines);
        let config = aws(&source);
        assert_eq!(
            config.instance_transport(&config.instances[0]),
            instance,
            "{source}"
        );
        assert_eq!(config.fleet_transport(&config.fleets[0]), fleet, "{source}");
        assert_eq!(config.fleet_queue(&config.fleets[0]), queue, "{source}");
    }
}

#[test]
fn reads_every_distinct_queue_once() {
    let config = aws(&format!(
        "default_platform = 'linux/amd64'\n\
         [aws]\nregion = 'us-east-2'\ninterruption_queue = '{CI_QUEUE}'\n\
         [[aws.fleets]]\nname = 'ci-spot'\ngroup = 'ci-spot'\nmarket = 'spot'\n\
         platform = 'linux/amd64'\nslots_per_instance = 2\nmax_instances = 2\n\
         [[aws.fleets]]\nname = 'dev-spot'\ngroup = 'dev-spot'\nmarket = 'spot'\n\
         platform = 'linux/amd64'\nslots_per_instance = 2\nmax_instances = 2\n\
         interruption_queue = '{DEV_QUEUE}'\n\
         [[aws.fleets]]\nname = 'other-spot'\ngroup = 'other-spot'\nmarket = 'spot'\n\
         platform = 'linux/arm64'\nslots_per_instance = 2\nmax_instances = 2\n\
         interruption_queue = '{DEV_QUEUE}'\n"
    ));
    assert_eq!(
        config.queues().into_iter().collect::<Vec<_>>(),
        [CI_QUEUE, DEV_QUEUE]
    );
    assert!(aws(&single("", "", "spot", "")).queues().is_empty());
}

#[test]
fn unset_overrides_stay_out_of_the_serialized_config() {
    // aws-inventory.json embeds this config. Buildpool 0.11.0 rejects unknown
    // fields, so a rollback must find only the fields it knows.
    let known_instance = [
        "name",
        "instance_id",
        "platform",
        "slots",
        "port",
        "slot_resources",
        "idle_seconds",
    ];
    let known_fleet = [
        "name",
        "group",
        "market",
        "platform",
        "slots_per_instance",
        "port",
        "slot_resources",
        "max_instances",
        "idle_seconds",
        "scale_after_seconds",
        "fallback_after_seconds",
    ];
    let defaults = aws(&single(
        &format!("tailscale_dns_suffix = 'example.ts.net'\ninterruption_queue = '{DEV_QUEUE}'"),
        "",
        "spot",
        "",
    ));
    let json = serde_json::to_value(&defaults).unwrap();
    for (entry, known) in [
        (&json["instances"][0], &known_instance[..]),
        (&json["fleets"][0], &known_fleet[..]),
    ] {
        for key in entry.as_object().unwrap().keys() {
            assert!(known.contains(&key.as_str()), "{key} in {entry}");
        }
    }
    // Overrides that are set still round-trip.
    let overrides = aws(&single(
        "",
        "transport = 'ssm'",
        "spot",
        &format!("tailscale_dns_suffix = 'example.ts.net'\ninterruption_queue = '{CI_QUEUE}'"),
    ));
    let round_trip: AwsConfig =
        serde_json::from_value(serde_json::to_value(&overrides).unwrap()).unwrap();
    assert_eq!(round_trip, overrides);
}

#[test]
fn pull_leases_only_needs_a_tailscale_entry() {
    let flag = "pull_leases_only = true";
    let suffix = "tailscale_dns_suffix = 'example.ts.net'";
    // Unset, the flag defaults to false.
    let plain = aws(&single(suffix, "", "spot", ""));
    assert!(!plain.instances[0].pull_leases_only && !plain.fleets[0].pull_leases_only);
    // On Tailscale through the [aws] default or the entry's own override.
    let flagged = aws(&single(suffix, flag, "spot", flag));
    assert!(flagged.instances[0].pull_leases_only && flagged.fleets[0].pull_leases_only);
    let own = aws(&single(
        "",
        &format!("{flag}\n{suffix}"),
        "on-demand",
        &format!("{flag}\ntransport = 'tailscale'\n{suffix}"),
    ));
    assert!(own.instances[0].pull_leases_only && own.fleets[0].pull_leases_only);
    // Behind SSM, by default or by override, nothing could use the entry.
    for (contents, name) in [
        (single("", flag, "spot", ""), "builder"),
        (single("", "", "spot", flag), "pool"),
        (
            single(suffix, &format!("{flag}\ntransport = 'ssm'"), "spot", ""),
            "builder",
        ),
        (
            single(
                suffix,
                "",
                "on-demand",
                &format!("{flag}\ntransport = 'ssm'"),
            ),
            "pool",
        ),
    ] {
        let error = rejection(&contents);
        assert!(
            error.contains(&format!(
                "{name} sets pull_leases_only but is reached over SSM"
            )),
            "{error}"
        );
    }
}

/// The controller keeps config TOML as applied, and aws-inventory.json embeds
/// the parsed form: both carry the flag back unchanged. The controller database
/// exists only with the `engine` feature.
#[cfg(feature = "engine")]
#[test]
fn pull_leases_only_round_trips_through_config_history_and_the_inventory() {
    let suffix = "tailscale_dns_suffix = 'example.ts.net'";
    let flagged = single(
        suffix,
        "pull_leases_only = true",
        "spot",
        "pull_leases_only = true",
    );
    let dir = tempfile::tempdir().unwrap();
    let database = crate::controller::Database::open(
        &dir.path().join("controller.sqlite"),
        &single(suffix, "", "spot", ""),
    )
    .unwrap();
    let current = database.config().unwrap();
    database
        .replace_config(current.version, &flagged)
        .unwrap()
        .unwrap();
    let applied = aws(&database.config().unwrap().toml);
    assert_eq!(applied, aws(&flagged));
    let json = serde_json::to_value(&applied).unwrap();
    assert_eq!(json["instances"][0]["pull_leases_only"], true);
    assert_eq!(json["fleets"][0]["pull_leases_only"], true);
    let round_trip: AwsConfig = serde_json::from_value(json).unwrap();
    assert_eq!(round_trip, applied);
}

#[test]
fn accepts_sqs_queue_urls() {
    for queue in [
        CI_QUEUE,
        "https://sqs.us-east-2.amazonaws.com/123456789012/notices.fifo",
        "https://sqs.cn-north-1.amazonaws.com.cn/123456789012/notices",
        "https://vpce-0123456789abcdef0-abcdefgh.sqs.us-east-2.vpce.amazonaws.com/123456789012/notices",
        "https://us-east-2.queue.amazonaws.com/123456789012/notices",
    ] {
        aws(&single(
            &format!("interruption_queue = '{queue}'"),
            "",
            "spot",
            "",
        ));
    }
}

#[test]
fn rejects_contradictory_incomplete_or_misplaced_settings() {
    // Each rejection names the entry and the setting at fault.
    let queue = |url: &str| format!("interruption_queue = '{url}'");
    let ts = "tailscale_dns_suffix = 'example.ts.net'".to_owned();
    for (aws_lines, instance, market, fleet, entry, setting) in [
        (
            String::new(),
            "transport = 'ssm'\ntailscale_dns_suffix = 'example.ts.net'",
            "spot",
            String::new(),
            "builder",
            "tailscale_dns_suffix",
        ),
        (
            ts.clone(),
            "",
            "spot",
            format!("transport = 'ssm'\n{ts}"),
            "pool",
            "tailscale_dns_suffix",
        ),
        (
            String::new(),
            "",
            "spot",
            "transport = 'tailscale'".into(),
            "pool",
            "tailscale_dns_suffix",
        ),
        (
            String::new(),
            "tailscale_dns_suffix = 'example.com'",
            "spot",
            String::new(),
            "builder",
            "Tailscale MagicDNS suffix",
        ),
        (
            String::new(),
            "",
            "on-demand",
            queue(CI_QUEUE),
            "pool",
            "interruption_queue",
        ),
        (
            String::new(),
            "",
            "spot",
            queue(""),
            "pool",
            "interruption_queue",
        ),
        (
            queue(&format!(" {CI_QUEUE}")),
            "",
            "spot",
            String::new(),
            "[aws]",
            "interruption_queue",
        ),
        (
            queue("http://sqs.us-east-2.amazonaws.com/123456789012/ci"),
            "",
            "spot",
            String::new(),
            "[aws]",
            "interruption_queue",
        ),
        (
            String::new(),
            "",
            "spot",
            queue("https://sqs.example/ci"),
            "pool",
            "interruption_queue",
        ),
        (
            String::new(),
            "",
            "spot",
            queue("https://sqs.us-east-2.amazonaws.com/ci-interruptions"),
            "pool",
            "interruption_queue",
        ),
        (
            String::new(),
            "",
            "spot",
            queue("arn:aws:sqs:us-east-2:123456789012:ci-interruptions"),
            "pool",
            "interruption_queue",
        ),
    ] {
        let config = single(&aws_lines, instance, market, &fleet);
        let message = rejection(&config);
        assert!(
            message.contains(entry) && message.contains(setting),
            "{message}\n{config}"
        );
    }
}

#[test]
fn resource_slot_ports_follow_each_entry_transport() {
    let resources = "slot_resources = { cpus = 4, memory_mib = 7168 }\nport = 65535";
    // Tailscale needs a second port range above the engine ports.
    for (aws_lines, instance_lines, accepted) in [
        (
            "tailscale_dns_suffix = 'example.ts.net'",
            format!("transport = 'ssm'\n{resources}"),
            true,
        ),
        (
            "",
            format!("tailscale_dns_suffix = 'example.ts.net'\n{resources}"),
            false,
        ),
    ] {
        let config = single(aws_lines, &instance_lines, "spot", "");
        assert_eq!(Config::parse(&config).is_ok(), accepted, "{config}");
    }
}
