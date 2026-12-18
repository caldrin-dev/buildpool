use super::*;

const CI_QUEUE: &str = "https://sqs.us-east-2.amazonaws.com/123456789012/ci-interruptions";
const DEV_QUEUE: &str = "https://sqs.us-east-2.amazonaws.com/123456789012/dev-interruptions";

fn aws(contents: &str) -> AwsConfig {
    Config::parse(contents).unwrap().aws.unwrap()
}

fn rejection(contents: &str) -> String {
    format!("{:#}", Config::parse(contents).unwrap_err())
}

/// One fixed instance and one fleet under `[aws]` with the given extra lines.
fn single(aws_lines: &str, instance_lines: &str, fleet_lines: &str) -> String {
    format!(
        "default_platform = 'linux/amd64'\n[aws]\nregion = 'us-east-2'\n{aws_lines}\n\
         [[aws.instances]]\nname = 'builder'\ninstance_id = 'i-00000000000000001'\n\
         platform = 'linux/amd64'\nslots = 1\n{instance_lines}\n\
         [[aws.fleets]]\nname = 'spot'\ngroup = 'buildpool-spot'\nmarket = 'spot'\n\
         platform = 'linux/amd64'\nslots_per_instance = 2\nmax_instances = 2\n{fleet_lines}\n"
    )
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
    assert_eq!(
        (aws.instances.len(), aws.fleets.len()),
        (2, 3),
        "{aws_section}"
    );
    assert_eq!(aws.instance_transport(&aws.instances[1]), Transport::Ssm);
    assert_ne!(
        aws.fleet_queue(&aws.fleets[2]),
        aws.fleet_queue(&aws.fleets[0])
    );
}

#[test]
fn single_block_settings_apply_to_every_instance_and_fleet() {
    let studio = aws(&single(
        &format!("tailscale_dns_suffix = 'example.ts.net'\ninterruption_queue = '{DEV_QUEUE}'"),
        "",
        "",
    ));
    assert_eq!(
        studio.instance_transport(&studio.instances[0]),
        Transport::Tailscale("example.ts.net")
    );
    assert_eq!(
        studio.fleet_transport(&studio.fleets[0]),
        Transport::Tailscale("example.ts.net")
    );
    assert_eq!(studio.instance_queue(), Some(DEV_QUEUE));
    assert_eq!(studio.fleet_queue(&studio.fleets[0]), Some(DEV_QUEUE));

    let ssm = aws(&single("", "", ""));
    assert_eq!(ssm.instance_transport(&ssm.instances[0]), Transport::Ssm);
    assert_eq!(ssm.fleet_transport(&ssm.fleets[0]), Transport::Ssm);
    assert_eq!(ssm.instance_queue(), None);
    assert_eq!(ssm.fleet_queue(&ssm.fleets[0]), None);
}

#[test]
fn ci_and_development_capacity_share_one_configuration() {
    let config = aws(&format!(
        "default_platform = 'linux/amd64'\n\
         [aws]\nregion = 'us-east-2'\n\
         [[aws.instances]]\nname = 'ci-linux'\ninstance_id = 'i-00000000000000001'\n\
         platform = 'linux/amd64'\nslots = 2\n\
         [[aws.instances]]\nname = 'dev-worker'\ninstance_id = 'i-00000000000000002'\n\
         platform = 'linux/amd64'\nslots = 2\ntailscale_dns_suffix = 'example.ts.net'\n\
         [[aws.fleets]]\nname = 'dev-spot'\ngroup = 'dev-spot'\nmarket = 'spot'\n\
         platform = 'linux/amd64'\nslots_per_instance = 2\nmax_instances = 2\n\
         transport = 'tailscale'\ntailscale_dns_suffix = 'example.ts.net'\n\
         interruption_queue = '{DEV_QUEUE}'\n\
         [[aws.fleets]]\nname = 'ci-spot'\ngroup = 'ci-spot'\nmarket = 'spot'\n\
         platform = 'linux/amd64'\nslots_per_instance = 2\nmax_instances = 2\n\
         interruption_queue = '{CI_QUEUE}'\n"
    ));
    let [ci, dev] = [&config.instances[0], &config.instances[1]];
    assert_eq!(config.instance_transport(ci), Transport::Ssm);
    assert_eq!(
        config.instance_transport(dev),
        Transport::Tailscale("example.ts.net")
    );
    let [dev_fleet, ci_fleet] = [&config.fleets[0], &config.fleets[1]];
    assert_eq!(
        config.fleet_transport(dev_fleet),
        Transport::Tailscale("example.ts.net")
    );
    assert_eq!(config.fleet_transport(ci_fleet), Transport::Ssm);
    assert_eq!(config.fleet_queue(dev_fleet), Some(DEV_QUEUE));
    assert_eq!(config.fleet_queue(ci_fleet), Some(CI_QUEUE));
}

#[test]
fn an_entry_can_opt_out_of_the_default_tailscale_transport() {
    let config = aws(&single(
        &format!("tailscale_dns_suffix = 'example.ts.net'\ninterruption_queue = '{DEV_QUEUE}'"),
        "transport = 'ssm'",
        &format!("interruption_queue = '{CI_QUEUE}'"),
    ));
    assert_eq!(
        config.instance_transport(&config.instances[0]),
        Transport::Ssm
    );
    assert_eq!(
        config.fleet_transport(&config.fleets[0]),
        Transport::Tailscale("example.ts.net")
    );
    assert_eq!(config.fleet_queue(&config.fleets[0]), Some(CI_QUEUE));
}

#[test]
fn rejects_contradictory_or_incomplete_transport_settings() {
    for (aws_lines, instance, fleet, expected) in [
        (
            "",
            "transport = 'ssm'\ntailscale_dns_suffix = 'example.ts.net'",
            "",
            "builder sets both transport = \"ssm\" and tailscale_dns_suffix",
        ),
        (
            "tailscale_dns_suffix = 'example.ts.net'",
            "",
            "transport = 'ssm'\ntailscale_dns_suffix = 'example.ts.net'",
            "spot sets both transport = \"ssm\" and tailscale_dns_suffix",
        ),
        (
            "",
            "",
            "transport = 'tailscale'",
            "spot uses transport = \"tailscale\" but neither it nor [aws] sets",
        ),
        (
            "",
            "tailscale_dns_suffix = 'example.com'",
            "",
            "builder has an invalid Tailscale MagicDNS suffix",
        ),
        (
            "",
            "",
            "transport = 'wireguard'",
            "unknown variant `wireguard`",
        ),
        (
            "",
            "",
            "interruption_queue = ''",
            "spot has an empty or padded interruption_queue",
        ),
        (
            "interruption_queue = ' https://sqs.example '",
            "",
            "",
            "[aws] has an empty or padded interruption_queue",
        ),
        (
            "",
            &format!("interruption_queue = '{CI_QUEUE}'"),
            "",
            "unknown field `interruption_queue`",
        ),
        ("", "", "tailscale = true", "unknown field `tailscale`"),
    ] {
        let config = single(aws_lines, instance, fleet);
        let message = rejection(&config);
        assert!(message.contains(expected), "{message}\n{config}");
    }
}

#[test]
fn resource_slot_ports_follow_each_entry_transport() {
    let resources = "slot_resources = { cpus = 4, memory_mib = 7168 }\nport = 65535";
    // Tailscale needs a second port range above the engine ports.
    let accepted = single(
        "tailscale_dns_suffix = 'example.ts.net'",
        &format!("transport = 'ssm'\n{resources}"),
        "",
    );
    Config::parse(&accepted).unwrap();
    let rejected = single(
        "",
        &format!("tailscale_dns_suffix = 'example.ts.net'\n{resources}"),
        "",
    );
    assert!(
        rejection(&rejected).contains("validating resource slots for builder"),
        "{rejected}"
    );
}
