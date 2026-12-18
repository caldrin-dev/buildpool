use super::*;

#[test]
fn the_cli_keeps_the_build_and_run_host_lists_separate() {
    let cli = Cli::try_parse_from([
        "buildpool",
        "run",
        "--docker-context",
        ".",
        "--allow-host",
        "index.crates.io",
        "--allow-host",
        "static.crates.io",
        "--build-allow-host",
        "archive.ubuntu.com",
        "--",
        "true",
    ])
    .unwrap();
    let Action::Run(args) = cli.command else {
        panic!("expected run arguments");
    };
    let RunArgs {
        allow_host,
        build_allow_host,
        ..
    } = *args;
    assert_eq!(
        network(allow_host),
        Network::Allow {
            hosts: vec!["index.crates.io".into(), "static.crates.io".into()]
        }
    );
    assert_eq!(
        network(build_allow_host),
        Network::Allow {
            hosts: vec!["archive.ubuntu.com".into()]
        }
    );
    assert_eq!(network(Vec::new()), Network::None {});
}

#[test]
fn pull_jobs_accept_detach_and_a_key_but_not_spot_retries() {
    let run = |extra: &[&str]| {
        let mut argv = vec!["buildpool", "run", "--pull", "--image", "alpine"];
        argv.extend_from_slice(extra);
        argv.extend_from_slice(&["--", "true"]);
        Cli::try_parse_from(argv)
    };
    let cli = run(&["--detach", "--idempotency-key", "damwick:7"]).unwrap();
    let Action::Run(args) = cli.command else {
        panic!("expected run arguments");
    };
    assert!(args.pull && args.detach);
    assert_eq!(args.idempotency_key.as_deref(), Some("damwick:7"));
    assert!(run(&["--spot-retries", "1"]).is_err());
    for argv in [
        &["buildpool", "logs", "--pull", "--follow", "4"][..],
        &["buildpool", "jobs", "watch", "--pull", "4"],
        &["buildpool", "jobs", "cancel", "--pull", "4"],
    ] {
        Cli::try_parse_from(argv).unwrap();
    }
}
