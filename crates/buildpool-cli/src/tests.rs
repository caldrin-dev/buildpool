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
fn ci_logs_have_no_pull_spool() {
    assert!(Cli::try_parse_from(["buildpool", "ci", "logs", "--pull", "4"]).is_err());
    assert!(Cli::try_parse_from(["buildpool", "logs", "--pull", "4"]).is_ok());
}
