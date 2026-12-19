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

#[test]
fn watch_json_describes_pull_jobs_only() {
    for shape in [
        &["jobs", "watch", "--json", "4"][..],
        &["jobs", "watch", "--pull", "--json", "--timings", "4"],
    ] {
        let argv = ["buildpool"].into_iter().chain(shape.iter().copied());
        assert!(Cli::try_parse_from(argv).is_err(), "{shape:?}");
    }
}

#[test]
fn the_studio_wrapper_job_commands_parse() {
    let fixed = [
        "buildpool",
        "--server",
        "https://controller.example.ts.net",
        "--config",
        "worker.toml",
        "--state-dir",
        "state",
        "--dagger",
        "dagger",
    ];
    let shapes: [&[&str]; 7] = [
        &["jobs", "watch", "--pull", "--json", "4"],
        &["logs", "--pull", "4"],
        &["logs", "--pull", "--follow", "4"],
        &[
            "logs", "--pull", "-f", "--after", "2", "--json", "--failed", "4",
        ],
        &["jobs", "watch", "--pull", "4"],
        &["jobs", "watch", "--pull", "--timings", "4"],
        &["jobs", "cancel", "--pull", "4"],
    ];
    for shape in shapes {
        let argv = fixed.iter().chain(shape);
        if let Err(error) = Cli::try_parse_from(argv) {
            panic!("{shape:?}: {error}");
        }
    }
    for shape in [
        &["logs", "--pull", "--help"][..],
        &["jobs", "cancel", "--pull", "-h"],
    ] {
        let Err(error) = Cli::try_parse_from(fixed.iter().chain(shape)) else {
            panic!("{shape:?} parsed");
        };
        assert_eq!(
            error.kind(),
            clap::error::ErrorKind::DisplayHelp,
            "{shape:?}"
        );
    }
}
