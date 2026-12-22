use std::{
    io::{BufRead, BufReader},
    process::{Command, Stdio},
};

mod common;

/// A user who interrupts `run --pull` while no controller answers is told that
/// the cancellation is still under way, and can leave without it.
#[test]
fn a_second_interruption_leaves_without_the_controller() {
    let root = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("pull-interrupted-{}", std::process::id()));
    for name in ["state", "source"] {
        std::fs::create_dir_all(root.join(name)).unwrap();
    }
    let config = root.join("buildpool.toml");
    std::fs::write(
        &config,
        "default_platform = 'linux/arm64'\n[[workers]]\nname = 'studio'\nprovider = 'mac'\n\
         platform = 'linux/arm64'\nengine = 'unix:///nonexistent/engine.sock'\nslots = 1\n",
    )
    .unwrap();
    // Copying the source is all that needs a program from the PATH.
    std::os::unix::fs::symlink("/usr/bin/rsync", root.join("rsync")).unwrap();
    let mut submitter = common::buildpool()
        .env("PATH", &root)
        .arg("--config")
        .arg(&config)
        .arg("--state-dir")
        .arg(root.join("state"))
        // Nothing listens on the discard port.
        .args(["--server", "http://127.0.0.1:9", "run", "--pull", "--image"])
        .arg(format!("alpine@sha256:{}", "0".repeat(64)))
        .arg("--source")
        .arg(root.join("source"))
        .args(["--", "true"])
        .env("BUILDPOOL_SUBMIT_TOKEN", "f".repeat(64))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(submitter.stderr.take().unwrap()).lines();
    let mut seen = Vec::new();
    for expected in [
        "the controller does not answer, retrying",
        "interrupt again to leave at once",
    ] {
        loop {
            let line = lines
                .next()
                .unwrap_or_else(|| panic!("no {expected:?} in {seen:?}"))
                .unwrap();
            seen.push(line);
            if seen.last().unwrap().contains(expected) {
                break;
            }
        }
        let signalled = Command::new("kill")
            .args(["-INT", &submitter.id().to_string()])
            .status()
            .unwrap();
        assert!(signalled.success());
    }
    seen.extend(lines.map(Result::unwrap));
    let output = submitter.wait_with_output().unwrap();
    assert_eq!(output.status.code(), Some(130), "{seen:?}");
    assert!(output.stdout.is_empty());
    let told = seen.iter().filter(|line| line.contains("does not answer"));
    assert_eq!(told.count(), 1, "{seen:?}");
    // The job's private copy of the source is gone, so no agent can start it.
    let spool = std::fs::read_dir(root.join("state/local-jobs")).unwrap();
    assert_eq!(spool.count(), 0);
    std::fs::remove_dir_all(&root).unwrap();
}

/// A pull command that cannot reach its job fails with the CLI's own exit
/// code, not one a job could have returned.
#[test]
fn pull_commands_report_a_missing_job_with_exit_code_125() {
    let state = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("pull-missing-{}", std::process::id()));
    std::fs::create_dir_all(&state).unwrap();
    for argv in [
        &["jobs", "watch", "--pull", "7"][..],
        &["jobs", "watch", "--pull", "--json", "7"],
        &["jobs", "cancel", "--pull", "7"],
        &["logs", "--pull", "7"],
    ] {
        let output = common::buildpool()
            .arg("--state-dir")
            .arg(&state)
            .args(["--server", "http://127.0.0.1:9"])
            .args(argv)
            .env("BUILDPOOL_SUBMIT_TOKEN", "f".repeat(64))
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(125), "{argv:?}");
        assert!(output.stdout.is_empty(), "{argv:?}: no job, no JSON");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("no detached pull job 7"),
            "{argv:?}: {stderr}"
        );
    }
    std::fs::remove_dir_all(&state).unwrap();
}
