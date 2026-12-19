use std::process::Command;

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
        let output = Command::new(env!("CARGO_BIN_EXE_buildpool"))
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
