use super::*;
use std::os::unix::process::ExitStatusExt;

#[test]
fn a_failed_snapshot_reports_rsyncs_status_and_error() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let spool = tmp.path().join("spool");
    fs::create_dir(&spool)?;
    let error = copy_tree(&tmp.path().join("missing-tree"), &spool.join("source"), &[])
        .unwrap_err()
        .to_string();
    assert!(
        error.starts_with("snapshot failed: rsync ended with exit status: "),
        "{error}"
    );
    assert!(error.contains("missing-tree"), "{error}");
    Ok(())
}

#[test]
fn a_snapshot_failure_names_the_signal_and_bounds_the_error_output() {
    let killed = ExitStatus::from_raw(9);
    assert_eq!(
        snapshot_failure(killed, b" \n"),
        "snapshot failed: rsync ended with signal: 9 (SIGKILL): no error output"
    );
    let failed = ExitStatus::from_raw(23 << 8);
    assert_eq!(
        snapshot_failure(failed, b"rsync: a\x1b[2J: denied\nrsync: b\xff\n"),
        "snapshot failed: rsync ended with exit status: 23: \
         rsync: a?[2J: denied\nrsync: b\u{fffd}"
    );
    // The limit falls inside a character, which is dropped whole.
    let long = format!("x{}", "é".repeat(MAX_STDERR));
    let kept = "é".repeat(MAX_STDERR / 2 - 1);
    assert_eq!(
        snapshot_failure(failed, long.as_bytes()),
        format!("snapshot failed: rsync ended with exit status: 23: x{kept} [truncated]")
    );
}
