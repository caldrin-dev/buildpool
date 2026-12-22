use super::*;
use std::os::unix::process::ExitStatusExt;

#[test]
fn a_failed_snapshot_reports_rsyncs_status_and_error() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let spool = tmp.path().join("spool");
    fs::create_dir(&spool)?;
    let missing = tmp.path().join("missing-tree");
    let error = copy_tree(
        &missing,
        &spool.join("source"),
        &[],
        &CancellationToken::new(),
        |_| {},
    )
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
fn a_successful_snapshot_names_the_file_it_skipped() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let source = tmp.path().join("tree");
    let spool = tmp.path().join("spool");
    fs::create_dir(&source)?;
    fs::create_dir(&spool)?;
    let _socket = std::os::unix::net::UnixListener::bind(source.join("skipped.sock"))?;
    let mut said = None;
    copy_tree(
        &source,
        &spool.join("source"),
        &[],
        &CancellationToken::new(),
        |s| said = Some(s),
    )?;
    let said = said.context("nothing was said")?;
    assert!(said.contains("skipped.sock"), "{said}");

    fs::remove_file(source.join("skipped.sock"))?;
    copy_tree(
        &source,
        &spool.join("clean"),
        &[],
        &CancellationToken::new(),
        |s| panic!("said of a clean copy: {s}"),
    )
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
    let long = format!("x{}", "é".repeat(MAX_OUTPUT));
    let kept = "é".repeat(MAX_OUTPUT / 2 - 1);
    assert_eq!(
        snapshot_failure(failed, long.as_bytes()),
        format!("snapshot failed: rsync ended with exit status: 23: x{kept} [truncated]")
    );
}
