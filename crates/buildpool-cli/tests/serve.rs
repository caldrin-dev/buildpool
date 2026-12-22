use std::process::Stdio;
use tokio::process::Command;

/// launchd restarts a controller that fails to start, again and again, so
/// those failures need a date too.
#[tokio::test]
async fn a_controller_that_cannot_start_dates_its_error() {
    // Nothing is written: the missing token stops the controller first.
    let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"));
    let output = Command::new(env!("CARGO_BIN_EXE_buildpool"))
        .arg("--config")
        .arg(dir.join("no-such-config.toml"))
        .args(["serve", "--workspace-root"])
        .arg(dir)
        .env_remove("BUILDPOOL_API_TOKEN")
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .output()
        .await
        .unwrap();
    assert_eq!(output.status.code(), Some(125));
    let error = String::from_utf8(output.stderr).unwrap();
    let (time, message) = error.split_once(' ').unwrap();
    // RFC 3339 in UTC, to the second.
    assert!(
        time.len() == 20 && time.ends_with('Z') && time.as_bytes()[10] == b'T',
        "{error}"
    );
    assert!(message.contains("BUILDPOOL_API_TOKEN"), "{error}");
}
