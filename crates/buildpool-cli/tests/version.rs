use std::process::Command;

fn commit() -> Option<String> {
    let output = Command::new("git")
        .args(["-C", env!("CARGO_MANIFEST_DIR")])
        .args(["rev-parse", "--short=12", "HEAD"])
        .output()
        .ok()?;
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

// ops/studio/binary_version.py parses this line.
#[test]
fn version_is_the_crate_version_and_the_commit_of_a_checkout() {
    let output = Command::new(env!("CARGO_BIN_EXE_buildpool"))
        .arg("--version")
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let suffix = commit().map_or_else(String::new, |commit| format!(" ({commit})"));
    assert_eq!(
        String::from_utf8(output.stdout).unwrap(),
        format!("buildpool {}{suffix}\n", env!("CARGO_PKG_VERSION"))
    );
}
