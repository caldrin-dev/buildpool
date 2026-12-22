//! Sets `BUILDPOOL_VERSION`, which `buildpool --version` prints: the crate
//! version, followed by the commit it was built from when Cargo builds in this
//! repository's checkout. A release build therefore names the commit of its
//! tag. Uncommitted changes are not reported.

use std::path::Path;
use std::process::Command;

fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    let mut version = env!("CARGO_PKG_VERSION").to_owned();
    if let Some(commit) = commit() {
        version = format!("{version} ({commit})");
    }
    println!("cargo::rustc-env=BUILDPOOL_VERSION={version}");
}

/// The commit of HEAD, or None without git or outside this repository's checkout.
fn commit() -> Option<String> {
    // Sources unpacked inside some other repository must not take its commit.
    let top = git(&["rev-parse", "--show-toplevel"])?;
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    if Path::new(&top).canonicalize().ok()? != workspace.canonicalize().ok()? {
        return None;
    }
    // HEAD changes on a checkout, and its log on every commit, reset or pull.
    for name in ["HEAD", "logs/HEAD"] {
        let path = git(&["rev-parse", "--git-path", name])?;
        // Cargo reruns on every build for a path that does not exist.
        if Path::new(&path).exists() {
            println!("cargo::rerun-if-changed={path}");
        }
    }
    git(&["rev-parse", "--short=12", "HEAD"])
}

fn git(arguments: &[&str]) -> Option<String> {
    let output = Command::new("git").args(arguments).output().ok()?;
    let text = String::from_utf8(output.stdout).ok()?.trim().to_owned();
    (output.status.success() && !text.is_empty()).then_some(text)
}
