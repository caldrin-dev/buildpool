//! Sets `BUILDPOOL_VERSION`, which `buildpool --version` prints: the crate
//! version, followed by the commit it was built from when Cargo builds in this
//! repository's checkout. A release build therefore names the commit of its
//! tag. Uncommitted changes are not reported.

use std::path::Path;

mod checkout;

fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    println!("cargo::rerun-if-changed=checkout.rs");
    let mut version = env!("CARGO_PKG_VERSION").to_owned();
    if let Some(found) = checkout::checkout(Path::new(env!("CARGO_MANIFEST_DIR"))) {
        for path in &found.watch {
            println!("cargo::rerun-if-changed={}", path.display());
        }
        version = format!("{version} ({})", found.commit);
    }
    println!("cargo::rustc-env=BUILDPOOL_VERSION={version}");
}
