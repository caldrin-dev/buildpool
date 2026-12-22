use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

#[path = "../checkout.rs"]
mod checkout;

use checkout::checkout;

// ops/studio/binary_version.py parses this line.
#[test]
fn version_is_the_crate_version_and_the_commit_of_a_checkout() {
    let output = Command::new(env!("CARGO_BIN_EXE_buildpool"))
        .arg("--version")
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let suffix = checkout(Path::new(env!("CARGO_MANIFEST_DIR")))
        .map_or_else(String::new, |found| format!(" ({})", found.commit));
    assert_eq!(
        String::from_utf8(output.stdout).unwrap(),
        format!("buildpool {}{suffix}\n", env!("CARGO_PKG_VERSION"))
    );
}

/// git in a test repository, blind to the caller's repository and configuration.
fn git(directory: &Path, arguments: &[&str]) -> bool {
    Command::new("git")
        .current_dir(directory)
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .args([
            "-c",
            "user.name=test",
            "-c",
            "user.email=test@example.invalid",
        ])
        .args(arguments)
        .status()
        .unwrap()
        .success()
}

fn commit(repository: &Path) {
    assert!(git(
        repository,
        &["commit", "--quiet", "--allow-empty", "--message", "x"]
    ));
}

/// A repository with one commit, no reflog and the package where this one has
/// it, or None when this git cannot make one with `init` arguments.
fn repository(init: &[&str]) -> Option<(tempfile::TempDir, PathBuf)> {
    let work = tempfile::tempdir().unwrap();
    let arguments = [&["init", "--quiet", "--initial-branch=main"], init].concat();
    if !git(work.path(), &arguments) {
        return None;
    }
    assert!(git(
        work.path(),
        &["config", "core.logAllRefUpdates", "false"]
    ));
    commit(work.path());
    let manifest = work.path().join("crates/buildpool-cli");
    fs::create_dir_all(&manifest).unwrap();
    Some((work, manifest))
}

#[test]
fn a_package_vendored_elsewhere_takes_no_commit() {
    let (work, manifest) = repository(&[]).unwrap();
    assert!(checkout(&manifest).is_some());
    let vendored = work.path().join("vendor/buildpool-cli");
    fs::create_dir_all(&vendored).unwrap();
    assert!(checkout(&vendored).is_none());
}

/// Run by the next test in a process of its own, with git's variables exported.
#[test]
fn child_reads_the_checkout_it_is_given() {
    if let Some(manifest) = std::env::var_os("TEST_CHECKOUT_MANIFEST") {
        let found = checkout(Path::new(&manifest)).unwrap();
        assert_eq!(found.commit, std::env::var("TEST_CHECKOUT_COMMIT").unwrap());
    }
}

#[test]
fn exported_git_variables_do_not_redirect_the_checkout() {
    let (_work, manifest) = repository(&[]).unwrap();
    let (other, _) = repository(&[]).unwrap();
    commit(other.path());
    let expected = checkout(&manifest).unwrap().commit;
    let output = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "child_reads_the_checkout_it_is_given"])
        .env("TEST_CHECKOUT_MANIFEST", &manifest)
        .env("TEST_CHECKOUT_COMMIT", expected)
        .env("GIT_DIR", other.path().join(".git"))
        .env("GIT_WORK_TREE", other.path())
        .env("GIT_INDEX_FILE", other.path().join(".git/index"))
        .output()
        .unwrap();
    let report = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && report.contains("1 passed"),
        "{report}"
    );
}

/// The contents of every file at or below `path`, which is what Cargo watches.
fn contents(path: &Path, into: &mut BTreeMap<PathBuf, Vec<u8>>) {
    if path.is_dir() {
        for entry in fs::read_dir(path).unwrap() {
            contents(&entry.unwrap().path(), into);
        }
    } else {
        into.insert(path.to_owned(), fs::read(path).unwrap());
    }
}

fn assert_a_commit_is_noticed(repository: &Path, manifest: &Path, refs: &str) {
    let watch = checkout(manifest).unwrap().watch;
    let read = || {
        let mut found = BTreeMap::new();
        watch.iter().for_each(|path| contents(path, &mut found));
        found
    };
    let before = read();
    commit(repository);
    assert_ne!(before, read(), "{refs}: {watch:?}");
}

#[test]
fn a_commit_without_a_reflog_changes_a_watched_file() {
    let (work, manifest) = repository(&[]).unwrap();
    assert!(!work.path().join(".git/logs").exists());
    assert_a_commit_is_noticed(work.path(), &manifest, "loose ref");
    assert!(git(work.path(), &["pack-refs", "--all"]));
    assert!(!work.path().join(".git/refs/heads/main").exists());
    assert_a_commit_is_noticed(work.path(), &manifest, "packed ref");
    assert_a_commit_is_noticed_in_a_linked_worktree(work.path(), "linked worktree");
    // git before 2.45 has no reftable.
    if let Some((work, manifest)) = repository(&["--ref-format=reftable"]) {
        assert_a_commit_is_noticed(work.path(), &manifest, "reftable");
        assert_a_commit_is_noticed_in_a_linked_worktree(work.path(), "linked reftable");
    }
}

fn assert_a_commit_is_noticed_in_a_linked_worktree(repository: &Path, refs: &str) {
    let parent = tempfile::tempdir().unwrap();
    let linked = parent.path().join("linked");
    let path = linked.to_str().unwrap();
    assert!(git(
        repository,
        &["worktree", "add", "--quiet", "-b", "other", path]
    ));
    let manifest = linked.join("crates/buildpool-cli");
    fs::create_dir_all(&manifest).unwrap();
    assert_a_commit_is_noticed(&linked, &manifest, refs);
}
