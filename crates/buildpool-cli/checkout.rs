//! The commit of this repository's checkout, shared by `build.rs` and the
//! `--version` tests.

use std::path::{Path, PathBuf};
use std::process::Command;

/// Where this package is in the repository.
const PACKAGE: &str = "crates/buildpool-cli";

pub struct Checkout {
    /// The abbreviated commit of HEAD.
    pub commit: String,
    /// Existing files and directories, one of which changes when `commit` does.
    pub watch: Vec<PathBuf>,
}

/// The checkout that the package at `manifest` is built in, or None without git
/// or when `manifest` is not this package's place in the repository around it:
/// sources unpacked or vendored in another repository must not take its commit.
pub fn checkout(manifest: &Path) -> Option<Checkout> {
    let top = git(manifest, &["rev-parse", "--show-toplevel"])?;
    let here = Path::new(&top).join(PACKAGE).canonicalize().ok()?;
    if here != manifest.canonicalize().ok()? {
        return None;
    }
    let commit = git(manifest, &["rev-parse", "--short=12", "HEAD"])?;
    Some(Checkout {
        commit,
        watch: watch(manifest)?,
    })
}

/// HEAD changes on a checkout. A commit, reset or pull changes its log if git
/// keeps one, and the branch: a loose file, `packed-refs` or a reftable.
fn watch(manifest: &Path) -> Option<Vec<PathBuf>> {
    let path = |name: &str| {
        git(manifest, &["rev-parse", "--git-path", name]).map(|path| manifest.join(path))
    };
    // A linked worktree's branches are in the reftable of the common directory.
    let common = manifest.join(git(manifest, &["rev-parse", "--git-common-dir"])?);
    let mut watch = vec![common.join("reftable/tables.list")];
    for name in ["HEAD", "logs/HEAD", "packed-refs", "reftable/tables.list"] {
        watch.push(path(name)?);
    }
    // Cargo reruns on every build for a path that does not exist.
    watch.retain(|path| path.exists());
    // A packed branch has no file until its next commit writes one, so watch the
    // nearest directory that will then hold it. A detached HEAD has no branch.
    if let Some(branch) = git(manifest, &["symbolic-ref", "--quiet", "HEAD"]) {
        let branch = path(&branch)?;
        watch.extend(
            branch
                .ancestors()
                .find(|path| path.exists())
                .map(Path::to_owned),
        );
    }
    Some(watch)
}

/// The output of git in `directory`, which finds the repository from there: not
/// from variables that a hook or an enclosing git command exports.
fn git(directory: &Path, arguments: &[&str]) -> Option<String> {
    let output = Command::new("git")
        .current_dir(directory)
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .args(arguments)
        .output()
        .ok()?;
    let text = String::from_utf8(output.stdout).ok()?.trim().to_owned();
    (output.status.success() && !text.is_empty()).then_some(text)
}
