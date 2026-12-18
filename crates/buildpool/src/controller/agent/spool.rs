//! Private local authorization. The controller never supplies a path or command.
use super::{LocalTicket, Submission, random_id};
use crate::{ContainerSource, JobResult, queue::now_ms, source_files::filters};
use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, TryLockError},
    io::{self, Read, Write},
    os::unix::fs::{DirBuilderExt, MetadataExt},
    path::{Path, PathBuf},
    process::Command,
};
use tempfile::{NamedTempFile, TempDir};

const MAX_RESULT: u64 = 16 * 1024 * 1024;
const MAX_MANIFEST: u64 = 1024 * 1024;

pub(super) struct Pending {
    pub ticket: LocalTicket,
    directory: TempDir,
    _alive: SpoolLock,
    destination: Option<PathBuf>,
}

// A concurrent fork can keep a duplicate descriptor open until exec.
// End ownership explicitly when the submitter or executor leaves scope.
pub(super) struct SpoolLock(File);

impl SpoolLock {
    pub(super) fn acquire(file: File) -> Result<Self, TryLockError> {
        file.try_lock()?;
        Ok(Self(file))
    }
}

impl Drop for SpoolLock {
    fn drop(&mut self) {
        if let Err(error) = self.0.unlock() {
            eprintln!("buildpool: releasing spool lock failed: {error}");
        }
    }
}

/// A detached or keyed submission outlives its submitting process. Its
/// authorization lasts until the deadline, unless the controller cancels it.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Durable {
    keep_until_ms: u64,
    destination: Option<PathBuf>,
}

fn durable(dir: &Path) -> Option<Durable> {
    let bytes = bounded(&dir.join("durable"), 8192).ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// Whether a durable entry's authorization is still current.
pub(super) fn retained(dir: &Path) -> bool {
    durable(dir).is_some_and(|value| now_ms() <= value.keep_until_ms)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Manifest {
    salt: String,
    pub worktree: PathBuf,
    pub submission: Submission,
}

pub(super) fn root(state: &Path) -> Result<PathBuf> {
    let state = state.canonicalize()?;
    let root = state.join("local-jobs");
    match fs::DirBuilder::new().mode(0o700).create(&root) {
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
        result => result?,
    }
    let meta = root.symlink_metadata()?;
    let uid = tempfile::tempfile()?.metadata()?.uid();
    let parent = state.metadata()?;
    ensure!(
        meta.is_dir()
            && meta.mode() & 0o077 == 0
            && meta.uid() == uid
            && parent.uid() == uid
            && parent.mode() & 0o022 == 0,
        "local job state must be private to the current user"
    );
    Ok(root)
}

fn copy_tree(source: &Path, target: &Path, rules: &[String]) -> Result<()> {
    ensure!(
        !target.starts_with(source)
            && !source.starts_with(target.parent().context("missing spool")?),
        "keep the job spool outside the submitted tree"
    );
    let mut path = source.as_os_str().to_owned();
    path.push("/");
    fs::create_dir(target)?;
    let status = Command::new("rsync")
        .env_clear()
        .args(["--recursive", "--links", "--perms", "--times"])
        .args(rules.iter().map(|r| format!("--exclude={r}")))
        .arg("--")
        .arg(path)
        .arg(target)
        .status()?;
    ensure!(status.success(), "snapshot failed");
    Ok(())
}

fn digest(directory: &Path, manifest: &[u8]) -> Result<String> {
    let mut hash = Sha256::new();
    hash.update((manifest.len() as u64).to_le_bytes());
    hash.update(manifest);
    let mut entries = vec![directory.join("source")];
    if directory.join("context").try_exists()? {
        entries.push(directory.join("context"));
    }
    let mut count = 0;
    while let Some(path) = entries.pop() {
        count += 1;
        ensure!(count <= 65_536, "snapshot entry limit exceeded");
        let relative = path.strip_prefix(directory)?;
        let name = relative.as_os_str().as_encoded_bytes();
        let metadata = path.symlink_metadata()?;
        hash.update((name.len() as u64).to_le_bytes());
        hash.update(name);
        hash.update(metadata.mode().to_le_bytes());
        if metadata.is_dir() {
            let mut children = fs::read_dir(&path)?
                .map(|e| e.map(|entry| entry.path()))
                .collect::<io::Result<Vec<_>>>()?;
            children.sort_unstable();
            entries.extend(children);
        } else if metadata.is_file() {
            hash.update(metadata.len().to_le_bytes());
            let mut file = File::open(path)?;
            let mut buffer = [0; 16_384];
            let mut bytes = 0;
            loop {
                let n = file.read(&mut buffer)?;
                if n == 0 {
                    break;
                }
                hash.update(&buffer[..n]);
                bytes += n as u64;
            }
            ensure!(bytes == metadata.len(), "snapshot changed during hashing");
        } else if metadata.is_symlink() {
            let target = path.read_link()?;
            let root = relative.components().next().context("missing tree")?;
            ensure!(
                !target.is_absolute() && path.canonicalize()?.starts_with(directory.join(root)),
                "snapshot symlink escapes its tree"
            );
            let bytes = target.as_os_str().as_encoded_bytes();
            hash.update((bytes.len() as u64).to_le_bytes());
            hash.update(bytes);
        } else {
            bail!("unsupported snapshot file type")
        }
    }
    Ok(crate::digest_hex(&hash.finalize()))
}

fn bounded(path: &Path, limit: u64) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    File::open(path)?.take(limit + 1).read_to_end(&mut bytes)?;
    ensure!(bytes.len() as u64 <= limit, "local job file too large");
    Ok(bytes)
}

fn save(directory: &Path, name: &str, bytes: &[u8]) -> Result<()> {
    let mut file = NamedTempFile::new_in(directory)?;
    file.write_all(bytes)?;
    file.as_file().sync_all()?;
    file.persist_noclobber(directory.join(name))?;
    File::open(directory)?.sync_all()?;
    Ok(())
}

impl Pending {
    pub fn stage(
        root: &Path,
        mut submission: Submission,
        platform: String,
        wait_ms: u64,
    ) -> Result<Self> {
        let handle = random_id()?;
        let directory = tempfile::Builder::new()
            .prefix(&handle)
            .rand_bytes(0)
            .tempdir_in(root)?;
        let dir = directory.path();
        let alive = File::create_new(dir.join("alive"))?;
        let alive = SpoolLock::acquire(alive)?;
        File::create_new(dir.join("executing"))?;
        let job = &mut submission.job;
        let worktree = job.source.clone();
        ensure!(!worktree.starts_with(root), "cannot submit local job state");
        let rules = filters::rules(&worktree, &job.exclude)?
            .context("cannot safely snapshot these source filters or tree size")?;
        job.source = dir.join("source");
        copy_tree(&worktree, &job.source, &rules)?;
        if let ContainerSource::DockerContext(path) = &mut job.container {
            ensure!(!path.starts_with(root), "cannot submit local job state");
            let context = dir.join("context");
            copy_tree(path, &context, &filters::private_rules())?;
            *path = context;
        }
        let destination = job
            .output
            .as_mut()
            .map(|output| std::mem::replace(&mut output.destination, dir.join("artifact")));
        let bytes = serde_json::to_vec(&Manifest {
            salt: random_id()?,
            worktree,
            submission,
        })?;
        ensure!(
            bytes.len() as u64 <= MAX_MANIFEST,
            "local manifest too large"
        );
        let ticket = LocalTicket {
            handle,
            digest: digest(dir, &bytes)?,
            platform,
            wait_ms,
        };
        save(dir, "manifest", &bytes)?;
        save(dir, "ticket", &serde_json::to_vec(&ticket)?)?;
        Ok(Self {
            directory,
            ticket,
            _alive: alive,
            destination,
        })
    }

    pub fn dir(&self) -> &Path {
        self.directory.path()
    }

    pub fn bind(&self, id: i64) -> Result<()> {
        bind(self.dir(), self.ticket.wait_ms, id)
    }

    /// Let the entry outlive this process until `keep_until_ms`. The
    /// destination is kept beside the manifest, outside the executor's view.
    pub fn persist(&self, keep_until_ms: u64) -> Result<()> {
        let value = Durable {
            keep_until_ms,
            destination: self.destination.clone(),
        };
        save(self.dir(), "durable", &serde_json::to_vec(&value)?)
    }

    /// Hand a persisted entry over to the reaper's retention deadline.
    pub fn release(self) -> PathBuf {
        let Self {
            directory, _alive, ..
        } = self;
        directory.keep()
    }

    pub fn finish(self, succeeded: bool) -> Result<JobResult> {
        collect(self.dir(), self.destination.as_deref(), succeeded)
    }
}

/// Bind the controller's job number once. A replayed submission of the same
/// ticket must receive the same number.
pub(super) fn bind(dir: &Path, wait_ms: u64, id: i64) -> Result<()> {
    ensure!(id > 0, "invalid job identifier");
    let expires = now_ms().saturating_add(wait_ms);
    let Err(error) = save(dir, "job", &serde_json::to_vec(&(id, expires))?) else {
        return Ok(());
    };
    ensure!(
        bound(dir)? == Some(id),
        error.context("job identity mismatch")
    );
    Ok(())
}

pub(super) fn bound(dir: &Path) -> Result<Option<i64>> {
    match bounded(&dir.join("job"), 64) {
        Ok(bytes) => Ok(Some(serde_json::from_slice::<(i64, u64)>(&bytes)?.0)),
        Err(error)
            if error
                .downcast_ref::<io::Error>()
                .is_some_and(|error| error.kind() == io::ErrorKind::NotFound) =>
        {
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

pub(super) fn ticket(dir: &Path) -> Result<LocalTicket> {
    Ok(serde_json::from_slice(&bounded(
        &dir.join("ticket"),
        4096,
    )?)?)
}

pub(super) fn acknowledged(dir: &Path) -> bool {
    dir.join("accepted").is_file()
}

/// The executor's error for a job that produced no command result.
pub(super) fn failure(dir: &Path) -> Result<Option<String>> {
    if !dir.join("result").is_file() {
        return Ok(None);
    }
    let bytes = bounded(&dir.join("result"), MAX_RESULT)?;
    Ok(serde_json::from_slice::<Result<JobResult, String>>(&bytes)?.err())
}

fn collect(dir: &Path, destination: Option<&Path>, succeeded: bool) -> Result<JobResult> {
    let accepted: Option<u8> = serde_json::from_slice(&bounded(&dir.join("accepted"), 4)?)?;
    let bytes = bounded(&dir.join("result"), MAX_RESULT).context("no acknowledged local result")?;
    let result: Result<JobResult, String> = serde_json::from_slice(&bytes)?;
    let result = result.map_err(anyhow::Error::msg)?;
    ensure!(
        accepted == Some(result.exit_code) && (result.exit_code == 0) == succeeded,
        "completion status mismatch"
    );
    if succeeded && let Some(destination) = destination {
        let path = dir.join("artifact");
        ensure!(path.symlink_metadata()?.is_file(), "invalid output");
        let parent = destination.parent().context("missing output parent")?;
        let mut temp = NamedTempFile::new_in(parent)?;
        io::copy(&mut File::open(path)?, &mut temp)?;
        temp.as_file().sync_all()?;
        temp.persist_noclobber(destination)?;
    }
    Ok(result)
}

/// Collect a durable entry's result. Any number of watchers may ask; the
/// output is published once, and the source snapshot is then released.
pub(super) fn collect_durable(dir: &Path, succeeded: bool) -> Result<JobResult> {
    let value = durable(dir).context("not a detached local job")?;
    let guard = File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join("collect"))?;
    guard.lock()?;
    let published = dir.join("published").is_file();
    let destination = value.destination.as_deref().filter(|_| !published);
    let result = collect(dir, destination, succeeded)?;
    if !published {
        save(dir, "published", b"")?;
        for snapshot in ["source", "context", "artifact"] {
            let path = dir.join(snapshot);
            match path.symlink_metadata() {
                Ok(meta) if meta.is_dir() => fs::remove_dir_all(path)?,
                Ok(_) => fs::remove_file(path)?,
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
    }
    guard.unlock()?;
    Ok(result)
}

pub(super) fn alive(dir: &Path) -> bool {
    File::open(dir.join("alive"))
        .is_ok_and(|f| matches!(SpoolLock::acquire(f), Err(TryLockError::WouldBlock)))
        || retained(dir)
}

/// A hard-killed submitter cannot run TempDir cleanup. Only remove our
/// private directories after the submitter and executor locks are both free.
pub(super) fn reap(root: &Path) -> Result<()> {
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        if !entry
            .file_name()
            .to_str()
            .is_some_and(super::super::pull::identifier)
        {
            continue;
        }
        let dir = entry.path();
        let Ok(meta) = dir.symlink_metadata() else {
            continue;
        };
        if !meta.is_dir()
            || meta.modified()?.elapsed().unwrap_or_default().as_secs() < 60
            || retained(&dir)
        {
            continue;
        }
        let Ok(owner) = File::open(dir.join("alive")) else {
            continue;
        };
        let Ok(_owner) = SpoolLock::acquire(owner) else {
            continue;
        };
        let Ok(active) = File::open(dir.join("executing")) else {
            continue;
        };
        if let Ok(_active) = SpoolLock::acquire(active) {
            fs::remove_dir_all(dir)?;
        }
    }
    super::durable::reap_keys(root)
}

pub(super) fn consume(dir: &Path, ticket: &LocalTicket, id: i64) -> Result<Manifest> {
    ensure!(alive(dir), "local authorization withdrawn");
    let (job, expires): (i64, u64) = serde_json::from_slice(&bounded(&dir.join("job"), 64)?)?;
    ensure!(job == id, "job identity mismatch");
    ensure!(now_ms() <= expires, "local authorization expired");
    let expected: LocalTicket = serde_json::from_slice(&bounded(&dir.join("ticket"), 4096)?)?;
    ensure!(&expected == ticket, "local ticket mismatch");
    let bytes = bounded(&dir.join("manifest"), MAX_MANIFEST)?;
    let manifest: Manifest = serde_json::from_slice(&bytes)?;
    ensure!(
        digest(dir, &bytes)? == expected.digest,
        "snapshot or command changed"
    );
    ensure!(
        now_ms() <= expires && alive(dir),
        "local authorization expired"
    );
    save(dir, "consumed", b"")?;
    Ok(manifest)
}

pub(super) fn result(dir: &Path, value: &Result<JobResult>) -> Result<()> {
    let result = value.as_ref().map_err(|error| format!("{error:#}"));
    let bytes = serde_json::to_vec(&result)?;
    ensure!(
        bytes.len() as u64 <= MAX_RESULT,
        "local job result exceeds limit"
    );
    save(dir, "result", &bytes)
}

pub(super) fn acknowledge(dir: &Path, exit: Option<u8>) -> Result<()> {
    save(dir, "accepted", &serde_json::to_vec(&exit)?)
}
