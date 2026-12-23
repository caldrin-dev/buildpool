//! Private local authorization. The controller never supplies a path or command.
use super::{LocalTicket, REQUEST_LIMIT, Submission, link::OUTAGE_LIMIT, random_id};
use crate::{
    ContainerSource, JobResult, Outcome, queue::now_ms, slots::FileLock, source_files::filters,
};
use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, TryLockError},
    io::{self, Read, Seek, Write},
    os::unix::fs::{DirBuilderExt, MetadataExt},
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    thread,
    time::{Duration, Instant},
};
use tempfile::{NamedTempFile, TempDir};
use tokio_util::sync::CancellationToken;

const MAX_RESULT: u64 = 16 * 1024 * 1024;
const MAX_MANIFEST: u64 = 1024 * 1024;

/// How long an entry stays unbound at most, beyond its job's queue deadline.
/// A submission may be repeated for a whole outage. The submitter then asks once
/// for the job's state before it binds the number, and the rest is a margin.
const BINDING_GRACE: Duration = OUTAGE_LIMIT.saturating_add(REQUEST_LIMIT.saturating_mul(2));

pub(super) struct Pending {
    pub ticket: LocalTicket,
    directory: TempDir,
    _alive: FileLock,
    destination: Option<PathBuf>,
}

/// A detached or keyed submission outlives its submitting process. Its
/// authorization lasts until the deadline, unless the controller cancels it.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Durable {
    keep_until_ms: u64,
    /// An entry still without a job number by then never reached the
    /// controller, and is released.
    bind_by_ms: u64,
    /// The controller and credential the job belongs to.
    pub scope: String,
    /// Whether the first submission handed the job over. Only a submitter
    /// that kept the job in the foreground cancels it when interrupted.
    pub detached: bool,
    pub destination: Option<PathBuf>,
}

pub(super) fn durable(dir: &Path) -> Option<Durable> {
    let bytes = bounded(&dir.join("durable"), 8192).ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// Whether a durable entry's authorization is still current.
pub(super) fn retained(dir: &Path) -> bool {
    durable(dir).is_some_and(|value| {
        let now = now_ms();
        now <= value.keep_until_ms && (now <= value.bind_by_ms || dir.join("job").is_file())
    })
}

/// Whether a submitter with the entry's key gets its job. An unbound entry is
/// only marked as consumed by [`forbid`]. Decide on this under the key lock.
pub(super) fn replayable(dir: &Path) -> bool {
    retained(dir) && (dir.join("job").is_file() || !dir.join("consumed").is_file())
}

/// Detached and keyed entries live in this subdirectory of the spool. Agents
/// that predate them (v0.11.0 and earlier) look only at `local-jobs/<handle>`:
/// their reaper skips this name and never descends into it, and a lease for a
/// durable entry fails there ("local authorization withdrawn") without
/// touching the entry. A downgrade or a rolling upgrade therefore cannot
/// delete retained jobs.
const DURABLE_DIR: &str = "durable";

/// Written by every agent of this version when it starts serving the spool.
/// It only lets the submitter fail fast instead of queueing a job that no
/// agent here can run. Safety does not depend on it: it outlives a downgrade,
/// after which an older agent fails such leases as above.
const DURABLE_MARKER: &str = "durable-v1";

pub(super) fn advertise_durable(root: &Path) -> Result<()> {
    match File::create_new(root.join(DURABLE_MARKER)) {
        Ok(file) => file.sync_all()?,
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error.into()),
    }
    Ok(())
}

pub(super) fn durable_supported(root: &Path) -> bool {
    root.join(DURABLE_MARKER).is_file()
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Manifest {
    salt: String,
    pub worktree: PathBuf,
    pub submission: Submission,
}

/// The spool for foreground jobs, owned by their submitting process.
pub(super) fn root(state: &Path) -> Result<PathBuf> {
    let state = state.canonicalize()?;
    private_dir(&state.join("local-jobs"), &state)
}

/// The spool for detached and keyed jobs; see [`DURABLE_DIR`].
pub(super) fn durable_root(state: &Path) -> Result<PathBuf> {
    let root = root(state)?;
    private_dir(&root.join(DURABLE_DIR), &root)
}

fn private_dir(dir: &Path, parent: &Path) -> Result<PathBuf> {
    match fs::DirBuilder::new().mode(0o700).create(dir) {
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
        result => result?,
    }
    let meta = dir.symlink_metadata()?;
    let uid = tempfile::tempfile()?.metadata()?.uid();
    let parent = parent.metadata()?;
    ensure!(
        meta.is_dir()
            && meta.mode() & 0o077 == 0
            && meta.uid() == uid
            && parent.uid() == uid
            && parent.mode() & 0o022 == 0,
        "local job state must be private to the current user"
    );
    Ok(dir.to_owned())
}

/// The whole spool a root belongs to, so no entry of either kind is submitted.
fn spool_base(root: &Path) -> &Path {
    match root.parent() {
        Some(parent) if root.ends_with(DURABLE_DIR) => parent,
        _ => root,
    }
}

/// The entries of one spool root, by handle.
pub(super) fn entries(root: &Path) -> Result<Vec<PathBuf>> {
    let mut found = Vec::new();
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        if entry
            .file_name()
            .to_str()
            .is_some_and(super::super::pull::identifier)
        {
            found.push(entry.path());
        }
    }
    Ok(found)
}

/// The entry a lease names: a durable one if it exists, otherwise foreground.
pub(super) fn locate(root: &Path, durable: &Path, handle: &str) -> PathBuf {
    let entry = durable.join(handle);
    if entry.is_dir() {
        entry
    } else {
        root.join(handle)
    }
}

/// How often staging looks whether its copy has ended or is not wanted any more.
const COPY_POLL: Duration = Duration::from_millis(10);

/// How long an unwanted copy may take to end by itself.
const COPY_STOP: Duration = Duration::from_secs(2);

/// Ends a copy. GNU rsync copies in child processes, which it stops on SIGTERM
/// but cannot on SIGKILL, so that one only follows after `limit`.
fn end(copy: &mut Child, limit: Duration) -> Result<()> {
    let id = libc::pid_t::try_from(copy.id())?;
    // The ID belongs to our child until it has been waited for.
    unsafe {
        libc::kill(id, libc::SIGTERM);
    }
    let asked = Instant::now();
    while copy.try_wait()?.is_none() {
        if asked.elapsed() >= limit {
            copy.kill()?;
            copy.wait()?;
            break;
        }
        thread::sleep(COPY_POLL);
    }
    Ok(())
}

/// Fails once the submitter no longer waits for its snapshot.
fn wanted(stop: &CancellationToken) -> Result<()> {
    ensure!(!stop.is_cancelled(), "the submission was interrupted");
    Ok(())
}

/// Copies `source` to `target`, until `stop` is cancelled. What rsync says
/// about a copy that succeeds, such as a file it skipped, goes to `notice`.
fn copy_tree(
    source: &Path,
    target: &Path,
    rules: &[String],
    stop: &CancellationToken,
    notice: impl FnOnce(String),
) -> Result<()> {
    ensure!(
        !target.starts_with(source)
            && !source.starts_with(target.parent().context("missing spool")?),
        "keep the job spool outside the submitted tree"
    );
    let mut path = source.as_os_str().to_owned();
    path.push("/");
    fs::create_dir(target)?;
    // Files, because a full pipe would stop rsync while this waits for its end.
    let (stdout, stderr) = (tempfile::tempfile()?, tempfile::tempfile()?);
    let mut copy = Command::new("rsync")
        .env_clear()
        .args(["--recursive", "--links", "--perms", "--times"])
        .args(rules.iter().map(|r| format!("--exclude={r}")))
        .arg("--")
        .arg(path)
        .arg(target)
        .stdin(Stdio::null())
        .stdout(stdout.try_clone()?)
        .stderr(stderr.try_clone()?)
        .spawn()
        .context("running rsync")?;
    let status = loop {
        if let Some(status) = copy.try_wait()? {
            break status;
        }
        if let Err(error) = wanted(stop) {
            end(&mut copy, COPY_STOP)?;
            return Err(error);
        }
        thread::sleep(COPY_POLL);
    };
    // Errors go to stderr, but openrsync names a skipped file on stdout, which
    // is not this process's to write to. Errors come first, to survive the cut.
    let mut said = Vec::new();
    for mut output in [stderr, stdout] {
        output.rewind()?;
        output.read_to_end(&mut said)?;
    }
    if !status.success() {
        bail!(snapshot_failure(status, &said));
    }
    if let Some(said) = excerpt(&said) {
        notice(format!("copying a job snapshot, rsync said: {said}"));
    }
    Ok(())
}

/// How much of rsync's output a message repeats. It names files, one or more
/// lines for each that failed, but never holds their contents.
const MAX_OUTPUT: usize = 1024;

/// The start of what rsync said, safe to print, or nothing if it said nothing.
fn excerpt(output: &[u8]) -> Option<String> {
    let text = String::from_utf8_lossy(output);
    // A file name may hold terminal control characters.
    let text = text
        .trim()
        .replace(|c: char| c.is_control() && c != '\n', "?");
    let shown = &text[..text.floor_char_boundary(MAX_OUTPUT)];
    let cut = if shown.len() < text.len() {
        " [truncated]"
    } else {
        ""
    };
    (!shown.is_empty()).then(|| format!("{shown}{cut}"))
}

/// Describes a failed copy by rsync's exit status, or the signal that ended
/// it, and the start of its output, where the first failure is.
fn snapshot_failure(status: ExitStatus, output: &[u8]) -> String {
    let said = excerpt(output);
    let said = said.as_deref().unwrap_or("no error output");
    format!("snapshot failed: rsync ended with {status}: {said}")
}

#[cfg(test)]
mod tests;

fn digest(directory: &Path, manifest: &[u8], stop: &CancellationToken) -> Result<String> {
    let mut hash = Sha256::new();
    hash.update((manifest.len() as u64).to_le_bytes());
    hash.update(manifest);
    let mut entries = vec![directory.join("source")];
    if directory.join("context").try_exists()? {
        entries.push(directory.join("context"));
    }
    let mut count = 0;
    while let Some(path) = entries.pop() {
        wanted(stop)?;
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
                wanted(stop)?;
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
    /// Copies the job's source into a new entry. Once `stop` is cancelled this
    /// ends the copy, removes the entry and fails.
    pub fn stage(
        root: &Path,
        mut submission: Submission,
        platform: String,
        wait_ms: u64,
        leased: bool,
        stop: &CancellationToken,
    ) -> Result<Self> {
        // An agent leasing AWS slots asks its controller to sign the job's egress.
        let egress = if leased {
            crate::egress::request(&submission.job.network, submission.options.timeout)?
        } else {
            None
        };
        let handle = random_id()?;
        let directory = tempfile::Builder::new()
            .prefix(&handle)
            .rand_bytes(0)
            .tempdir_in(root)?;
        let dir = directory.path();
        let alive = File::create_new(dir.join("alive"))?;
        let alive = FileLock::acquire(alive)?;
        File::create_new(dir.join("executing"))?;
        let job = &mut submission.job;
        let worktree = job.source.clone();
        let base = spool_base(root);
        ensure!(!worktree.starts_with(base), "cannot submit local job state");
        let rules = filters::rules(&worktree, &job.exclude)?
            .context("cannot safely snapshot these source filters or tree size")?;
        job.source = dir.join("source");
        let notice = |said| eprintln!("{said}");
        copy_tree(&worktree, &job.source, &rules, stop, notice)?;
        if let ContainerSource::DockerContext(path) = &mut job.container {
            ensure!(!path.starts_with(base), "cannot submit local job state");
            let context = dir.join("context");
            copy_tree(path, &context, &filters::private_rules(), stop, notice)?;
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
            digest: digest(dir, &bytes, stop)?,
            platform,
            wait_ms,
            egress,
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
    pub fn persist(&self, keep_until_ms: u64, scope: String, detached: bool) -> Result<()> {
        let value = Durable {
            keep_until_ms,
            bind_by_ms: now_ms()
                .saturating_add(self.ticket.wait_ms)
                .saturating_add(u64::try_from(BINDING_GRACE.as_millis())?),
            scope,
            detached,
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

/// A ticket's largest form: two egress allowlists at their host byte limits.
const MAX_TICKET: u64 = 8192;

pub(super) fn ticket(dir: &Path) -> Result<LocalTicket> {
    Ok(serde_json::from_slice(&bounded(
        &dir.join("ticket"),
        MAX_TICKET,
    )?)?)
}

pub(super) fn acknowledged(dir: &Path) -> bool {
    dir.join("accepted").is_file()
}

/// Mark the entry as consumed, so that no agent starts its job from now on. An
/// agent that took the job before, or an entry that is gone, is no error.
pub(super) fn forbid(dir: &Path) -> Result<()> {
    match save(dir, "consumed", b"") {
        Err(_) if dir.join("consumed").is_file() || !dir.try_exists()? => Ok(()),
        saved => saved,
    }
}

/// Whether the executor recorded how the job ended, either a command result
/// or an error.
pub(super) fn has_result(dir: &Path) -> bool {
    dir.join("result").is_file()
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
    let _collecting = FileLock::wait(
        File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(dir.join("collect"))?,
    )?;
    let published = dir.join("published").is_file();
    let destination = match value.destination.as_deref() {
        // An earlier collector may have stopped between publishing and
        // recording it. Its exact copy counts as published.
        Some(destination) if !published && !identical(&dir.join("artifact"), destination)? => {
            Some(destination)
        }
        _ => None,
    };
    let result = collect(dir, destination, succeeded)?;
    if !published {
        save(dir, "published", b"")?;
        remove_all(dir, &["source", "context", "artifact"])?;
    }
    Ok(result)
}

fn identical(left: &Path, right: &Path) -> Result<bool> {
    let (Ok(a), Ok(b)) = (left.symlink_metadata(), right.symlink_metadata()) else {
        return Ok(false);
    };
    if !a.is_file() || !b.is_file() || a.len() != b.len() {
        return Ok(false);
    }
    let hash = |path: &Path| -> Result<_> {
        let mut hash = Sha256::new();
        let mut file = File::open(path)?;
        let mut buffer = [0; 16_384];
        loop {
            match file.read(&mut buffer)? {
                0 => return Ok(hash.finalize()),
                n => hash.update(&buffer[..n]),
            }
        }
    };
    Ok(hash(left)? == hash(right)?)
}

fn remove_all(dir: &Path, names: &[&str]) -> Result<()> {
    for name in names {
        let path = dir.join(name);
        match path.symlink_metadata() {
            Ok(meta) if meta.is_dir() => fs::remove_dir_all(path)?,
            Ok(_) => fs::remove_file(path)?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

/// Drop the source and build context once the executor has used them.
pub(super) fn release_snapshot(dir: &Path) -> Result<()> {
    remove_all(dir, &["source", "context"])
}

/// Whether an executor is still working on this entry. Probe it only after
/// the controller reports a terminal status: an executor that starts then
/// would find its lease withdrawn anyway.
pub(super) fn executing(dir: &Path) -> bool {
    File::open(dir.join("executing"))
        .is_ok_and(|f| matches!(FileLock::acquire(f), Err(TryLockError::WouldBlock)))
}

pub(super) fn alive(dir: &Path) -> bool {
    File::open(dir.join("alive"))
        .is_ok_and(|f| matches!(FileLock::acquire(f), Err(TryLockError::WouldBlock)))
        || retained(dir)
}

/// Whether this is the entry of a foreground job whose submitter waits for it.
pub(super) fn attended(dir: &Path) -> bool {
    alive(dir) && matches!(dir.join("durable").try_exists(), Ok(false))
}

/// Whether the submitter that held this entry is known to be gone. Unlike
/// [`alive`], this does not take an entry that it cannot read for an old one.
pub(super) fn abandoned(dir: &Path) -> bool {
    free(&dir.join("alive")).is_some()
}

/// Takes a lock whose holder is gone. The inner value is empty if the lock file
/// is gone too, and the outer one if there is a holder or no telling.
fn free(lock: &Path) -> Option<Option<FileLock>> {
    match File::open(lock) {
        Ok(file) => FileLock::acquire(file).ok().map(Some),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Some(None),
        Err(_) => None,
    }
}

/// A hard-killed submitter cannot run TempDir cleanup. Only remove our
/// private directories after the submitter and executor locks are both free. A
/// removal that was cut short may have left the entry without either lock file.
/// An entry that cannot be removed does not keep the others.
pub(super) fn reap(root: &Path) -> Result<()> {
    let mut reaped = Ok(());
    for dir in entries(root)? {
        let Ok(meta) = dir.symlink_metadata() else {
            continue;
        };
        if !meta.is_dir()
            || meta.modified()?.elapsed().unwrap_or_default().as_secs() < 60
            || retained(&dir)
        {
            continue;
        }
        let Some(_owner) = free(&dir.join("alive")) else {
            continue;
        };
        let Some(_active) = free(&dir.join("executing")) else {
            continue;
        };
        if let Err(error) = fs::remove_dir_all(&dir) {
            reaped = Err(error).with_context(|| format!("removing {}", dir.display()));
        }
    }
    reaped
}

pub(super) fn consume(dir: &Path, ticket: &LocalTicket, id: i64) -> Result<Manifest> {
    ensure!(alive(dir), "local authorization withdrawn");
    let (job, expires): (i64, u64) = serde_json::from_slice(&bounded(&dir.join("job"), 64)?)?;
    ensure!(job == id, "job identity mismatch");
    ensure!(now_ms() <= expires, "local authorization expired");
    let expected: LocalTicket = serde_json::from_slice(&bounded(&dir.join("ticket"), MAX_TICKET)?)?;
    ensure!(&expected == ticket, "local ticket mismatch");
    let bytes = bounded(&dir.join("manifest"), MAX_MANIFEST)?;
    let manifest: Manifest = serde_json::from_slice(&bytes)?;
    ensure!(
        digest(dir, &bytes, &CancellationToken::new())? == expected.digest,
        "snapshot or command changed"
    );
    ensure!(
        now_ms() <= expires && alive(dir),
        "local authorization expired"
    );
    save(dir, "consumed", b"")?;
    Ok(manifest)
}

/// How a job without a command result ended. The tag is written before the
/// result, so a reader that sees the result also sees the tag.
pub(super) fn failure_outcome(dir: &Path) -> Outcome {
    bounded(&dir.join("outcome"), 64)
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or(Outcome::InfrastructureError)
}

pub(super) fn result(dir: &Path, value: &Result<JobResult>) -> Result<()> {
    if let Err(error) = value {
        let outcome = crate::ended::outcome_of(error).unwrap_or(Outcome::InfrastructureError);
        save(dir, "outcome", &serde_json::to_vec(&outcome)?)?;
    }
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
