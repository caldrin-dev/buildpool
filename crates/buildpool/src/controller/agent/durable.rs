//! Detached and keyed pull submissions. A durable entry outlives its
//! submitting process, so any local process of the same user can later watch,
//! read logs from or cancel the job by number. Ohio still sees only the ticket.
use super::{Link, LocalTicket, PullClient, Submission, logs, random_id, spool};
use crate::{
    JobResult, Outcome, Pool,
    controller::{
        LogPage,
        protocol::valid_submission_key,
        pull::{LocalStatus, PullTiming},
    },
    queue::now_ms,
};
use anyhow::{Context, Result, anyhow, bail, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fmt,
    fs::{self, File},
    io::{self, Read},
    os::unix::fs::{DirBuilderExt, MetadataExt},
    path::{Path, PathBuf},
    time::Duration,
};
use tempfile::NamedTempFile;
use tokio::{task::spawn_blocking, time::sleep};

/// How long a finished detached job stays available to watchers and to
/// replays of its idempotency key.
pub const RETENTION: Duration = Duration::from_secs(86_400);

#[cfg(test)]
mod tests;

/// How long a finished job may take to show its local completion receipt.
const RECEIPT_WAIT: Duration = Duration::from_secs(12);

/// The idempotency key already names a different submission.
#[derive(Debug)]
pub struct KeyConflict;

impl fmt::Display for KeyConflict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("idempotency key already belongs to a different submission")
    }
}

impl std::error::Error for KeyConflict {}

/// The controller ended the job as interrupted, with its reason when it
/// reported one.
#[derive(Debug)]
pub(super) struct JobInterrupted(pub(super) Option<String>);

impl fmt::Display for JobInterrupted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("local job interrupted")?;
        match &self.0 {
            Some(reason) => write!(f, ": {reason}"),
            None => Ok(()),
        }
    }
}

impl std::error::Error for JobInterrupted {}

/// How a job reached its terminal state, as this machine can tell.
pub(super) enum Settled {
    Cancelled,
    /// The controller ended the job as interrupted.
    Interrupted(Option<String>),
    /// A worker here recorded the command's result: `true` if it passed.
    Finished(bool),
    /// The job ended with no command result this machine may collect.
    Unfinished(Unfinished),
}

/// A job that ended without a collectable result.
pub(super) struct Unfinished {
    /// `succeeded` or `failed`, as the controller reported it.
    pub(super) status: String,
    /// The controller's outcome; none from a controller that predates it.
    pub(super) outcome: Option<Outcome>,
    pub(super) error: anyhow::Error,
}

/// Wait until the controller reports a terminal state, and for a job whose
/// command ran until the executor's local receipt is present.
pub(super) async fn settle(link: &Link<'_>, ticket: &LocalTicket, dir: &Path) -> Result<Settled> {
    settle_timed(link, ticket, dir)
        .await
        .map(|(settled, _)| settled)
}

/// [`settle`], also returning the timing the controller sent with the
/// terminal status reply.
async fn settle_timed(
    link: &Link<'_>,
    ticket: &LocalTicket,
    dir: &Path,
) -> Result<(Settled, Option<PullTiming>)> {
    loop {
        let LocalStatus {
            status,
            outcome,
            error,
            timing,
        } = link.local_status(ticket).await?;
        match status.as_str() {
            "queued" | "scheduling" | "running" | "cancelling" => {
                sleep(Duration::from_millis(250)).await
            }
            "cancelled" => return Ok((Settled::Cancelled, timing)),
            "succeeded" | "failed" => {
                // Only a command that ran leaves a receipt to wait for. An
                // older controller does not say, so wait as before.
                if outcome.is_some_and(|outcome| {
                    !matches!(outcome, Outcome::Passed | Outcome::ExitNonzero)
                }) {
                    // The worker writes its result before it reports the
                    // completion, so an executor's error is already here.
                    let error = spool::failure(dir)
                        .ok()
                        .flatten()
                        .or(error)
                        .unwrap_or_else(|| "the job ended without a result".into());
                    let error = anyhow!(error);
                    let unfinished = Unfinished {
                        status,
                        outcome,
                        error,
                    };
                    return Ok((Settled::Unfinished(unfinished), timing));
                }
                // The status transaction commits before the worker receives
                // its response. A status alone never authorizes an export.
                let receipt = tokio::time::timeout(RECEIPT_WAIT, async {
                    while !spool::acknowledged(dir) {
                        sleep(Duration::from_millis(25)).await;
                    }
                })
                .await;
                if receipt.is_err() {
                    let error = anyhow!(
                        "the controller reports the job {status}, but the worker on this \
                         machine never recorded that completion, so its result is withheld"
                    );
                    let unfinished = Unfinished {
                        status,
                        outcome,
                        error,
                    };
                    return Ok((Settled::Unfinished(unfinished), timing));
                }
                return Ok((Settled::Finished(status == "succeeded"), timing));
            }
            "interrupted" => return Ok((Settled::Interrupted(error), timing)),
            _ => bail!("unknown job status"),
        }
    }
}

/// A pull job submitted from this machine, found by its controller number.
pub struct PullJob {
    id: i64,
    pub(super) dir: PathBuf,
    ticket: LocalTicket,
    detached: bool,
}

impl PullJob {
    /// Find a detached or keyed job this client's controller numbered.
    /// Foreground jobs belong to their submitting process and cannot be
    /// attached.
    pub fn open(client: &PullClient, state: &Path, id: i64) -> Result<Self> {
        ensure!(id > 0, "invalid job identifier");
        let numbered = |dir: &Path| dir.is_dir() && spool::bound(dir).ok().flatten() == Some(id);
        let scope = client.identity();
        let mut reason = None;
        for dir in spool::entries(&spool::durable_root(state)?)? {
            // Numbers from different controllers may coincide: keep looking.
            if !numbered(&dir) {
                continue;
            }
            match spool::durable(&dir) {
                Some(value) if value.scope != scope => {}
                Some(_) if !spool::retained(&dir) => reason = Some("has passed its retention"),
                Some(_) => return Self::at(id, dir),
                None => {}
            }
        }
        if reason.is_none()
            && spool::entries(&spool::root(state)?)?
                .iter()
                .any(|dir| numbered(dir))
        {
            reason = Some("is a foreground job; only its submitting process follows it");
        }
        match reason {
            Some(reason) => bail!("pull job {id} {reason}"),
            None => bail!("no detached pull job {id} for this controller on this machine"),
        }
    }

    fn at(id: i64, dir: PathBuf) -> Result<Self> {
        let detached = spool::durable(&dir)
            .context("not a detached local job")?
            .detached;
        let ticket = spool::ticket(&dir)?;
        Ok(Self {
            id,
            dir,
            ticket,
            detached,
        })
    }

    pub fn id(&self) -> i64 {
        self.id
    }

    /// Whether the job was first submitted detached. A foreground replay of
    /// its key must not cancel it.
    pub fn detached(&self) -> bool {
        self.detached
    }

    pub async fn status(&self, client: &PullClient) -> Result<String> {
        client.status(&self.ticket).await
    }

    /// Request cancellation; true once the controller has accepted it. A
    /// request without an answer is repeated through a short outage.
    pub async fn cancel(&self, client: &PullClient) -> Result<bool> {
        Link::new(client).cancel(&self.ticket).await
    }

    /// The same page contract as the controller's job log endpoint. A page is
    /// complete once the job is terminal and no executor still writes.
    pub async fn logs(&self, client: &PullClient, after: i64) -> Result<LogPage> {
        self.page(self.status(client).await?, after)
    }

    /// The next [`logs`](Self::logs) page for a reader that follows the job,
    /// also through a short outage of the controller.
    pub async fn follow(&self, client: &PullClient, after: i64) -> Result<LogPage> {
        self.page(Link::new(client).status(&self.ticket).await?, after)
    }

    fn page(&self, status: String, after: i64) -> Result<LogPage> {
        let terminal = matches!(
            status.as_str(),
            "succeeded" | "failed" | "cancelled" | "interrupted"
        );
        let settled = terminal && !spool::executing(&self.dir);
        logs::page(&self.dir.join("logs"), after, status, settled)
    }

    /// The executor's error, when the job produced no command result.
    pub fn error(&self) -> Result<Option<String>> {
        spool::failure(&self.dir)
    }

    /// Wait for the job, then publish its output once. `None` means cancelled.
    /// This fails if the controller stays away for too long, and the job then
    /// stays as it is: whoever waits for it may ask again.
    pub async fn wait(&self, client: &PullClient) -> Result<Option<JobResult>> {
        match settle(&Link::new(client), &self.ticket, &self.dir).await? {
            Settled::Cancelled => Ok(None),
            Settled::Interrupted(reason) => Err(JobInterrupted(reason).into()),
            Settled::Finished(succeeded) => self.collect(succeeded).await.map(Some),
            Settled::Unfinished(unfinished) => Err(unfinished.error),
        }
    }

    pub(super) async fn settle_timed(
        &self,
        client: &PullClient,
    ) -> Result<(Settled, Option<PullTiming>)> {
        settle_timed(&Link::new(client), &self.ticket, &self.dir).await
    }

    pub(super) async fn collect(&self, succeeded: bool) -> Result<JobResult> {
        let dir = self.dir.clone();
        spawn_blocking(move || spool::collect_durable(&dir, succeeded)).await?
    }
}

/// Submit a job that outlives this process and return once the controller
/// has numbered it. With a key, a repeated identical call returns the same job
/// and a different call under the same key fails with [`KeyConflict`].
///
/// `detached` records whether this first submission hands the job over;
/// replays keep the first submission's choice.
pub async fn submit_durable(
    client: &PullClient,
    pool: &Pool,
    state: &Path,
    submission: Submission,
    key: Option<&str>,
    detached: bool,
) -> Result<PullJob> {
    let dir = entry(client, pool, state, submission, key, detached).await?;
    match number(&Link::new(client), dir.clone()).await {
        // Without a key, nothing can find this entry again.
        Err(error) if key.is_none() => Err(discard(&dir, error)),
        numbered => numbered,
    }
}

/// Submit a keyed job for a caller that stays to wait for it. `None` once
/// `shutdown` ended the submission: the job is then cancelled, unless it was
/// first submitted detached.
pub async fn submit_keyed(
    client: &PullClient,
    pool: &Pool,
    state: &Path,
    submission: Submission,
    key: &str,
    shutdown: impl Future<Output = ()>,
) -> Result<Option<PullJob>> {
    let dir = entry(client, pool, state, submission, Some(key), false).await?;
    let ticket = spool::ticket(&dir)?;
    let handed_over = spool::durable(&dir).is_some_and(|value| value.detached);
    let link = Link::new(client);
    tokio::select! {
        biased;
        () = shutdown => {
            // No agent runs the job: its number was never bound.
            if !handed_over {
                link.withdraw(&ticket).await?;
            }
            Ok(None)
        }
        job = number(&link, dir) => job.map(Some),
    }
}

/// The durable entry of a submission: the one its key names, or a new one.
async fn entry(
    client: &PullClient,
    pool: &Pool,
    state: &Path,
    submission: Submission,
    key: Option<&str>,
    detached: bool,
) -> Result<PathBuf> {
    let spool = spool::root(state)?;
    ensure!(
        spool::durable_supported(&spool),
        "the pull worker for {} has not run this version; upgrade and restart it \
         before submitting detached or keyed jobs",
        spool.display()
    );
    let root = spool::durable_root(state)?;
    let submission = super::normalize(pool, submission)?;
    let scope = client.identity();
    let key = key
        .map(|key| Key::new(&root, &scope, key, &submission))
        .transpose()?;
    if let Some(key) = &key
        && let Some(handle) = key.replay()?
    {
        return Ok(root.join(handle));
    }
    let (submission, platform, wait_ms, budget) = super::admit(pool, submission)?;
    let keep_until = now_ms().saturating_add(u64::try_from((budget + RETENTION).as_millis())?);
    let stage_root = root.clone();
    let leased = super::local(pool)?.leases_aws();
    let pending = spawn_blocking(move || {
        let pending = spool::Pending::stage(&stage_root, submission, platform, wait_ms, leased)?;
        pending.persist(keep_until, scope, detached)?;
        Ok::<_, anyhow::Error>(pending)
    })
    .await??;
    let handle = pending.ticket.handle.clone();
    let dir = pending.release();
    if let Some(key) = &key {
        match key.claim(&handle) {
            Ok(None) => {}
            Ok(Some(winner)) => {
                fs::remove_dir_all(&dir)?;
                return Ok(root.join(winner));
            }
            Err(error) => return Err(discard(&dir, error)),
        }
    }
    Ok(dir)
}

fn discard(dir: &Path, error: anyhow::Error) -> anyhow::Error {
    match fs::remove_dir_all(dir) {
        Ok(()) => error,
        Err(cleanup) => error.context(format!("could not remove {}: {cleanup}", dir.display())),
    }
}

/// Submit a staged ticket (idempotent by handle) and bind its number.
async fn number(link: &Link<'_>, dir: PathBuf) -> Result<PullJob> {
    let ticket = spool::ticket(&dir)?;
    let id = match spool::bound(&dir)? {
        Some(id) => id,
        None => {
            let id = link.submit(&ticket).await?;
            spool::bind(&dir, ticket.wait_ms, id)?;
            id
        }
    };
    PullJob::at(id, dir)
}

#[derive(Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Record {
    handle: String,
    fingerprint: String,
}

/// An idempotency key, scoped to the controller and submitting credential.
/// A new credential starts with no keys. The fingerprint covers the normalized
/// request (absolute paths, platform, command, environment and options), not
/// the contents of the source tree.
struct Key {
    path: PathBuf,
    fingerprint: String,
    root: PathBuf,
}

impl Key {
    fn new(root: &Path, scope: &str, key: &str, submission: &Submission) -> Result<Self> {
        ensure!(valid_submission_key(key), "invalid idempotency key");
        let keys = root.join("keys");
        match fs::DirBuilder::new().mode(0o700).create(&keys) {
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            result => result?,
        }
        let name = Sha256::new()
            .chain_update(b"buildpool-pull-key/v1\0")
            .chain_update(scope.as_bytes())
            .chain_update(b"\0")
            .chain_update(key.as_bytes())
            .finalize();
        let fingerprint = Sha256::new()
            .chain_update(b"buildpool-pull-submission/v1\0")
            .chain_update(serde_json::to_vec(submission)?)
            .finalize();
        Ok(Self {
            path: keys.join(crate::digest_hex(&name)),
            fingerprint: crate::digest_hex(&fingerprint),
            root: root.into(),
        })
    }

    /// The handle a previous identical submission staged, if it is retained.
    fn replay(&self) -> Result<Option<String>> {
        let mut bytes = Vec::new();
        let seen = match File::open(&self.path) {
            Ok(file) => {
                let seen = file.metadata()?;
                file.take(4096).read_to_end(&mut bytes)?;
                seen
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let record: Record = serde_json::from_slice(&bytes)?;
        if record.fingerprint != self.fingerprint {
            return Err(KeyConflict.into());
        }
        let dir = self.root.join(&record.handle);
        if crate::controller::pull::identifier(&record.handle) && spool::retained(&dir) {
            return Ok(Some(record.handle));
        }
        // The entry has passed its retention and the reaper owns it.
        self.forget(&seen)?;
        Ok(None)
    }

    /// Remove the record read as `seen`, never one a concurrent submitter
    /// has claimed since.
    ///
    /// Accepted window, at expiry only: if B forgets the expired record and
    /// claims the key after this caller read it, the rename below moves B's
    /// record aside. A third submitter C that looks before the restoring link
    /// finds no record and claims the key, and the restore yields to C. B's job
    /// still runs, but the key now names C's job, so one key started two jobs.
    /// This needs three submissions of one key within that instant of its
    /// expiry, and is accepted rather than locking every replay.
    fn forget(&self, seen: &fs::Metadata) -> Result<()> {
        let aside = self.path.with_extension(random_id()?);
        match fs::rename(&self.path, &aside) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            result => result?,
        }
        let moved = aside.symlink_metadata()?;
        if (moved.dev(), moved.ino()) != (seen.dev(), seen.ino()) {
            match fs::hard_link(&aside, &self.path) {
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                result => result?,
            }
        }
        fs::remove_file(&aside)?;
        Ok(())
    }

    /// Bind the key to `handle`, or return the handle a concurrent caller bound.
    fn claim(&self, handle: &str) -> Result<Option<String>> {
        let record = Record {
            handle: handle.into(),
            fingerprint: self.fingerprint.clone(),
        };
        let dir = self.path.parent().context("missing key directory")?;
        let mut file = NamedTempFile::new_in(dir)?;
        serde_json::to_writer(file.as_file_mut(), &record)?;
        file.as_file().sync_all()?;
        match file.persist_noclobber(&self.path) {
            Ok(_) => {
                File::open(dir)?.sync_all()?;
                Ok(None)
            }
            Err(error) if error.error.kind() == io::ErrorKind::AlreadyExists => self
                .replay()?
                .context("idempotency key released concurrently")
                .map(Some),
            Err(error) => Err(error.error.into()),
        }
    }
}

/// Drop key records whose entry the reaper has removed.
pub(super) fn reap_keys(root: &Path) -> Result<()> {
    let entries = match fs::read_dir(root.join("keys")) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    for entry in entries {
        let path = entry?.path();
        let handle = fs::read(&path)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Record>(&bytes).ok())
            .map(|record| record.handle);
        let live = handle.is_some_and(|handle| {
            crate::controller::pull::identifier(&handle) && root.join(handle).is_dir()
        });
        let fresh = path
            .metadata()
            .and_then(|meta| meta.modified())
            .is_ok_and(|time| time.elapsed().unwrap_or_default().as_secs() < 60);
        if !live && !fresh {
            match fs::remove_file(path) {
                Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error.into()),
                _ => {}
            }
        }
    }
    Ok(())
}
