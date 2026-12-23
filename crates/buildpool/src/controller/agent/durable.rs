//! Detached and keyed pull submissions. A durable entry outlives its
//! submitting process, so any local process of the same user can later watch,
//! read logs from or cancel the job by number. Ohio still sees only the ticket.
use super::{
    Link, LocalTicket, PullClient, Submission, link::not_cancelled, logs, report::unfinished, spool,
};
use crate::{
    JobResult, Outcome, Pool,
    controller::{
        LogEntry, LogPage,
        protocol::valid_submission_key,
        pull::{LocalStatus, PullTiming},
    },
    queue::now_ms,
    slots::FileLock,
};
use anyhow::{Context, Result, anyhow, bail, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fmt,
    fs::{self, File, TryLockError},
    io::{self, Read},
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    sync::{Mutex, PoisonError},
    time::Duration,
};
use tempfile::NamedTempFile;
use tokio::{task::spawn_blocking, time::sleep};
use tokio_util::sync::CancellationToken;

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
                if let Some(error) = resultless(dir, outcome, error) {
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

/// Why the controller ended a job with this `outcome` and `error` without a
/// command result. `None` if it has one, or if the controller does not say.
fn resultless(
    dir: &Path,
    outcome: Option<Outcome>,
    error: Option<String>,
) -> Option<anyhow::Error> {
    if matches!(outcome?, Outcome::Passed | Outcome::ExitNonzero) {
        return None;
    }
    // The worker writes its result before it reports the completion, so an
    // executor's error is already here.
    let error = spool::failure(dir)
        .ok()
        .flatten()
        .or(error)
        .unwrap_or_else(|| "the job ended without a result".into());
    Some(anyhow!(error))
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

    /// The controller's state of the job, asked for through a short outage.
    pub async fn status(&self, client: &PullClient) -> Result<String> {
        Link::new(client).status(&self.ticket).await
    }

    /// Request cancellation; true once the controller has accepted it. A
    /// request without an answer is repeated through a short outage. Pass the
    /// `link` of a [`wait`](Self::wait) that was given up for it, so that both
    /// count as one outage.
    pub async fn cancel(&self, link: &Link<'_>) -> Result<bool> {
        let accepted = link.cancel(&self.ticket).await;
        accepted.map_err(|error| not_cancelled(self.id, error))
    }

    /// The same page contract as the controller's job log endpoint. A page is
    /// complete once the job is terminal and no executor still writes.
    pub async fn logs(&self, client: &PullClient, after: i64) -> Result<LogPage> {
        self.page(client.status(&self.ticket).await?, after)
    }

    /// The next [`logs`](Self::logs) page for a reader that follows the job,
    /// also through a short outage of the controller.
    pub async fn follow(&self, client: &PullClient, after: i64) -> Result<LogPage> {
        self.page(self.status(client).await?, after)
    }

    /// The next entries the job has written on this machine, at most a page of
    /// them, without asking the controller. For a reader that waits for
    /// [`follow`](Self::follow) and shows the output meanwhile.
    pub fn written(&self, after: i64) -> Result<Vec<LogEntry>> {
        let page = logs::page(&self.dir.join("logs"), after, String::new(), false)?;
        Ok(page.entries)
    }

    fn page(&self, status: String, after: i64) -> Result<LogPage> {
        let terminal = matches!(
            status.as_str(),
            "succeeded" | "failed" | "cancelled" | "interrupted"
        );
        let settled = terminal && !spool::executing(&self.dir);
        logs::page(&self.dir.join("logs"), after, status, settled)
    }

    /// Why the job ended in the terminal `status` without a command result. The
    /// controller knows why it ended a job as interrupted or without a run, but
    /// its reason is left out if it does not answer now.
    pub async fn error(&self, client: &PullClient, status: &str) -> Result<Option<String>> {
        let interrupted = status == "interrupted";
        if !interrupted {
            let failure = spool::failure(&self.dir)?;
            if status == "cancelled" {
                return Ok(failure);
            }
            if let Some(message) = failure {
                return Ok(Some(unfinished(&self.dir, None, &anyhow!(message)).1));
            }
        }
        let ended = client.local_status(&self.ticket).await.ok();
        if interrupted {
            let reason = ended.and_then(|ended| ended.error);
            return Ok(Some(JobInterrupted(reason).to_string()));
        }
        Ok(ended.and_then(|LocalStatus { outcome, error, .. }| {
            let error = resultless(&self.dir, outcome, error)?;
            Some(unfinished(&self.dir, outcome, &error).1)
        }))
    }

    /// Wait for the job, then publish its output once. `None` means cancelled.
    /// This fails if the controller stays away for too long, and the job then
    /// stays as it is: whoever waits for it may ask again. The error of a job
    /// that ended is the one in its [`report`](Self::report).
    pub async fn wait(&self, link: &Link<'_>) -> Result<Option<JobResult>> {
        let (outcome, error) = match settle(link, &self.ticket, &self.dir).await? {
            Settled::Cancelled => return Ok(None),
            Settled::Interrupted(reason) => return Err(JobInterrupted(reason).into()),
            Settled::Finished(succeeded) => match self.collect(succeeded).await {
                Ok(result) => return Ok(Some(result)),
                Err(error) => (None, error),
            },
            Settled::Unfinished(job) => (job.outcome, job.error),
        };
        Err(anyhow!(unfinished(&self.dir, outcome, &error).1))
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
    let request = Request {
        client,
        pool,
        state,
        submission,
        key,
        detached,
    };
    let sent = Mutex::new(None);
    match request.submit(&Link::new(client), &sent).await {
        // Without a key, nothing can find this entry again.
        Err(error) if key.is_none() => Err(match taken(&sent) {
            Some(dir) => discard(&dir, error),
            None => error,
        }),
        submitted => submitted,
    }
}

/// Submit a keyed job for a caller that stays to wait for it. `None` once
/// `shutdown` ended the submission: the job is then cancelled, unless it was
/// first submitted detached. This fails if the job could not be cancelled and
/// may still run. Pass the `link` on to [`PullJob::wait`] and
/// [`PullJob::cancel`], so that an outage counts as one for all of them.
pub async fn submit_keyed(
    link: &Link<'_>,
    pool: &Pool,
    state: &Path,
    submission: Submission,
    key: &str,
    shutdown: impl Future<Output = ()>,
) -> Result<Option<PullJob>> {
    let request = Request {
        client: link.client(),
        pool,
        state,
        submission,
        key: Some(key),
        detached: false,
    };
    let sent = Mutex::new(None);
    tokio::select! {
        biased;
        () = shutdown => {}
        job = request.submit(link, &sent) => return job.map(Some),
    }
    let Some(dir) = taken(&sent) else {
        // The controller was not asked for anything yet.
        return Ok(None);
    };
    if !spool::durable(&dir).is_some_and(|value| value.detached) {
        // No agent starts the job without its number. Another submitter with
        // the same key may have learned that, and the job then runs on.
        let outlives = || spool::bound(&dir);
        link.withdraw(&spool::ticket(&dir)?, outlives).await?;
    }
    Ok(None)
}

fn taken(sent: &Mutex<Option<PathBuf>>) -> Option<PathBuf> {
    sent.lock().unwrap_or_else(PoisonError::into_inner).take()
}

/// One call to submit a durable job.
struct Request<'a> {
    client: &'a PullClient,
    pool: &'a Pool,
    state: &'a Path,
    submission: Submission,
    key: Option<&'a str>,
    detached: bool,
}

struct Entry {
    dir: PathBuf,
    key: Option<Key>,
}

impl Request<'_> {
    /// Submits the job of the request's entry and binds its number. `sent` is
    /// the entry whose ticket the controller may have seen.
    async fn submit(&self, link: &Link<'_>, sent: &Mutex<Option<PathBuf>>) -> Result<PullJob> {
        // A second entry only follows one whose job can never run any more.
        for last in [false, true] {
            let entry = self.entry().await?;
            *sent.lock().unwrap_or_else(PoisonError::into_inner) = Some(entry.dir.clone());
            if let Some(job) = self.number(link, entry, last).await? {
                return Ok(job);
            }
            taken(sent);
            // Staging the second entry may take longer than an outage may last.
            link.rest();
        }
        bail!("the number of the job arrived too late, and the job will not run; submit it again")
    }

    /// Submit an entry's ticket (idempotent by handle) and bind its number,
    /// without which no agent starts the job. `None` if it must stay without
    /// one, because the entry expired or its key was given to another.
    async fn number(&self, link: &Link<'_>, entry: Entry, last: bool) -> Result<Option<PullJob>> {
        let Entry { dir, key } = entry;
        if let Some(id) = spool::bound(&dir)? {
            return PullJob::at(id, dir).map(Some);
        }
        let ticket = spool::ticket(&dir)?;
        let id = link.submit(&ticket).await?;
        // An agent gives up on a job whose number does not arrive in time. The
        // key must not stay with a job that ended before anyone here learned
        // its number. Ask only once: an agent may be waiting for the number.
        let ended = key.is_some()
            && !last
            && link
                .status_now(&ticket)
                .await
                .is_ok_and(|status| matches!(status.as_str(), "failed" | "interrupted"));
        let keys = KeysLock::wait(&spool::durable_root(self.state)?).await?;
        if !spool::replayable(&dir) {
            return Ok(None);
        }
        if let Some(key) = &key {
            if !key.names(&keys, &ticket.handle)? {
                return Ok(None);
            }
            if ended && spool::bound(&dir)?.is_none() {
                key.release(&keys, &ticket.handle)?;
                return Ok(None);
            }
        }
        spool::bind(&dir, ticket.wait_ms, id)?;
        drop(keys);
        PullJob::at(id, dir).map(Some)
    }

    /// The durable entry of a submission: the one its key names, or a new one.
    async fn entry(&self) -> Result<Entry> {
        let spool = spool::root(self.state)?;
        ensure!(
            spool::durable_supported(&spool),
            "the pull worker for {} has not run this version; upgrade and restart it \
             before submitting detached or keyed jobs",
            spool.display()
        );
        let root = spool::durable_root(self.state)?;
        let submission = super::normalize(self.pool, self.submission.clone())?;
        let scope = self.client.identity();
        let key = self
            .key
            .map(|key| Key::new(&root, &scope, key, &submission))
            .transpose()?;
        if let Some(named) = &key
            && let Some(dir) = named.replay(&KeysLock::wait(&root).await?)?
        {
            return Ok(Entry { dir, key });
        }
        let (submission, platform, wait_ms, budget) = super::admit(self.pool, submission)?;
        let keep_until = now_ms().saturating_add(u64::try_from((budget + RETENTION).as_millis())?);
        let stage_root = root.clone();
        let leased = super::local(self.pool)?.leases_aws();
        let detached = self.detached;
        let staging = CancellationToken::new();
        let _abandoned = staging.clone().drop_guard();
        let pending = spawn_blocking(move || {
            let root = &stage_root;
            let pending =
                spool::Pending::stage(root, submission, platform, wait_ms, leased, &staging)?;
            pending.persist(keep_until, scope, detached)?;
            Ok::<_, anyhow::Error>(pending)
        })
        .await??;
        // Until the key names the entry, it goes with `pending`.
        let mut winner = None;
        if let Some(key) = &key {
            let keys = KeysLock::wait(&root).await?;
            winner = key.claim(&keys, &pending.ticket.handle)?;
        }
        let dir = winner.unwrap_or_else(|| pending.release());
        Ok(Entry { dir, key })
    }
}

fn discard(dir: &Path, error: anyhow::Error) -> anyhow::Error {
    match fs::remove_dir_all(dir) {
        Ok(()) => error,
        Err(cleanup) => error.context(format!("could not remove {}: {cleanup}", dir.display())),
    }
}

/// How often a submitter tries to lock the keys while another process does.
const LOCK_POLL: Duration = Duration::from_millis(10);

/// The lock on all keys of a spool. Whoever decides which entry a key names,
/// binds the number of an entry or removes one holds it, and reads what the
/// decision depends on only then. It ends with the process that holds it.
struct KeysLock {
    _lock: FileLock,
}

impl KeysLock {
    /// `None` while another process holds the lock.
    fn acquire(root: &Path) -> Result<Option<Self>> {
        let file = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(root.join("keys.lock"))?;
        match FileLock::acquire(file) {
            Ok(lock) => Ok(Some(Self { _lock: lock })),
            Err(TryLockError::WouldBlock) => Ok(None),
            Err(TryLockError::Error(error)) => Err(error.into()),
        }
    }

    /// Waits for the lock without blocking the task, which also has to notice
    /// an interruption.
    async fn wait(root: &Path) -> Result<Self> {
        loop {
            if let Some(lock) = Self::acquire(root)? {
                return Ok(lock);
            }
            sleep(LOCK_POLL).await;
        }
    }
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

    fn record(&self) -> Result<Option<Record>> {
        let mut bytes = Vec::new();
        match File::open(&self.path) {
            Ok(file) => file.take(4096).read_to_end(&mut bytes)?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        Ok(Some(serde_json::from_slice(&bytes)?))
    }

    fn names(&self, _keys: &KeysLock, handle: &str) -> Result<bool> {
        Ok(self.record()?.is_some_and(|record| record.handle == handle))
    }

    /// The entry of a previous identical submission, if its job may still run
    /// or has ended within its retention. Frees the key of any other entry.
    fn replay(&self, keys: &KeysLock) -> Result<Option<PathBuf>> {
        let Some(record) = self.record()? else {
            return Ok(None);
        };
        if record.fingerprint != self.fingerprint {
            return Err(KeyConflict.into());
        }
        ensure!(
            crate::controller::pull::identifier(&record.handle),
            "invalid idempotency key record"
        );
        let dir = self.root.join(&record.handle);
        if spool::replayable(&dir) {
            return Ok(Some(dir));
        }
        self.release(keys, &record.handle)?;
        Ok(None)
    }

    /// Free the key, which names `handle`. No agent starts that job from then
    /// on, whatever its controller or the clock says later. A crash in between
    /// leaves an entry that is not [`spool::replayable`], and the next
    /// submitter frees the key.
    fn release(&self, _keys: &KeysLock, handle: &str) -> Result<()> {
        spool::forbid(&self.root.join(handle))?;
        Ok(fs::remove_file(&self.path)?)
    }

    /// Give the key to the entry `handle`, or return the entry a concurrent
    /// caller gave it to.
    fn claim(&self, keys: &KeysLock, handle: &str) -> Result<Option<PathBuf>> {
        if let Some(winner) = self.replay(keys)? {
            return Ok(Some(winner));
        }
        let record = Record {
            handle: handle.into(),
            fingerprint: self.fingerprint.clone(),
        };
        let dir = self.path.parent().context("missing key directory")?;
        let mut file = NamedTempFile::new_in(dir)?;
        serde_json::to_writer(file.as_file_mut(), &record)?;
        file.as_file().sync_all()?;
        // A v0.13.0 submitter does not take the lock and may claim the key now.
        file.persist_noclobber(&self.path)
            .context("claiming the idempotency key; submit again")?;
        File::open(dir)?.sync_all()?;
        Ok(None)
    }
}

/// Remove the expired entries of a durable spool, and then the key records
/// without an entry. While a submitter holds the lock this leaves them for the
/// next round, so that one that was stopped then cannot hold up the agent.
pub(super) fn reap(root: &Path) -> Result<()> {
    let Some(_keys) = KeysLock::acquire(root)? else {
        return Ok(());
    };
    spool::reap(root).and(reap_keys(root))
}

fn reap_keys(root: &Path) -> Result<()> {
    let entries = match fs::read_dir(root.join("keys")) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    for entry in entries {
        let path = entry?.path();
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            // The record may name a job that still runs.
            Err(error) => return Err(error.into()),
        };
        let handle = serde_json::from_slice::<Record>(&bytes)
            .ok()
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
