//! Detached and keyed pull submissions. A durable entry outlives its
//! submitting process, so any local process of the same user can later watch,
//! read logs from or cancel the job by number. Ohio still sees only the ticket.
use super::{LocalTicket, PullClient, Submission, logs, spool};
use crate::{
    JobResult, Pool,
    controller::{LogPage, protocol::valid_submission_key},
    queue::now_ms,
};
use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs, io,
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    time::Duration,
};
use tempfile::NamedTempFile;
use tokio::{task::spawn_blocking, time::sleep};

/// How long a finished detached job stays available to watchers and to
/// replays of its idempotency key.
pub const RETENTION: Duration = Duration::from_secs(86_400);

/// Wait until the controller reports a terminal state, and for a finished
/// job until the executor's local receipt is present.
pub(super) async fn settle(
    client: &PullClient,
    ticket: &LocalTicket,
    dir: &Path,
) -> Result<Option<bool>> {
    loop {
        let status = match client.status(ticket).await {
            Ok(status) => status,
            Err(_) => client.status(ticket).await?,
        };
        match status.as_str() {
            "queued" | "scheduling" | "running" | "cancelling" => {
                sleep(Duration::from_millis(250)).await
            }
            "cancelled" => return Ok(None),
            "succeeded" | "failed" => {
                // The status transaction commits before the worker receives
                // its response. A status alone never authorizes an export.
                tokio::time::timeout(Duration::from_secs(12), async {
                    while !spool::acknowledged(dir) {
                        sleep(Duration::from_millis(25)).await;
                    }
                })
                .await
                .context("no local completion receipt")?;
                return Ok(Some(status == "succeeded"));
            }
            "interrupted" => bail!("local job interrupted"),
            _ => bail!("unknown job status"),
        }
    }
}

/// A pull job submitted from this machine, found by its controller number.
pub struct PullJob {
    id: i64,
    pub(super) dir: PathBuf,
    ticket: LocalTicket,
}

impl PullJob {
    /// Find a detached or keyed job in the local spool. Foreground jobs belong
    /// to their submitting process and cannot be attached.
    pub fn open(state: &Path, id: i64) -> Result<Self> {
        ensure!(id > 0, "invalid job identifier");
        let root = spool::root(state)?;
        for entry in fs::read_dir(&root)? {
            let dir = entry?.path();
            let named = dir
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(crate::controller::pull::identifier);
            if named && dir.is_dir() && spool::bound(&dir).ok().flatten() == Some(id) {
                ensure!(spool::retained(&dir), "job {id} is not a detached pull job");
                let ticket = spool::ticket(&dir)?;
                return Ok(Self { id, dir, ticket });
            }
        }
        bail!("no detached pull job {id} on this machine")
    }

    pub fn id(&self) -> i64 {
        self.id
    }

    pub async fn status(&self, client: &PullClient) -> Result<String> {
        client.status(&self.ticket).await
    }

    /// Request cancellation; true once the controller has accepted it.
    pub async fn cancel(&self, client: &PullClient) -> Result<bool> {
        client.cancel(&self.ticket).await
    }

    /// The same page contract as the controller's job log endpoint.
    pub async fn logs(&self, client: &PullClient, after: i64) -> Result<LogPage> {
        let status = self.status(client).await?;
        let terminal = matches!(
            status.as_str(),
            "succeeded" | "failed" | "cancelled" | "interrupted"
        );
        logs::page(&self.dir.join("logs"), after, status, terminal)
    }

    /// The executor's error, when the job produced no command result.
    pub fn error(&self) -> Result<Option<String>> {
        spool::failure(&self.dir)
    }

    /// Wait for the job, then publish its output once. `None` means cancelled.
    pub async fn wait(&self, client: &PullClient) -> Result<Option<JobResult>> {
        let Some(succeeded) = settle(client, &self.ticket, &self.dir).await? else {
            return Ok(None);
        };
        let dir = self.dir.clone();
        spawn_blocking(move || spool::collect_durable(&dir, succeeded))
            .await?
            .map(Some)
    }
}

/// Submit a job that outlives this process and return once the controller
/// has numbered it. With a key, a repeated identical call returns the same job
/// and a different call under the same key is rejected.
pub async fn submit_durable(
    client: &PullClient,
    pool: &Pool,
    state: &Path,
    submission: Submission,
    key: Option<&str>,
) -> Result<PullJob> {
    let root = spool::root(state)?;
    let key = key
        .map(|key| Key::new(&root, &client.identity(), key, &submission))
        .transpose()?;
    if let Some(key) = &key
        && let Some(handle) = key.replay()?
    {
        return number(client, &root, &handle).await;
    }
    let (submission, platform, wait_ms, budget) = super::admit(pool, submission)?;
    let keep_until = now_ms().saturating_add(u64::try_from((budget + RETENTION).as_millis())?);
    let stage_root = root.clone();
    let pending = spawn_blocking(move || {
        let pending = spool::Pending::stage(&stage_root, submission, platform, wait_ms)?;
        pending.persist(keep_until)?;
        Ok::<_, anyhow::Error>(pending)
    })
    .await??;
    let handle = pending.ticket.handle.clone();
    let dir = pending.release();
    if let Some(key) = &key
        && let Some(winner) = key.claim(&handle)?
    {
        fs::remove_dir_all(&dir)?;
        return number(client, &root, &winner).await;
    }
    number(client, &root, &handle).await
}

/// Submit a staged ticket (idempotent by handle) and bind its number.
async fn number(client: &PullClient, root: &Path, handle: &str) -> Result<PullJob> {
    let dir = root.join(handle);
    let ticket = spool::ticket(&dir)?;
    let id = match spool::bound(&dir)? {
        Some(id) => id,
        None => {
            let id = match client.submit(&ticket).await {
                Ok(id) => id,
                Err(_) => client.submit(&ticket).await?,
            };
            spool::bind(&dir, ticket.wait_ms, id)?;
            id
        }
    };
    Ok(PullJob { id, dir, ticket })
}

#[derive(Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Record {
    handle: String,
    fingerprint: String,
}

/// An idempotency key, scoped to the submitting credential and bound to the
/// exact request as the caller gave it.
struct Key {
    path: PathBuf,
    fingerprint: String,
    root: PathBuf,
}

impl Key {
    fn new(root: &Path, identity: &str, key: &str, submission: &Submission) -> Result<Self> {
        ensure!(valid_submission_key(key), "invalid idempotency key");
        let keys = root.join("keys");
        match fs::DirBuilder::new().mode(0o700).create(&keys) {
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            result => result?,
        }
        let name = Sha256::new()
            .chain_update(b"buildpool-pull-key/v1\0")
            .chain_update(identity.as_bytes())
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
        let bytes = match fs::read(&self.path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let record: Record = serde_json::from_slice(&bytes)?;
        ensure!(
            record.fingerprint == self.fingerprint,
            "idempotency key already belongs to a different submission"
        );
        let dir = self.root.join(&record.handle);
        if crate::controller::pull::identifier(&record.handle) && spool::retained(&dir) {
            return Ok(Some(record.handle));
        }
        // The entry has passed its retention and the reaper owns it.
        fs::remove_file(&self.path)?;
        Ok(None)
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
            Ok(_) => Ok(None),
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
            fs::remove_file(path)?;
        }
    }
    Ok(())
}
