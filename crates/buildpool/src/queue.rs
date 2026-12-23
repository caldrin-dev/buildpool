use crate::{Attempt, Provider, controller::Database, dagger::LogTarget, history, slots};
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::{
    fs,
    num::NonZeroUsize,
    path::Path,
    sync::{Arc, Mutex, MutexGuard},
    time::{SystemTime, UNIX_EPOCH},
};
use tempfile::{NamedTempFile, TempDir};

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Request {
    pub platform: String,
    pub provider: Option<Provider>,
    pub spot: bool,
    pub submitted_ms: u64,
    /// Demand from a queued pull ticket. A pull lease reaches an engine over
    /// Tailscale only, so this demand never scales an entry behind SSM.
    /// Never stored: the queue JSON stays as 0.11.0 wrote it.
    #[serde(skip)]
    pub pull: bool,
}

impl Request {
    pub fn age_seconds(&self) -> u64 {
        now_ms().saturating_sub(self.submitted_ms) / 1000
    }

    pub fn needs_aws(&self) -> bool {
        self.provider != Some(Provider::Mac)
    }
}

pub(crate) struct Ticket {
    pub id: String,
    pub request: Request,
    pub paused_queue_ms: u64,
    storage: Storage,
}

enum Storage {
    // The remote controller owns admission and history for an outbound lease.
    // Output stays in the submitter's private spool, never on the controller.
    Reserved {
        logs: std::path::PathBuf,
    },
    Files {
        root: std::path::PathBuf,
        dir: TempDir,
        _alive: slots::FileLock,
    },
    Sqlite {
        database: Database,
        id: i64,
        limit: Option<JobLimit>,
    },
}

/// The controller's `max-in-flight`. Whoever starts a job holds the lock from counting the
/// jobs that have a slot until the new job has its own, so two together never exceed it.
pub(crate) type JobLimit = Arc<Mutex<NonZeroUsize>>;

/// How many more jobs may get a slot while this is held.
pub(crate) struct Room<'a> {
    pub jobs: usize,
    _limit: Option<MutexGuard<'a, NonZeroUsize>>,
}

impl Ticket {
    pub(crate) fn log_target(&self, attempt: u16) -> Option<LogTarget<'_>> {
        match &self.storage {
            Storage::Sqlite { database, id, .. } => {
                Some(LogTarget::Database(database, *id, attempt))
            }
            Storage::Reserved { logs } => Some(LogTarget::Spool(logs, attempt)),
            Storage::Files { .. } => None,
        }
    }

    pub(crate) fn reserved(id: i64, request: Request, logs: std::path::PathBuf) -> Self {
        Self {
            id: id.to_string(),
            request,
            paused_queue_ms: 0,
            storage: Storage::Reserved { logs },
        }
    }

    pub fn new(root: &Path, request: Request) -> Result<Self> {
        let queue = root.join("queue");
        fs::create_dir_all(&queue)?;
        let dir = tempfile::Builder::new()
            .prefix("job-")
            .rand_bytes(16)
            .tempdir_in(queue)?;
        let id = dir
            .path()
            .file_name()
            .and_then(|name| name.to_str())
            .context("allocating a job ID")?
            .to_owned();
        let alive =
            slots::lock(&dir.path().join("alive"), false)?.context("locking new queue ticket")?;
        Ok(Self {
            id,
            request,
            paused_queue_ms: 0,
            storage: Storage::Files {
                root: root.into(),
                dir,
                _alive: alive,
            },
        })
    }

    pub fn managed(database: Database, id: i64, request: Request, paused_queue_ms: u64) -> Self {
        Self {
            id: id.to_string(),
            request,
            paused_queue_ms,
            storage: Storage::Sqlite {
                database,
                id,
                limit: None,
            },
        }
    }

    /// Gives a controller job a slot only while fewer jobs than `limit` have one.
    pub(crate) fn within(mut self, limit: JobLimit) -> Self {
        if let Storage::Sqlite { limit: own, .. } = &mut self.storage {
            *own = Some(limit);
        }
        self
    }

    pub(crate) fn room(&self) -> Result<Room<'_>> {
        let Storage::Sqlite {
            database,
            limit: Some(limit),
            ..
        } = &self.storage
        else {
            return Ok(Room {
                jobs: usize::MAX,
                _limit: None,
            });
        };
        let limit = limit
            .lock()
            .map_err(|_| anyhow::anyhow!("controller capacity lock poisoned"))?;
        Ok(Room {
            jobs: database.room(limit.get())?,
            _limit: Some(limit),
        })
    }

    pub fn is_managed(&self) -> bool {
        matches!(&self.storage, Storage::Sqlite { .. })
    }

    /// Where the job stands among those of its process that wait for a slot: the lowest is
    /// served first. A controller job keeps its number, so also its turn, over a restart and
    /// a retry.
    pub(crate) fn order(&self) -> i64 {
        match &self.storage {
            Storage::Sqlite { id, .. } => *id,
            Storage::Files { .. } | Storage::Reserved { .. } => {
                i64::try_from(self.request.submitted_ms).unwrap_or(i64::MAX)
            }
        }
    }

    pub async fn waiting(&self) -> Result<()> {
        match &self.storage {
            Storage::Reserved { .. } => Ok(()),
            Storage::Files { dir, .. } => {
                let mut new = NamedTempFile::new_in(dir.path())?;
                serde_json::to_writer(new.as_file_mut(), &self.request)?;
                new.persist(dir.path().join("waiting.json"))?;
                Ok(())
            }
            Storage::Sqlite { database, id, .. } => {
                database.patiently(|| database.waiting(*id)).await
            }
        }
    }

    pub async fn leased(&self, worker: &str, slot: u16) -> Result<()> {
        match &self.storage {
            Storage::Reserved { .. } => Ok(()),
            Storage::Files { dir, .. } => Ok(fs::remove_file(dir.path().join("waiting.json"))?),
            Storage::Sqlite { database, id, .. } => {
                database
                    .patiently(|| database.running(*id, worker, slot))
                    .await
            }
        }
    }

    pub async fn record(&self, attempt: &Attempt) -> Result<()> {
        match &self.storage {
            Storage::Reserved { .. } => Ok(()),
            Storage::Files { root, .. } => history::append(root, attempt),
            Storage::Sqlite { database, id, .. } => {
                database.patiently(|| database.record(*id, attempt)).await
            }
        }
    }
}

pub(crate) fn pending(root: &Path) -> Result<Vec<Request>> {
    let entries = match fs::read_dir(root.join("queue")) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    let mut requests: Vec<Request> = Vec::new();
    for entry in entries {
        let entry = entry?;
        if !entry.file_type()?.is_dir() || !entry.file_name().to_string_lossy().starts_with("job-")
        {
            continue;
        }
        let dir = entry.path();
        let bytes = match fs::read(dir.join("waiting.json")) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error.into()),
        };
        match slots::lock(&dir.join("alive"), false) {
            Ok(None) => {
                requests.push(serde_json::from_slice(&bytes).context("reading queued job")?)
            }
            Ok(Some(_)) => {
                let _ = fs::remove_dir_all(dir);
            }
            Err(error) if !dir.exists() => {
                let _ = error;
            }
            Err(error) => return Err(error),
        }
    }
    requests.retain(Request::needs_aws);
    requests.sort_by_key(|request| request.submitted_ms);
    Ok(requests)
}

pub(crate) fn now_ms() -> u64 {
    milliseconds(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default(),
    )
}

pub(crate) fn milliseconds(duration: std::time::Duration) -> u64 {
    duration.as_millis().try_into().unwrap_or(u64::MAX)
}
