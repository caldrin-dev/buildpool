use super::{
    ControllerConfig, JobEvent, JobTimings, JobView, StartupPause, StorageResult, StoredSubmission,
    engine_faults, worker_state::Unreleased,
};
use crate::{
    Attempt, Config, Outcome, Timing,
    boot_clock::since_boot_ms,
    queue::{Request, now_ms},
    slots,
};
use anyhow::{Context, Result, bail, ensure};
use rusqlite::{
    Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior, params,
};
use serde_json::{Value, json};
use std::{
    num::NonZeroUsize,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};
use tokio::sync::Notify;

mod in_flight;
mod lockout;
pub(crate) use lockout::{Locked, is_locked, unless_locked};
mod logs;
pub(super) mod maintenance;
pub(super) mod observer;
mod pull;
pub(crate) use pull::{Admission, Offer, SystemClock};
mod restart;
mod schema;
pub(super) mod submission;
#[cfg(test)]
mod timings_tests;

/// How long a statement waits for another connection's lock. A backup replicator such as
/// Litestream briefly takes the write lock to checkpoint the WAL; that must not fail admission.
/// Other database work queues behind the mutex while a statement waits. So does the thread that
/// runs all jobs, which then reads no output and notices no cancellation. [`lockout`] says what
/// happens when a statement has waited this long.
const BUSY_TIMEOUT: Duration = Duration::from_secs(1);
/// The same while the database is opened, when nothing else needs it yet.
const OPEN_TIMEOUT: Duration = Duration::from_secs(4);

pub(crate) struct Claimed {
    pub id: i64,
    pub job: StoredSubmission,
    pub request: Request,
    pub paused_queue_ms: u64,
}

#[derive(Clone)]
pub(crate) struct Database(Arc<Inner>);

#[derive(Debug)]
pub(crate) struct LocalConflict;

impl std::fmt::Display for LocalConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("conflicting local ticket")
    }
}

impl std::error::Error for LocalConflict {}

struct Inner {
    connection: Mutex<Connection>,
    /// Always locked before `connection`.
    unreleased: Mutex<Unreleased>,
    /// Always locked after `connection`, like `unsaved`.
    lock: lockout::Lock,
    unsaved: Mutex<pull::Unsaved>,
    /// Never locked together with another one.
    last_output: Mutex<Vec<logs::LastOutput>>,
    _owner: slots::FileLock,
    path: PathBuf,
    notify: Notify,
}

const JOB_FIELDS: &str = "id, status, config_version, submitted_ms, started_ms, finished_ms,
    worker, slot, error, CASE WHEN json_valid(spec) THEN
        CAST(json_extract(spec, '$.options.wait_for_slot.secs') * 1000 +
             (json_extract(spec, '$.options.wait_for_slot.nanos') + 999999) / 1000000 AS INTEGER)
    END AS queue_budget_ms";

const MAX_IN_FLIGHT_KEY: &str = "max-in-flight";

pub(super) fn timestamp_ms(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

fn job_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<JobView> {
    Ok(JobView {
        id: row.get(0)?,
        status: row.get(1)?,
        config_version: row.get(2)?,
        submitted_ms: row.get(3)?,
        queue_budget_ms: row
            .get::<_, Option<i64>>("queue_budget_ms")?
            .and_then(|budget| u64::try_from(budget).ok()),
        started_ms: row.get(4)?,
        finished_ms: row.get(5)?,
        worker: row.get(6)?,
        slot: row.get(7)?,
        error: row.get(8)?,
    })
}

fn attempts_for(conn: &Connection, id: i64) -> Result<Vec<Attempt>> {
    let mut stmt = conn.prepare("SELECT record FROM attempts WHERE job_id=?1 ORDER BY number")?;
    let rows = stmt.query_map([id], |row| row.get::<_, String>(0))?;
    rows.map(|row| Ok(serde_json::from_str(&row?)?)).collect()
}

fn duration_ms(from: i64, to: i64) -> Option<u64> {
    to.checked_sub(from)
        .and_then(|span| u64::try_from(span).ok())
}

fn event(connection: &Connection, job: i64, kind: &str, data: &Value) -> Result<()> {
    connection.execute(
        "INSERT INTO events(job_id, at_ms, kind, data) VALUES(?1,?2,?3,?4)",
        params![
            job,
            timestamp_ms(now_ms()),
            kind,
            serde_json::to_string(data)?
        ],
    )?;
    Ok(())
}

fn record_in(connection: &Connection, id: i64, attempt: &Attempt) -> Result<()> {
    connection.execute(
        "INSERT INTO attempts(job_id,number,record) VALUES(?1,?2,?3)",
        params![id, attempt.attempt, serde_json::to_string(attempt)?],
    )?;
    event(connection, id, "attempt", &serde_json::to_value(attempt)?)
}

/// Moves a job to its terminal state and records the event, inside the caller's transaction.
fn finish_in(
    tx: &Transaction<'_>,
    id: i64,
    result: &Result<StorageResult>,
    shutdown: bool,
    now: u64,
) -> Result<()> {
    let status: String = tx.query_row("SELECT status FROM jobs WHERE id=?1", [id], |row| {
        row.get(0)
    })?;
    let (status, result, error) = match status.as_str() {
        "cancelling" => ("cancelled", None, None),
        "queued" | "scheduling" | "running" => match result {
            Ok(result) => {
                let command = &result.command;
                engine_faults::answered(tx, &command.worker, command.slot)?;
                let status = if command.exit_code == 0 {
                    "succeeded"
                } else {
                    "failed"
                };
                (status, Some(serde_json::to_string(result)?), None)
            }
            Err(_) if shutdown => (
                "interrupted",
                None,
                Some("controller shutting down".to_owned()),
            ),
            Err(error) => ("failed", None, Some(format!("{error:#}"))),
        },
        _ => return Ok(()),
    };
    tx.execute(
        "UPDATE jobs SET status=?1,result=?2,error=?3,finished_ms=?4 WHERE id=?5",
        params![status, result, error, timestamp_ms(now), id],
    )?;
    event(tx, id, status, &json!({"error":error}))
}

impl Database {
    pub(crate) fn open(path: &Path, initial_config: &str) -> Result<Self> {
        let database = Self::open_controller(path, initial_config, None)?;
        // Tests need no power-loss guarantee, and parallel full flushes slow them on macOS.
        #[cfg(test)]
        database.read(|conn| Ok(conn.execute_batch("PRAGMA fullfsync=OFF")?))?;
        Ok(database)
    }

    pub(crate) fn open_for_startup(
        path: &Path,
        initial_config: &str,
        pause: StartupPause,
    ) -> Result<Self> {
        Self::open_controller(path, initial_config, Some(pause))
    }

    fn open_controller(
        path: &Path,
        initial_config: &str,
        pause: Option<StartupPause>,
    ) -> Result<Self> {
        if pause.is_none() {
            if let Some(parent) = path.parent().filter(|path| !path.as_os_str().is_empty()) {
                std::fs::create_dir_all(parent)?;
            }
            use std::os::unix::fs::OpenOptionsExt;
            std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .mode(0o600)
                .open(path)?;
        }
        // A controller exclusively owns its canonical database path.
        let path = path
            .canonicalize()
            .context("locating controller database")?;
        let mut owner_path = path.as_os_str().to_os_string();
        owner_path.push(".owner");
        let owner = slots::lock(Path::new(&owner_path), false)?
            .context("a controller already owns this database")?;
        let mut conn = Connection::open_with_flags(
            &path,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        conn.busy_timeout(OPEN_TIMEOUT)?;
        if let Some(pause) = pause {
            let metadata = path.metadata()?;
            ensure!(
                metadata.dev() == pause.database_device && metadata.ino() == pause.database_inode,
                "controller database file differs from the recorded drain"
            );
            maintenance::check_startup_pause(&conn, pause)?;
        }
        // On macOS a plain fsync leaves a commit in the drive's cache, where a power loss can
        // undo it: a job that had started would look as if it had not, and run twice. This has
        // no effect elsewhere.
        conn.execute_batch(
            "PRAGMA fullfsync=ON; PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON;",
        )?;
        let version: i64 = conn.query_row("PRAGMA user_version", [], |row| row.get(0))?;
        ensure!(version <= 3, "database uses a newer schema version");
        // One transaction: a commit costs milliseconds, and the schema has dozens of statements.
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(schema::SCHEMA)?;
        tx.execute_batch(pull::SCHEMA)?;
        pull::migrate(&tx)?;
        tx.execute_batch(submission::SCHEMA)?;
        tx.execute_batch(engine_faults::SCHEMA)?;
        tx.execute_batch(super::fleet_runtime::SCHEMA)?;
        tx.execute_batch(super::fleet_replacement::SCHEMA)?;
        if version == 0 {
            tx.pragma_update(None, "user_version", 1)?;
        }
        let previous: Option<String> = tx
            .query_row("SELECT toml FROM config WHERE id=1", [], |row| row.get(0))
            .optional()?;
        Config::parse(previous.as_deref().unwrap_or(initial_config))?;
        tx.execute(
            "INSERT OR IGNORE INTO config(id,version,toml) VALUES (1,1,?1)",
            [initial_config],
        )?;
        tx.execute("INSERT OR IGNORE INTO config_history(version,toml,created_ms) SELECT version,toml,?1 FROM config WHERE id=1", [timestamp_ms(now_ms())])?;
        pull::restart(&tx, now_ms(), since_boot_ms()?)?;
        restart::recover(&tx)?;
        // The prior process ran every other job itself, so those executions are
        // abandoned and their status is uncertain: a trigger makes a paused
        // worker under runtime rollout require a drain verification.
        tx.execute_batch(&format!(
            "DELETE FROM leases WHERE job_id IS NULL OR job_id NOT IN ({});
             DELETE FROM gates;",
            pull::LEASED
        ))?;
        tx.commit()?;
        conn.busy_timeout(BUSY_TIMEOUT)?;
        Ok(Self(Arc::new(Inner {
            connection: Mutex::new(conn),
            unreleased: Mutex::default(),
            lock: lockout::Lock::default(),
            unsaved: Mutex::default(),
            last_output: Mutex::default(),
            _owner: owner,
            path,
            notify: Notify::new(),
        })))
    }

    pub(crate) fn internal_paths(&self) -> Vec<PathBuf> {
        ["", ".owner", "-wal", "-shm", "-journal"]
            .into_iter()
            .map(|suffix| {
                let mut path = self.0.path.as_os_str().to_os_string();
                path.push(suffix);
                PathBuf::from(path)
            })
            .collect()
    }

    pub(crate) fn read<T>(&self, f: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        let conn = self
            .0
            .connection
            .lock()
            .map_err(|_| anyhow::anyhow!("database lock poisoned"))?;
        f(&conn)
    }

    /// Every write goes through here. An error for which [`is_locked`] holds means that `f` was
    /// not called, so the write can be repeated.
    pub(crate) fn transaction<T>(
        &self,
        f: impl FnOnce(&Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        self.read(|conn| {
            let tx = self.0.lock.state()?.begin(conn)?;
            let mut unsaved = self.unsaved()?;
            unsaved.save(&tx)?;
            let value = f(&tx)?;
            tx.commit()?;
            unsaved.clear();
            Ok(value)
        })
    }

    fn unsaved(&self) -> Result<MutexGuard<'_, pull::Unsaved>> {
        self.0
            .unsaved
            .lock()
            .map_err(|_| anyhow::anyhow!("unsaved lease renewals lock poisoned"))
    }

    pub(super) fn unreleased(&self) -> Result<MutexGuard<'_, Unreleased>> {
        self.0
            .unreleased
            .lock()
            .map_err(|_| anyhow::anyhow!("unreleased slots lock poisoned"))
    }

    pub(crate) fn notify(&self) -> &Notify {
        &self.0.notify
    }

    pub(crate) fn max_in_flight(&self) -> Result<Option<NonZeroUsize>> {
        let value: Option<Vec<u8>> = self.read(|conn| {
            Ok(conn
                .query_row(
                    "SELECT value FROM controller_state WHERE key=?1",
                    [MAX_IN_FLIGHT_KEY],
                    |row| row.get(0),
                )
                .optional()?)
        })?;
        value
            .map(|value| {
                serde_json::from_slice(&value).context("reading saved controller capacity")
            })
            .transpose()
    }

    pub(crate) fn set_max_in_flight(&self, limit: NonZeroUsize) -> Result<()> {
        self.transaction(|tx| {
            tx.execute(
                "INSERT INTO controller_state(key,value) VALUES(?1,?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                params![MAX_IN_FLIGHT_KEY, serde_json::to_vec(&limit)?],
            )?;
            Ok(())
        })
    }

    pub(crate) fn config(&self) -> Result<ControllerConfig> {
        self.read(|conn| {
            Ok(
                conn.query_row("SELECT version,toml FROM config WHERE id=1", [], |row| {
                    Ok(ControllerConfig {
                        version: row.get(0)?,
                        toml: row.get(1)?,
                    })
                })?,
            )
        })
    }

    pub(crate) fn replace_config(
        &self,
        expected: i64,
        contents: &str,
    ) -> Result<Option<ControllerConfig>> {
        self.transaction(|tx| {
            let busy: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM jobs WHERE status IN ('queued','scheduling','running','cancelling'))",[],|row|row.get(0))?;
            if busy { return Ok(None); }
            if !super::fleet_runtime::preserves_enrolled_groups(tx, contents)? {
                return Ok(None);
            }
            let count = tx.execute(
                "UPDATE config SET version=version+1,toml=?1 WHERE id=1 AND version=?2", params![contents, expected],
            )?;
            if count != 1 { return Ok(None); }
            tx.execute("INSERT INTO config_history(version,toml,created_ms) SELECT version,toml,?1 FROM config WHERE id=1", [timestamp_ms(now_ms())])?;
            tx.execute("DELETE FROM controller_state WHERE key='aws-inventory.json'", [])?;
            Ok(Some(ControllerConfig { version: expected + 1, toml: contents.into() }))
        })
    }

    pub(crate) fn list(&self, before: Option<i64>, limit: u32) -> Result<Vec<JobView>> {
        self.read(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {JOB_FIELDS} FROM jobs WHERE id<?1 ORDER BY id DESC LIMIT ?2"
            ))?;
            Ok(stmt
                .query_map(params![before.unwrap_or(i64::MAX), limit], job_row)?
                .collect::<rusqlite::Result<_>>()?)
        })
    }

    pub(crate) fn job(&self, id: i64) -> Result<Option<JobView>> {
        self.read(|conn| {
            Ok(conn
                .query_row(
                    &format!("SELECT {JOB_FIELDS} FROM jobs WHERE id=?1"),
                    [id],
                    job_row,
                )
                .optional()?)
        })
    }

    pub(crate) fn result(&self, id: i64) -> Result<Option<StorageResult>> {
        self.read(|conn| {
            let result: Option<String> = conn
                .query_row("SELECT result FROM jobs WHERE id=?1", [id], |row| {
                    row.get(0)
                })
                .optional()?
                .flatten();
            result
                .map(|result| serde_json::from_str(&result).map_err(Into::into))
                .transpose()
        })
    }

    #[cfg(test)]
    pub(crate) fn claim(&self) -> Result<Option<Claimed>> {
        self.claim_limited(usize::MAX)
    }

    /// Claims the oldest queued push job of a kind that `limit` leaves room for. A job whose
    /// stored spec or request no longer parses is failed inside the same transaction and skipped,
    /// so one bad row never stops the scheduler and never sits in `scheduling`.
    pub(crate) fn claim_limited(&self, limit: usize) -> Result<Option<Claimed>> {
        let (claimed, changed) = self.transaction(|tx| {
            let Some(full) = in_flight::full_kinds(tx, limit)? else {
                return Ok((None, false));
            };
            let select = format!(
                "SELECT id,spec,request,{credit} FROM jobs WHERE status='queued'
                 AND NOT EXISTS (SELECT 1 FROM pull_jobs WHERE job_id=jobs.id)
                 AND {kind} NOT IN (SELECT value FROM json_each(?2)) ORDER BY id LIMIT 1",
                credit = maintenance::QUEUE_CREDIT,
                kind = in_flight::KIND,
            );
            let mut changed = false;
            loop {
                let row: Option<(i64, String, String, i64)> = tx
                    .query_row(
                        &select,
                        params![timestamp_ms(now_ms()), full],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                    )
                    .optional()?;
                let Some((id, spec, request, paused_queue_ms)) = row else {
                    return Ok((None, changed));
                };
                tx.execute("UPDATE jobs SET status='scheduling' WHERE id=?1", [id])?;
                changed = true;
                let parsed = serde_json::from_str(&spec)
                    .map_err(|error| ("spec", error))
                    .and_then(|job| {
                        let request = serde_json::from_str(&request)
                            .map_err(|error| ("request", error))?;
                        Ok((job, request))
                    });
                match parsed {
                    Ok((job, request)) => {
                        let paused_queue_ms = u64::try_from(paused_queue_ms)?;
                        event(tx, id, "scheduling", &json!({}))?;
                        return Ok((Some(Claimed { id, job, request, paused_queue_ms }), changed));
                    }
                    Err((part, error)) => finish_in(
                        tx,
                        id,
                        &Err(anyhow::anyhow!(
                            "this job was stored by another Buildpool version and its stored {part} no longer parses ({error}); submit it again"
                        )),
                        false,
                        now_ms(),
                    )?,
                }
            }
        })?;
        if changed {
            self.notify().notify_waiters();
        }
        Ok(claimed)
    }

    pub(crate) fn waiting(&self, id: i64) -> Result<()> {
        let changed = self.transaction(|tx| {
            let status: String =
                tx.query_row("SELECT status FROM jobs WHERE id=?1", [id], |row| {
                    row.get(0)
                })?;
            match status.as_str() {
                "scheduling" => Ok(false),
                "running" => {
                    tx.execute(
                        "UPDATE jobs SET status='scheduling',worker=NULL,slot=NULL WHERE id=?1",
                        [id],
                    )?;
                    event(tx, id, "scheduling", &json!({"reason": "retry"}))?;
                    Ok(true)
                }
                _ => bail!("job is no longer eligible to run"),
            }
        })?;
        if changed {
            self.notify().notify_waiters();
        }
        Ok(())
    }

    pub(crate) fn running(&self, id: i64, worker: &str, slot: u16) -> Result<()> {
        self.transaction(|tx| {
            let row = tx.execute("UPDATE jobs SET status='running',worker=?1,slot=?2,started_ms=COALESCE(started_ms,?3) WHERE id=?4 AND status='scheduling'",
                params![worker,slot,timestamp_ms(now_ms()),id])?;
            ensure!(row == 1, "job is no longer eligible to run");
            let lease = tx.execute("UPDATE leases SET job_id=?1 WHERE worker=?2 AND slot=?3 AND job_id IS NULL",
                params![id, worker, slot])?;
            ensure!(lease == 1, "the worker slot lease was lost");
            event(tx, id, "running", &json!({"worker":worker,"slot":slot}))
        })?;
        self.notify().notify_waiters();
        Ok(())
    }

    pub(crate) fn finish(
        &self,
        id: i64,
        result: &Result<StorageResult>,
        shutdown: bool,
    ) -> Result<()> {
        self.save_last_output(id)?;
        self.transaction(|tx| finish_in(tx, id, result, shutdown, now_ms()))?;
        self.notify().notify_waiters();
        Ok(())
    }

    /// Expire Spot jobs even when the runner has no room to claim them.
    pub(crate) fn expire_queued_spot(&self, now: u64) -> Result<()> {
        let changed = self.transaction(|tx| {
            if maintenance::admission_paused(tx)? {
                return Ok(false);
            }
            let mut stmt = tx.prepare(&format!(
                "SELECT id, request FROM
                 (SELECT {JOB_FIELDS}, request, {credit} AS paused_queue_ms
                  FROM jobs WHERE status='queued')
                 WHERE CASE WHEN json_valid(request) THEN
                     json_extract(request, '$.spot') = 1 AND queue_budget_ms > 0 AND
                     max(0, ?1 - submitted_ms - paused_queue_ms) >= queue_budget_ms
                 ELSE 0 END",
                credit = maintenance::QUEUE_CREDIT,
            ))?;
            let rows = stmt.query_map([timestamp_ms(now)], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
            })?;
            let rows = rows.collect::<rusqlite::Result<Vec<_>>>()?;
            let mut changed = false;
            for (id, request) in &rows {
                let Ok(request) = serde_json::from_str::<Request>(request) else {
                    continue;
                };
                let queue_ms = now.saturating_sub(request.submitted_ms);
                record_in(
                    tx,
                    *id,
                    &Attempt {
                        job: id.to_string(),
                        attempt: 1,
                        submitted_ms: request.submitted_ms,
                        finished_ms: now,
                        platform: request.platform,
                        worker: None,
                        provider: None,
                        market: None,
                        outcome: Outcome::QueueDeadline,
                        timing: Timing {
                            queue_ms,
                            total_ms: queue_ms,
                            ..Timing::default()
                        },
                    },
                )?;
                finish_in(
                    tx,
                    *id,
                    &Err(anyhow::anyhow!("job exceeded its queue deadline")),
                    false,
                    now,
                )?;
                changed = true;
            }
            Ok(changed)
        })?;
        if changed {
            self.notify().notify_waiters();
        }
        Ok(())
    }

    /// The requests of queued and scheduling jobs that need AWS. A row whose stored request
    /// no longer parses is skipped: `claim` fails it, so it must not break this call.
    pub(crate) fn pending(&self) -> Result<Vec<Request>> {
        self.read(|conn| {
            let mut stmt = conn.prepare(
                "SELECT request FROM jobs
                 WHERE (status='scheduling' OR (status='queued' AND NOT ?1))
                 AND NOT EXISTS (SELECT 1 FROM pull_jobs WHERE job_id=jobs.id) ORDER BY id",
            )?;
            let paused = maintenance::admission_paused(conn)?;
            let rows = stmt.query_map([paused], |row| row.get::<_, String>(0))?;
            let mut requests = Vec::new();
            for row in rows {
                if let Ok(request) = serde_json::from_str::<Request>(&row?)
                    && request.needs_aws()
                {
                    requests.push(request);
                }
            }
            requests.extend(pull::pending_remote(conn, paused, now_ms())?);
            Ok(requests)
        })
    }

    pub(crate) fn record(&self, id: i64, attempt: &Attempt) -> Result<()> {
        self.save_last_output(id)?;
        self.transaction(|tx| record_in(tx, id, attempt))?;
        self.notify().notify_waiters();
        Ok(())
    }

    pub(crate) fn attempts(&self, id: i64) -> Result<Vec<Attempt>> {
        self.read(|conn| attempts_for(conn, id))
    }

    pub(crate) fn timings(&self, id: i64) -> Result<Option<JobTimings>> {
        self.read(|conn| {
            let Some((job, claimed_ms)) = conn
                .query_row(
                    &format!(
                        "SELECT {JOB_FIELDS}, (SELECT at_ms FROM events \
                        WHERE job_id=?1 AND kind='scheduling' AND id > COALESCE( \
                            (SELECT max(id) FROM events WHERE job_id=?1 AND kind='queued'), 0) \
                        ORDER BY id LIMIT 1) AS claimed_ms \
                        FROM jobs WHERE id=?1"
                    ),
                    [id],
                    |row| Ok((job_row(row)?, row.get::<_, Option<i64>>("claimed_ms")?)),
                )
                .optional()?
            else {
                return Ok(None);
            };
            let observed_ms = timestamp_ms(now_ms());
            let end_ms = job.finished_ms.unwrap_or(observed_ms);
            let before_start_ms = job.started_ms.unwrap_or(end_ms);
            let attempts = attempts_for(conn, id)?;
            let queue_end_ms = claimed_ms.or_else(|| {
                let expired_in_queue = matches!(attempts.as_slice(), [attempt]
                    if attempt.outcome == Outcome::QueueDeadline);
                (job.started_ms.is_none()
                    && (attempts.is_empty() || expired_in_queue)
                    && matches!(job.status.as_str(), "queued" | "cancelled" | "failed"))
                .then_some(end_ms)
            });
            Ok(Some(JobTimings {
                elapsed_ms: duration_ms(job.submitted_ms, end_ms),
                first_start_wait_ms: job
                    .started_ms
                    .and_then(|started| duration_ms(job.submitted_ms, started)),
                controller_queue_ms: queue_end_ms
                    .filter(|end| *end <= before_start_ms)
                    .and_then(|end| duration_ms(job.submitted_ms, end)),
                admission_ms: claimed_ms
                    .filter(|claimed| *claimed >= job.submitted_ms)
                    .and_then(|claimed| duration_ms(claimed, before_start_ms)),
                after_first_start_ms: job
                    .started_ms
                    .and_then(|started| duration_ms(started, end_ms)),
                job,
                observed_ms,
                attempts: attempts.into_iter().map(Into::into).collect(),
            }))
        })
    }

    pub(crate) fn history(&self, since_ms: u64) -> Result<Vec<Attempt>> {
        self.read(|conn| {
            let mut stmt = conn.prepare("SELECT record FROM attempts WHERE finished_ms>=?1 ORDER BY finished_ms,job_id,number")?;
            let rows = stmt.query_map([timestamp_ms(since_ms)], |row| row.get::<_,String>(0))?;
            rows.map(|row| Ok(serde_json::from_str(&row?)?)).collect()
        })
    }

    pub(crate) fn changes(&self, job: i64, after: i64) -> Result<Vec<JobEvent>> {
        self.read(|conn| {
            let mut stmt = conn.prepare("SELECT id,at_ms,kind,data FROM events WHERE job_id=?1 AND id>?2 ORDER BY id LIMIT 32")?;
            let rows = stmt.query_map([job,after], |row| {
                Ok((row.get::<_,i64>(0)?,row.get::<_,i64>(1)?,row.get::<_,String>(2)?,row.get::<_,String>(3)?))
            })?;
            rows.map(|row| {
                let (id,at_ms,kind,data) = row?;
                Ok(JobEvent { id, at_ms, kind, data: serde_json::from_str(&data)? })
            }).collect()
        })
    }
}

#[cfg(test)]
mod tests;
