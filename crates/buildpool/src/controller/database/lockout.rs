//! What the controller does while another process has its database locked.
//!
//! Every write goes through [`Database::transaction`], which asks for the write lock before it
//! does anything else. A write that is refused there has changed nothing, so it can be repeated.
//! Reads go on during a lock.
use super::Database;
use crate::log::Failures;
use anyhow::{Error, Result};
use rusqlite::{Connection, ErrorCode, Transaction, TransactionBehavior};
use std::{
    fmt,
    sync::{Mutex, MutexGuard},
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;

/// The pause before a refused write is repeated. A try costs nothing during a lockout, see
/// [`Lockout::begin`].
const RETRY: Duration = Duration::from_millis(250);

/// How long after the start of a lockout [`Database::briefly`] still repeats a write.
const BRIEF: Duration = Duration::from_secs(4);

/// Another process has the database locked. The write that failed with this did nothing.
#[derive(Debug)]
pub(crate) struct Locked;

impl fmt::Display for Locked {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("another process has the controller database locked")
    }
}

pub(crate) fn is_locked(error: &Error) -> bool {
    error.is::<Locked>()
}

/// `None` for a write that was refused because the database is locked, for a caller that comes
/// back to it anyway. The database itself logs a lockout.
pub(crate) fn unless_locked<T>(result: Result<T>) -> Result<Option<T>> {
    match result {
        Err(error) if is_locked(&error) => Ok(None),
        result => result.map(Some),
    }
}

/// From the first write that another process kept waiting for too long, to the next one that
/// went through.
pub(super) struct Lockout {
    /// When the lockout began, and how long a write waits for the lock at other times. `None`
    /// outside a lockout.
    current: Option<(Instant, Duration)>,
    log: Failures,
}

impl Default for Lockout {
    fn default() -> Self {
        Self {
            current: None,
            log: Failures::new("buildpool: writing to the controller database", "failed"),
        }
    }
}

impl Lockout {
    /// Takes the write lock. The first write of a lockout waits for it as long as the busy
    /// timeout says. Those after it do not wait, because each one would hold up everything else
    /// that needs the database, reads too.
    pub(super) fn begin<'a>(&mut self, conn: &'a Connection) -> Result<Transaction<'a>> {
        let started = Instant::now();
        // The caller holds the only connection, so no transaction is open.
        let begun = Transaction::new_unchecked(conn, TransactionBehavior::Immediate);
        match begun {
            Err(error) if error.sqlite_error_code() == Some(ErrorCode::DatabaseBusy) => {
                if self.current.is_none() {
                    let patience: u32 =
                        conn.pragma_query_value(None, "busy_timeout", |row| row.get(0))?;
                    conn.busy_timeout(Duration::ZERO)?;
                    self.current = Some((started, Duration::from_millis(patience.into())));
                }
                let refused = Err(Error::from(error).context(Locked));
                self.log.report(&refused);
                refused
            }
            Err(error) => Err(error.into()),
            Ok(tx) => {
                if let Some((_, patience)) = self.current {
                    conn.busy_timeout(patience)?;
                    self.current = None;
                }
                self.log.report(&anyhow::Ok(()));
                Ok(tx)
            }
        }
    }

    fn is_brief(&self) -> bool {
        self.current
            .is_none_or(|(since, _)| since.elapsed() < BRIEF)
    }
}

/// The lockout of one database, and whether its controller still waits for the end of it.
#[derive(Default)]
pub(super) struct Lock {
    /// Always locked after the connection.
    state: Mutex<Lockout>,
    hurry: CancellationToken,
}

impl Lock {
    pub(super) fn state(&self) -> Result<MutexGuard<'_, Lockout>> {
        self.state
            .lock()
            .map_err(|_| anyhow::anyhow!("database lockout state poisoned"))
    }
}

impl Database {
    /// Does `write`, and repeats it for as long as another process has the database locked.
    ///
    /// There is no time limit. Jobs that run go on meanwhile and lose nothing by the wait, a
    /// controller that stopped would interrupt them, and its successor could not open the
    /// database either.
    pub(crate) async fn patiently<T>(&self, mut write: impl FnMut() -> Result<T>) -> Result<T> {
        let hurry = &self.0.lock.hurry;
        loop {
            let last = hurry.is_cancelled();
            match write() {
                Err(error) if is_locked(&error) && !last => {}
                result => return result,
            }
            tokio::select! {
                () = tokio::time::sleep(RETRY) => {}
                () = hurry.cancelled() => {}
            }
        }
    }

    /// Does `write`, and repeats it during the first [`BRIEF`] of a lockout.
    ///
    /// This blocks the calling thread, but between two tries it does not hold the database. The
    /// scheduler's thread must not wait like this, because it runs all jobs: use
    /// [`Self::patiently`] there.
    pub(crate) fn briefly<T>(&self, mut write: impl FnMut() -> Result<T>) -> Result<T> {
        let started = Instant::now();
        loop {
            let last = self.0.lock.hurry.is_cancelled() || started.elapsed() >= BRIEF;
            match write() {
                Err(error) if is_locked(&error) && !last && self.0.lock.state()?.is_brief() => {
                    std::thread::sleep(RETRY);
                }
                result => return result,
            }
        }
    }

    /// Whether the last write was refused because another process has the database locked.
    pub(crate) fn locked_out(&self) -> bool {
        self.0
            .lock
            .state()
            .is_ok_and(|lockout| lockout.current.is_some())
    }

    /// From now on [`Self::patiently`] and [`Self::briefly`] try only once, and a write that
    /// waits already is tried only once more, so that a controller can stop during a lockout.
    pub(crate) fn stop_waiting(&self) {
        self.0.lock.hurry.cancel();
    }
}

#[cfg(test)]
mod tests;
