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
    time::Duration,
};
use tokio_util::sync::CancellationToken;

/// The pause before a refused write is repeated. A try costs nothing during a lockout, see
/// [`Lockout::begin`].
const RETRY: Duration = Duration::from_millis(250);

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
    /// How long a write waits for the lock at other times. `None` outside a lockout.
    patience: Option<Duration>,
    log: Failures,
}

impl Default for Lockout {
    fn default() -> Self {
        Self {
            patience: None,
            log: Failures::new("buildpool: writing to the controller database", "failed"),
        }
    }
}

impl Lockout {
    /// Takes the write lock. The first write of a lockout waits for it as long as the busy
    /// timeout says. Those after it do not wait, because each one would hold up everything else
    /// that needs the database, reads too.
    pub(super) fn begin<'a>(&mut self, conn: &'a Connection) -> Result<Transaction<'a>> {
        // The caller holds the only connection, so no transaction is open.
        let begun = Transaction::new_unchecked(conn, TransactionBehavior::Immediate);
        match begun {
            Err(error) if error.sqlite_error_code() == Some(ErrorCode::DatabaseBusy) => {
                if self.patience.is_none() {
                    let patience: u32 =
                        conn.pragma_query_value(None, "busy_timeout", |row| row.get(0))?;
                    conn.busy_timeout(Duration::ZERO)?;
                    self.patience = Some(Duration::from_millis(patience.into()));
                }
                let refused = Err(Error::from(error).context(Locked));
                self.log.report(&refused);
                refused
            }
            Err(error) => Err(error.into()),
            Ok(tx) => {
                if let Some(patience) = self.patience {
                    conn.busy_timeout(patience)?;
                    self.patience = None;
                }
                self.log.report(&anyhow::Ok(()));
                Ok(tx)
            }
        }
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

    /// Whether the last write was refused because another process has the database locked.
    pub(crate) fn locked_out(&self) -> bool {
        self.0
            .lock
            .state()
            .is_ok_and(|lockout| lockout.patience.is_some())
    }

    /// From now on [`Self::patiently`] tries only once, and a write that waits already is tried
    /// only once more, so that a controller can stop during a lockout.
    pub(crate) fn stop_waiting(&self) {
        self.0.lock.hurry.cancel();
    }
}

#[cfg(test)]
mod tests;
