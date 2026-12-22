//! The controller database as async code may use it.
use super::Database;
use anyhow::{Context, Result};
use tokio::{runtime::Handle, sync::Notify};
use tokio_util::task::TaskTracker;

/// Every [`Database`] call waits for a mutex, and then for up to several seconds on another
/// process's SQLite lock, so none may run on a runtime thread. This type owns the
/// controller's handle and lends it out only on a blocking thread.
///
/// Work that has started always finishes. Dropping the caller's future, as Axum does when a
/// client disconnects, discards the answer and not the work. Steps that belong together, such
/// as a state change and its in-memory effect, therefore go in one closure, and any lock that
/// protects them moves into it.
#[derive(Clone)]
pub(crate) struct AsyncDatabase {
    database: Database,
    tasks: TaskTracker,
}

impl AsyncDatabase {
    pub(crate) fn new(database: Database) -> Self {
        Self {
            database,
            tasks: TaskTracker::new(),
        }
    }

    /// Run one unit of database work. A panic in it comes back as an error.
    pub(crate) async fn run<T, E>(
        &self,
        work: impl FnOnce(&Database) -> Result<T, E> + Send + 'static,
    ) -> Result<T, E>
    where
        T: Send + 'static,
        E: From<anyhow::Error> + Send + 'static,
    {
        let database = self.database.clone();
        self.tasks
            .spawn_blocking(move || work(&database))
            .await
            .context("database work did not finish")?
    }

    /// Drive a long-lived future on a blocking thread of its own. The engine calls the database
    /// between its awaits and while dropping leases, so whatever drives it belongs here: a stall
    /// then delays only that future. It outlives a dropped caller, so it needs its own stop signal.
    pub(crate) async fn drive<T, F>(
        &self,
        work: impl FnOnce(Database) -> F + Send + 'static,
    ) -> Result<T>
    where
        T: Send + 'static,
        F: Future<Output = Result<T>>,
    {
        let database = self.database.clone();
        self.tasks
            .spawn_blocking(move || Handle::current().block_on(work(database)))
            .await
            .context("controller background work did not finish")?
    }

    pub(crate) fn notify(&self) -> &Notify {
        self.database.notify()
    }

    /// Wait for all started work, including work whose caller has gone.
    pub(crate) async fn finish(&self) {
        self.tasks.close();
        self.tasks.wait().await;
    }

    /// The handle itself, for tests that arrange or inspect stored state.
    #[cfg(test)]
    pub(crate) fn direct(&self) -> &Database {
        &self.database
    }

    #[cfg(test)]
    pub(crate) fn in_flight(&self) -> usize {
        self.tasks.len()
    }
}

#[cfg(test)]
mod tests;
