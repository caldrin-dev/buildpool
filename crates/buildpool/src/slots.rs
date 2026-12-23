use crate::{
    Worker,
    aws::{Group, Member},
    controller::{Database, Replacement, Retirement, RetirementAttempt},
    fleet::FleetMembership,
    queue::Request,
};
use anyhow::{Context, Result};
use serde::{Serialize, de::DeserializeOwned};
use std::{
    fs::{File, OpenOptions, TryLockError},
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime},
};

pub struct Slot {
    pub worker: Worker,
    pub number: u16,
    _lease: Lease,
}

/// An advisory file lock that ends when this value is dropped.
///
/// The lock belongs to the open file description, which a child process shares
/// from fork until exec. Closing our descriptor is therefore not enough: a
/// child started by another thread would keep the lock a little longer.
pub(crate) struct FileLock(File);

impl FileLock {
    /// Locks an open file exclusively, without waiting.
    pub(crate) fn acquire(file: File) -> Result<Self, TryLockError> {
        file.try_lock()?;
        Ok(Self(file))
    }

    /// Locks an open file exclusively, waiting for the current holder.
    pub(crate) fn wait(file: File) -> std::io::Result<Self> {
        file.lock()?;
        Ok(Self(file))
    }
}

impl Drop for FileLock {
    fn drop(&mut self) {
        if let Err(error) = self.0.unlock() {
            crate::log_line!("buildpool: releasing file lock failed: {error}");
        }
    }
}

#[cfg(test)]
impl FileLock {
    /// The descriptor a child process holds between fork and exec.
    pub(crate) fn inherited_by_child(&self) -> File {
        self.0.try_clone().unwrap()
    }
}

/// Held until the executor and receipt handler have both released ownership.
pub(crate) struct LocalLocks {
    _slot: FileLock,
    _gate: FileLock,
}

impl Slot {
    pub(crate) fn remote(worker: Worker, number: u16) -> Self {
        Self {
            worker,
            number,
            _lease: Lease::Remote,
        }
    }

    pub(crate) fn hold_until_receipt(&self) -> Result<Arc<LocalLocks>> {
        let Lease::Files { locks, .. } = &self._lease else {
            anyhow::bail!("local slot state required")
        };
        Ok(locks.clone())
    }
}

enum Lease {
    /// An AWS slot the controller leased to a pull agent. The controller releases it.
    Remote,
    Files {
        locks: Arc<LocalLocks>,
        activity: PathBuf,
    },
    Sqlite {
        database: Database,
        worker: String,
        number: u16,
    },
}

impl Drop for Lease {
    fn drop(&mut self) {
        let result = match self {
            Self::Remote => Ok(()),
            Self::Files { activity, .. } => touch(activity),
            Self::Sqlite {
                database,
                worker,
                number,
            } => database.release_slot(worker, *number),
        };
        if let Err(error) = result {
            crate::log_line!("buildpool: could not release worker slot state: {error:#}");
        }
    }
}

pub(crate) enum Exclusive {
    File { _guard: FileLock },
    Sqlite { database: Database, name: String },
}

impl Drop for Exclusive {
    fn drop(&mut self) {
        if let Self::Sqlite { database, name } = self
            && let Err(error) = database.release_gate(name)
        {
            crate::log_line!("buildpool: could not release controller gate: {error:#}");
        }
    }
}

#[derive(Clone)]
pub(crate) enum Slots {
    Files(PathBuf),
    Sqlite(Database),
}

impl Slots {
    pub(crate) fn open(directory: &Path) -> Result<Self> {
        std::fs::create_dir_all(directory)
            .with_context(|| format!("creating slot state directory {}", directory.display()))?;
        Ok(Self::Files(directory.canonicalize()?))
    }

    /// Does `work`, again for as long as another process has the controller database locked.
    pub(crate) async fn patiently<T>(&self, mut work: impl FnMut() -> Result<T>) -> Result<T> {
        match self {
            Self::Files(_) => work(),
            Self::Sqlite(database) => database.patiently(work).await,
        }
    }

    /// Does `work`, again during the first seconds in which another process has the controller
    /// database locked. Blocks the thread, so this is not for the scheduler's.
    pub(crate) fn briefly<T>(&self, mut work: impl FnMut() -> Result<T>) -> Result<T> {
        match self {
            Self::Files(_) => work(),
            Self::Sqlite(database) => database.briefly(work),
        }
    }

    /// Whether another process has the controller database locked.
    pub(crate) fn locked_out(&self) -> bool {
        match self {
            Self::Files(_) => false,
            Self::Sqlite(database) => database.locked_out(),
        }
    }

    pub(crate) fn exclusive(&self, name: &str) -> Result<Option<Exclusive>> {
        match self {
            Self::Files(dir) => Ok(lock(&dir.join(format!("{name}.gate")), false)?
                .map(|guard| Exclusive::File { _guard: guard })),
            Self::Sqlite(database) => Ok(database.gate(name)?.then(|| Exclusive::Sqlite {
                database: database.clone(),
                name: name.into(),
            })),
        }
    }

    pub(crate) fn worker_maintenance_paused(&self, name: &str) -> Result<bool> {
        match self {
            Self::Files(_) => Ok(false),
            Self::Sqlite(database) => database.worker_maintenance_paused(name),
        }
    }

    pub(crate) fn worker_flags(&self, name: &str) -> Result<(bool, bool)> {
        match self {
            Self::Files(dir) => Ok((
                dir.join(format!("{name}.draining")).is_file(),
                dir.join(format!("{name}.retiring")).is_file(),
            )),
            Self::Sqlite(database) => database.worker_flags(name),
        }
    }

    /// The worker is interrupted or lost. Pull leases on it fail their next renewal.
    pub(crate) fn mark_draining(&self, name: &str) -> Result<()> {
        match self {
            Self::Files(dir) => touch(&dir.join(format!("{name}.draining"))),
            Self::Sqlite(database) => {
                database.set_draining(name, false)?;
                database.fence_remote_pull(name)
            }
        }
    }

    pub(crate) fn mark_retiring(&self, name: &str) -> Result<()> {
        match self {
            Self::Files(dir) => {
                self.mark_draining(name)?;
                touch(&dir.join(format!("{name}.retiring")))
            }
            Self::Sqlite(database) => database.set_draining(name, true),
        }
    }

    pub(crate) fn clear_draining(&self, name: &str) -> Result<()> {
        match self {
            Self::Files(dir) => {
                for flag in ["retiring", "draining"] {
                    match std::fs::remove_file(dir.join(format!("{name}.{flag}"))) {
                        Ok(()) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => return Err(error.into()),
                    }
                }
                Ok(())
            }
            Self::Sqlite(database) => database.clear_draining(name),
        }
    }

    pub(crate) fn reset_idle(&self, name: &str) -> Result<()> {
        match self {
            Self::Files(dir) => touch(&dir.join(format!("{name}.activity"))),
            Self::Sqlite(database) => database.touch(name),
        }
    }

    pub(crate) fn idle_for(&self, name: &str) -> Result<Duration> {
        match self {
            Self::Files(dir) => {
                let file = open(&dir.join(format!("{name}.activity")))?;
                Ok(file.metadata()?.modified()?.elapsed().unwrap_or_default())
            }
            Self::Sqlite(database) => Ok(Duration::from_millis(database.idle_ms(name)?)),
        }
    }

    pub(crate) fn occupied(&self, worker: &Worker) -> Result<u32> {
        match self {
            Self::Files(dir) => {
                let mut busy = 0;
                for num in 1..=worker.slots.get() {
                    if lock(&slot_path(dir, worker, num), false)?.is_none() {
                        busy += 1;
                    }
                }
                Ok(busy)
            }
            Self::Sqlite(database) => database.occupied(&worker.name, worker.slots.get()),
        }
    }

    #[cfg(test)]
    pub(crate) fn try_acquire(&self, worker: &Worker) -> Result<Option<Slot>> {
        self.try_acquire_excluding(worker, &[])
    }

    #[cfg(test)]
    pub(crate) fn try_acquire_excluding(
        &self,
        worker: &Worker,
        excluded: &[u16],
    ) -> Result<Option<Slot>> {
        self.try_acquire_for_worker(worker, excluded, None)
    }

    pub(crate) fn try_acquire_for_worker(
        &self,
        worker: &Worker,
        excluded: &[u16],
        fleet: Option<&FleetMembership>,
    ) -> Result<Option<Slot>> {
        self.acquire_range(worker, excluded, fleet, 1..=worker.slots.get())
    }

    pub(crate) fn quarantine_path(&self, worker: &Worker, number: u16) -> Result<PathBuf> {
        let Slots::Files(dir) = self else {
            anyhow::bail!("local slot state required")
        };
        Ok(dir.join(format!("{}.{}.unclean", worker.name, number)))
    }

    pub(crate) fn try_acquire_number(&self, worker: &Worker, number: u16) -> Result<Option<Slot>> {
        anyhow::ensure!((1..=worker.slots.get()).contains(&number), "invalid slot");
        self.acquire_range(worker, &[], None, number..=number)
    }

    fn acquire_range(
        &self,
        worker: &Worker,
        excluded: &[u16],
        fleet: Option<&FleetMembership>,
        range: std::ops::RangeInclusive<u16>,
    ) -> Result<Option<Slot>> {
        match self {
            Self::Files(dir) => {
                let Some(gate) = lock(&dir.join(format!("{}.gate", worker.name)), true)? else {
                    return Ok(None);
                };
                if self.worker_flags(&worker.name)?.0 {
                    return Ok(None);
                }
                for number in range {
                    if excluded.contains(&number) {
                        continue;
                    }
                    if let Some(slot) = lock(&slot_path(dir, worker, number), false)? {
                        if self.quarantine_path(worker, number)?.try_exists()? {
                            continue;
                        }
                        let activity = dir.join(format!("{}.activity", worker.name));
                        touch(&activity)?;
                        // A notice can mark draining while other leases hold
                        // the shared gate. Recheck at the point of admission.
                        if self.worker_flags(&worker.name)?.0 {
                            return Ok(None);
                        }
                        return Ok(Some(Slot {
                            worker: worker.clone(),
                            number,
                            _lease: Lease::Files {
                                locks: Arc::new(LocalLocks {
                                    _slot: slot,
                                    _gate: gate,
                                }),
                                activity,
                            },
                        }));
                    }
                }
                Ok(None)
            }
            Self::Sqlite(database) => {
                let number = if let Some(fleet) = fleet {
                    database.lease_for_worker(
                        &worker.name,
                        worker.slots.get(),
                        excluded,
                        Some(fleet),
                    )?
                } else {
                    database.lease(&worker.name, worker.slots.get(), excluded)?
                };
                Ok(number.map(|number| Slot {
                    worker: worker.clone(),
                    number,
                    _lease: Lease::Sqlite {
                        database: database.clone(),
                        worker: worker.name.clone(),
                        number,
                    },
                }))
            }
        }
    }

    pub(crate) fn observe_fleet_members(&self, group: &str, members: &[Member]) -> Result<()> {
        match self {
            Self::Files(_) => Ok(()),
            Self::Sqlite(database) => database.observe_fleet_members(group, members),
        }
    }

    pub(crate) fn fleet_runtime_ready(
        &self,
        worker: &str,
        fleet: Option<&FleetMembership>,
    ) -> Result<bool> {
        match self {
            Self::Files(_) => Ok(true),
            Self::Sqlite(database) => database.fleet_runtime_ready(worker, fleet),
        }
    }

    pub(crate) fn fleet_replacement(&self, group: &str, actual: &Group) -> Result<Replacement> {
        match self {
            Self::Files(_) => Ok(Replacement::default()),
            Self::Sqlite(database) => database.fleet_replacement(group, actual),
        }
    }

    pub(crate) fn start_replacement_request(
        &self,
        group: &str,
        actual: &Group,
        intent: &Retirement,
        now: i64,
    ) -> Result<Option<RetirementAttempt>> {
        match self {
            Self::Files(_) => Ok(None),
            Self::Sqlite(database) => {
                database.start_replacement_request(group, actual, intent, now)
            }
        }
    }

    pub(crate) fn reject_replacement_request(
        &self,
        group: &str,
        intent: &Retirement,
        attempt: RetirementAttempt,
    ) -> Result<()> {
        match self {
            Self::Files(_) => Ok(()),
            Self::Sqlite(database) => database.reject_replacement_request(group, intent, attempt),
        }
    }

    pub(crate) fn pending(&self) -> Result<Vec<Request>> {
        match self {
            Self::Files(dir) => crate::queue::pending(dir),
            Self::Sqlite(database) => database.pending(),
        }
    }

    pub(crate) fn state<T: DeserializeOwned>(&self, name: &str) -> Result<Option<T>> {
        let bytes = match self {
            Self::Files(dir) => match std::fs::read(dir.join(name)) {
                Ok(bytes) => Some(bytes),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                Err(error) => return Err(error.into()),
            },
            Self::Sqlite(database) => database.state(name)?,
        };
        bytes
            .map(|bytes| serde_json::from_slice(&bytes).map_err(Into::into))
            .transpose()
    }

    pub(crate) fn save_state(&self, name: &str, value: &impl Serialize) -> Result<()> {
        match self {
            Self::Files(dir) => {
                let mut file = tempfile::NamedTempFile::new_in(dir)?;
                serde_json::to_writer(file.as_file_mut(), value)?;
                file.persist(dir.join(name))?;
                Ok(())
            }
            Self::Sqlite(database) => database.save_state(name, &serde_json::to_vec(value)?),
        }
    }
}

fn slot_path(dir: &Path, worker: &Worker, number: u16) -> PathBuf {
    dir.join(format!("{}-{number}.lock", worker.name))
}

pub(crate) fn open(path: &Path) -> Result<File> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)
        .with_context(|| format!("opening {}", path.display()))
}

pub(crate) fn lock(path: &Path, shared: bool) -> Result<Option<FileLock>> {
    let file = open(path)?;
    match if shared {
        file.try_lock_shared()
    } else {
        file.try_lock()
    } {
        Ok(()) => Ok(Some(FileLock(file))),
        Err(TryLockError::WouldBlock) => Ok(None),
        Err(TryLockError::Error(error)) => {
            Err(error).with_context(|| format!("locking {}", path.display()))
        }
    }
}

fn touch(path: &Path) -> Result<()> {
    open(path)?.set_modified(SystemTime::now())?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Provider;

    #[test]
    fn independent_pool_handles_cannot_claim_the_same_slot() {
        let directory = tempfile::tempdir().unwrap();
        let first_pool = Slots::open(directory.path()).unwrap();
        let second_pool = Slots::open(directory.path()).unwrap();
        let worker = Worker {
            name: "aws-1".into(),
            provider: Provider::Aws,
            platform: "linux/amd64".into(),
            slots: 2.try_into().unwrap(),
            engine: Some("tcp://127.0.0.1:1234".into()),
        };
        let first = first_pool.try_acquire(&worker).unwrap().unwrap();
        let second = second_pool.try_acquire(&worker).unwrap().unwrap();
        assert_eq!(first.number, 1);
        assert_eq!(second.number, 2);
        assert!(first_pool.try_acquire(&worker).unwrap().is_none());
        assert!(first_pool.exclusive(&worker.name).unwrap().is_none());
        // bp-0jo.3: fork inherits these descriptions until exec. An unrelated
        // child must not delay slot reuse after the last intentional holder.
        let receipt = first.hold_until_receipt().unwrap();
        let _inherited_slot = receipt._slot.inherited_by_child();
        let _inherited_gate = receipt._gate.inherited_by_child();
        drop(first);
        assert!(second_pool.try_acquire(&worker).unwrap().is_none());
        drop(receipt);
        assert_eq!(second_pool.try_acquire(&worker).unwrap().unwrap().number, 1);
        drop(second);
        let gate = first_pool.exclusive(&worker.name).unwrap().unwrap();
        // bp-cjn: the same holds for the gate that maintenance takes.
        let Exclusive::File { _guard: guard } = &gate else {
            panic!("a file pool returned a database gate");
        };
        let _inherited_exclusive = guard.inherited_by_child();
        first_pool.mark_retiring(&worker.name).unwrap();
        drop(gate);
        assert!(second_pool.try_acquire(&worker).unwrap().is_none());
        first_pool.clear_draining(&worker.name).unwrap();
        assert!(second_pool.try_acquire(&worker).unwrap().is_some());
    }

    #[test]
    fn sqlite_slot_and_drain_gates_are_mutually_exclusive() {
        let dir = tempfile::tempdir().unwrap();
        let config = "default_platform = \"linux/amd64\"\n[[workers]]\nname = \"engine\"\nprovider = \"mac\"\nplatform = \"linux/amd64\"\nslots = 1";
        let db = Database::open(&dir.path().join("controller.sqlite"), config).unwrap();
        let worker = crate::Config::parse(config).unwrap().workers.remove(0);
        let pool = Slots::Sqlite(db.clone());
        let another = Slots::Sqlite(db);
        let lease = pool.try_acquire(&worker).unwrap().unwrap();
        assert!(another.exclusive(&worker.name).unwrap().is_none());
        assert!(another.try_acquire(&worker).unwrap().is_none());
        drop(lease);
        let gate = another.exclusive(&worker.name).unwrap().unwrap();
        assert!(pool.try_acquire(&worker).unwrap().is_none());
        pool.mark_draining(&worker.name).unwrap();
        drop(gate);
        assert!(another.try_acquire(&worker).unwrap().is_none());
        pool.clear_draining(&worker.name).unwrap();
        assert!(another.try_acquire(&worker).unwrap().is_some());
    }

    #[test]
    fn admission_can_skip_unready_slots_for_one_job() {
        let directory = tempfile::tempdir().unwrap();
        let config = "default_platform = \"linux/amd64\"\n[[workers]]\nname = \"engine\"\nprovider = \"mac\"\nplatform = \"linux/amd64\"\nslots = 2";
        let worker = crate::Config::parse(config).unwrap().workers.remove(0);
        let database = Database::open(&directory.path().join("controller.sqlite"), config).unwrap();
        for pool in [
            Slots::open(directory.path()).unwrap(),
            Slots::Sqlite(database),
        ] {
            let second = pool.try_acquire_excluding(&worker, &[1]).unwrap().unwrap();
            assert_eq!(second.number, 2);
            assert!(pool.try_acquire_excluding(&worker, &[1]).unwrap().is_none());
            assert_eq!(pool.try_acquire(&worker).unwrap().unwrap().number, 1);
            drop(second);
            assert!(
                pool.try_acquire_excluding(&worker, &[1, 2])
                    .unwrap()
                    .is_none()
            );
        }
    }
}
