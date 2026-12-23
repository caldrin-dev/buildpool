use super::*;
use crate::{
    Config,
    controller::pull::LocalTicket,
    slots::{Exclusive, Slot, Slots},
};
use std::path::{Path, PathBuf};

const CONFIG: &str = r#"default_platform = "linux/amd64"
[[workers]]
name = "engine"
provider = "mac"
platform = "linux/amd64"
slots = 1"#;
const ENGINE: &str = "engine";

struct Scene {
    db: Database,
    pool: Slots,
    path: PathBuf,
    start: Instant,
}

impl Scene {
    fn open(dir: &Path) -> Self {
        let path = dir.join("controller.sqlite");
        let db = Database::open(&path, CONFIG).unwrap();
        // The tests that lock the database need not wait for it.
        db.read(|conn| Ok(conn.busy_timeout(Duration::ZERO)?))
            .unwrap();
        Self {
            pool: Slots::Sqlite(db.clone()),
            db,
            path,
            start: Instant::now(),
        }
    }

    fn slot(&self) -> Option<Slot> {
        let worker = Config::parse(CONFIG).unwrap().workers.remove(0);
        self.pool.try_acquire(&worker).unwrap()
    }

    fn gate(&self) -> Option<Exclusive> {
        self.pool.exclusive(ENGINE).unwrap()
    }

    /// Runs `during` while another process holds the write lock.
    fn locked<T>(&self, during: impl FnOnce() -> T) -> T {
        let other = Connection::open(&self.path).unwrap();
        other.execute_batch("BEGIN IMMEDIATE").unwrap();
        let result = during();
        other.execute_batch("ROLLBACK").unwrap();
        result
    }

    /// Whether a repeat `after` the start was tried, and then whether it succeeded.
    fn repeat(&self, after: Duration) -> Option<bool> {
        self.db
            .repeat_releases(Some(self.start + after))
            .map(|released| released.is_ok())
    }

    fn execute(&self, sql: &str) {
        self.db
            .transaction(|tx| Ok(tx.execute_batch(sql)?))
            .unwrap();
    }
}

#[test]
fn a_slot_whose_release_failed_is_free_after_a_repeat() {
    let dir = tempfile::tempdir().unwrap();
    let scene = Scene::open(dir.path());
    let slot = scene.slot().unwrap();
    assert_eq!(scene.repeat(Duration::ZERO), None);
    scene.locked(|| drop(slot));
    assert!(scene.slot().is_none());
    assert_eq!(scene.db.room(1).unwrap(), 0);

    assert_eq!(scene.repeat(Duration::ZERO), Some(true));
    assert_eq!(scene.db.room(1).unwrap(), 1);
    let _slot = scene.slot().unwrap();
    assert_eq!(scene.repeat(Duration::ZERO), None);
}

#[test]
fn a_gate_whose_release_failed_is_free_after_a_repeat() {
    let dir = tempfile::tempdir().unwrap();
    let scene = Scene::open(dir.path());
    let gate = scene.gate().unwrap();
    scene.locked(|| drop(gate));
    assert!(scene.gate().is_none() && scene.slot().is_none());

    assert_eq!(scene.repeat(Duration::ZERO), Some(true));
    let _gate = scene.gate().unwrap();
    assert_eq!(scene.repeat(Duration::ZERO), None);
}

#[test]
fn a_database_that_stays_locked_is_tried_once_for_all_releases_and_then_after_a_pause() {
    let dir = tempfile::tempdir().unwrap();
    let scene = Scene::open(dir.path());
    let gate = scene.pool.exclusive("other").unwrap().unwrap();
    let slot = scene.slot().unwrap();
    let hour = Duration::from_secs(3600);
    scene.locked(|| {
        drop((slot, gate));
        assert_eq!(scene.repeat(Duration::ZERO), Some(false));
        assert_eq!(scene.repeat(Duration::from_millis(249)), None);
        assert_eq!(scene.repeat(hour), Some(false));
    });
    // The second pause is twice as long.
    assert_eq!(scene.repeat(hour + Duration::from_millis(499)), None);
    assert_eq!(scene.repeat(hour * 2), Some(true));
    assert!(scene.slot().is_some());
    assert!(scene.pool.exclusive("other").unwrap().is_some());
}

#[test]
fn a_stopping_controller_repeats_a_release_without_the_pause() {
    let dir = tempfile::tempdir().unwrap();
    let scene = Scene::open(dir.path());
    let slot = scene.slot().unwrap();
    scene.locked(|| {
        drop(slot);
        assert_eq!(scene.repeat(Duration::ZERO), Some(false));
    });
    assert_eq!(scene.repeat(Duration::ZERO), None);
    scene.db.repeat_releases(None).unwrap().unwrap();
    assert!(scene.slot().is_some());
}

/// SQLite is not known to report an error for a release that it committed. If it ever does,
/// two jobs must still not get the same slot.
#[test]
fn a_repeat_does_not_free_what_the_controller_took_since() {
    let dir = tempfile::tempdir().unwrap();
    let scene = Scene::open(dir.path());
    let slot = scene.slot().unwrap();
    scene.locked(|| drop(slot));
    scene.execute("DELETE FROM leases");
    let newer = scene.slot().unwrap();
    assert_eq!(scene.repeat(Duration::ZERO), None);
    assert!(scene.slot().is_none());
    drop(newer);

    let gate = scene.gate().unwrap();
    scene.locked(|| drop(gate));
    scene.execute("DELETE FROM gates");
    let _newer = scene.gate().unwrap();
    assert_eq!(scene.repeat(Duration::ZERO), None);
    assert!(scene.gate().is_none());
}

#[test]
fn a_repeat_does_not_free_the_slot_of_a_pull_job() {
    let dir = tempfile::tempdir().unwrap();
    let scene = Scene::open(dir.path());
    let slot = scene.slot().unwrap();
    scene.locked(|| drop(slot));
    let ticket = LocalTicket {
        handle: "h".into(),
        digest: "d".into(),
        platform: "linux/amd64".into(),
        wait_ms: 600_000,
        egress: None,
    };
    let job = scene.db.submit_local("agent", &ticket, None).unwrap();
    // A pull claim takes its slot without the controller's own lease.
    scene.execute(&format!("UPDATE leases SET job_id={job}"));
    assert_eq!(scene.repeat(Duration::ZERO), Some(true));
    assert!(scene.slot().is_none());
    assert_eq!(scene.repeat(Duration::ZERO), None);
}

#[test]
fn the_next_controller_starts_without_the_slots_and_gates_that_were_not_released() {
    let dir = tempfile::tempdir().unwrap();
    let scene = Scene::open(dir.path());
    let gate = scene.pool.exclusive("other").unwrap().unwrap();
    let slot = scene.slot().unwrap();
    scene.locked(|| drop((slot, gate)));
    drop(scene);

    let scene = Scene::open(dir.path());
    assert!(scene.slot().is_some());
    assert!(scene.pool.exclusive("other").unwrap().is_some());
}
