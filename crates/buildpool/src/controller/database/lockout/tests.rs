use super::*;
use crate::controller::database::tests::CONFIG;
use std::{cell::Cell, path::PathBuf, time::Instant};

const PATIENCE: Duration = Duration::from_millis(100);

/// A database whose writes wait [`PATIENCE`] for the lock.
fn open(dir: &tempfile::TempDir) -> (Database, PathBuf) {
    let path = dir.path().join("db");
    let db = Database::open(&path, CONFIG).unwrap();
    db.read(|conn| Ok(conn.busy_timeout(PATIENCE)?)).unwrap();
    (db, path)
}

/// Another process that holds the write lock until this is dropped.
fn lock(path: &PathBuf) -> Connection {
    let other = Connection::open(path).unwrap();
    other.execute_batch("BEGIN IMMEDIATE").unwrap();
    other
}

fn timeout(db: &Database) -> u32 {
    db.read(|conn| Ok(conn.pragma_query_value(None, "busy_timeout", |row| row.get(0))?))
        .unwrap()
}

#[test]
fn only_the_first_refused_write_of_a_lockout_waits_and_none_of_them_runs() {
    let dir = tempfile::tempdir().unwrap();
    let (db, path) = open(&dir);
    for _ in 0..2 {
        let other = lock(&path);
        let ran = Cell::new(false);
        let write = || {
            db.transaction(|_| {
                ran.set(true);
                Ok(())
            })
        };
        let started = Instant::now();
        let refused = write().unwrap_err();
        assert!(started.elapsed() >= PATIENCE);
        assert!(is_locked(&refused), "{refused:#}");
        assert!(is_locked(&refused.context("saving a job")));
        assert_eq!(timeout(&db), 0);
        assert!(is_locked(&write().unwrap_err()));
        assert!(!ran.get());
        // Reads go on.
        assert_eq!(db.config().unwrap().version, 1);

        drop(other);
        write().unwrap();
        assert!(ran.get());
        assert_eq!(u128::from(timeout(&db)), PATIENCE.as_millis());
    }
}

#[test]
fn another_error_is_not_taken_for_a_lockout() {
    let dir = tempfile::tempdir().unwrap();
    let (db, _) = open(&dir);
    let error = db
        .transaction(|tx| Ok(tx.execute_batch("INSERT INTO config(id) VALUES(1)")?))
        .unwrap_err();
    assert!(!is_locked(&error), "{error:#}");
    assert!(unless_locked(Err::<(), _>(error)).is_err());
}

#[tokio::test]
async fn a_patient_write_is_done_once_after_the_lockout() {
    let dir = tempfile::tempdir().unwrap();
    let (db, path) = open(&dir);
    let other = lock(&path);
    let done = Cell::new(0);
    let write = db.patiently(|| {
        db.transaction(|_| {
            done.set(done.get() + 1);
            Ok(())
        })
    });
    let unlock = async {
        tokio::time::sleep(PATIENCE * 5).await;
        assert_eq!(done.get(), 0);
        drop(other);
    };
    let (written, ()) = tokio::join!(write, unlock);
    written.unwrap();
    assert_eq!(done.get(), 1);
}

#[tokio::test]
async fn a_stopping_controller_gives_up_a_patient_write() {
    let dir = tempfile::tempdir().unwrap();
    let (db, path) = open(&dir);
    let _other = lock(&path);
    let write = db.patiently(|| db.transaction(|_| Ok(())));
    let stop = async {
        tokio::time::sleep(PATIENCE * 2).await;
        db.stop_waiting();
    };
    let (written, ()) =
        tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(write, stop) })
            .await
            .expect("the write still waits");
    assert!(is_locked(&written.unwrap_err()));
}
