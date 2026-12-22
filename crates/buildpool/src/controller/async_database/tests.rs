use super::*;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::Duration,
};

const CONFIG: &str = r#"default_platform = "linux/amd64"
[[workers]]
name = "engine"
provider = "mac"
platform = "linux/amd64"
slots = 1"#;

fn open(directory: &tempfile::TempDir) -> AsyncDatabase {
    let path = directory.path().join("controller.sqlite");
    AsyncDatabase::new(Database::open(&path, CONFIG).unwrap())
}

#[tokio::test]
async fn a_panic_in_database_work_is_an_error() {
    let directory = tempfile::tempdir().unwrap();
    let database = open(&directory);
    let result: Result<()> = database.run(|_| panic!("broken invariant")).await;
    let error = format!("{:#}", result.unwrap_err());
    assert!(error.contains("database work did not finish"), "{error}");
    let result: Result<()> = database
        .drive(|_| async { panic!("broken invariant") })
        .await;
    assert!(result.is_err());
    assert_eq!(database.run(|db| db.config()).await.unwrap().version, 1);
}

#[tokio::test]
async fn work_outlives_a_dropped_caller_and_finish_waits_for_it() {
    let directory = tempfile::tempdir().unwrap();
    let database = open(&directory);
    let (started, running) = tokio::sync::oneshot::channel();
    let (release, released) = mpsc::channel::<()>();
    let done = Arc::new(AtomicBool::new(false));
    let caller = tokio::spawn({
        let (database, done) = (database.clone(), done.clone());
        async move {
            database
                .run(move |_| {
                    started.send(()).unwrap();
                    released.recv_timeout(Duration::from_secs(10))?;
                    done.store(true, Ordering::SeqCst);
                    anyhow::Ok(())
                })
                .await
        }
    });
    running.await.unwrap();
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());

    let finish = database.finish();
    tokio::pin!(finish);
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut finish)
            .await
            .is_err(),
        "shutdown must wait for work whose caller has gone"
    );
    release.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), finish)
        .await
        .expect("shutdown did not notice that the work had ended");
    assert!(done.load(Ordering::SeqCst));
}
