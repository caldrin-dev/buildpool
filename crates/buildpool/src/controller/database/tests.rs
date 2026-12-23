use super::*;
use crate::{ContainerSource, Job, Network, Networks};

pub(super) const CONFIG: &str = r#"default_platform = "linux/amd64"
[[workers]]
name = "engine"
provider = "mac"
platform = "linux/amd64"
slots = 1"#;

#[test]
fn restart_keeps_queue_and_marks_started_commands_interrupted() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("controller.sqlite");
    let db = Database::open(&path, CONFIG).unwrap();
    assert!(Database::open(&path, CONFIG).is_err());
    let spec = StoredSubmission {
        job: Job {
            source: dir.path().into(),
            container: ContainerSource::Image("alpine".into()),
            argv: vec!["true".into()],
            env: Default::default(),
            exclude: vec![],
            caches: Default::default(),
            output: None,
            fresh: false,
            network: Networks {
                run: Network::None {},
                build: Network::None {},
            },
        },
        options: Default::default(),
        storage: None,
    };
    let req = Request {
        platform: "linux/amd64".into(),
        provider: None,
        spot: false,
        submitted_ms: now_ms(),
        pull: false,
    };
    let one = db.enqueue(&spec, &req).unwrap();
    let two = db.enqueue(&spec, &req).unwrap();
    assert!(db.replace_config(1, CONFIG).unwrap().is_none());
    assert_eq!(db.claim().unwrap().unwrap().id, one.id);
    assert_eq!(db.lease("engine", 1, &[]).unwrap(), Some(1));
    db.running(one.id, "engine", 1).unwrap();
    drop(db);
    let db = Database::open(&path, CONFIG).unwrap();
    assert_eq!(db.job(one.id).unwrap().unwrap().status, "interrupted");
    assert_eq!(db.job(two.id).unwrap().unwrap().status, "queued");
    assert_eq!(db.cancel(two.id).unwrap().unwrap().status, "cancelled");
    assert_eq!(db.replace_config(1, CONFIG).unwrap().unwrap().version, 2);
    assert!(db.replace_config(1, CONFIG).unwrap().is_none());
}

#[test]
fn a_child_process_does_not_keep_a_closed_database_owned() {
    // bp-0jo.33: a child forked by another thread shares the owner lock until exec.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("controller.sqlite");
    let db = Database::open(&path, CONFIG).unwrap();
    let _inherited = db.0._owner.inherited_by_child();
    let clone = db.clone();
    drop(db);
    assert!(Database::open(&path, CONFIG).is_err());
    drop(clone);
    assert!(Database::open(&path, CONFIG).is_ok());
}

#[test]
fn a_stored_job_that_no_longer_parses_fails_and_the_scheduler_goes_on() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(&dir.path().join("controller.sqlite"), CONFIG).unwrap();
    let spec = StoredSubmission {
        job: Job {
            source: dir.path().into(),
            container: ContainerSource::Image("alpine".into()),
            argv: vec!["true".into()],
            env: Default::default(),
            exclude: vec![],
            caches: Default::default(),
            output: None,
            fresh: false,
            network: Networks {
                run: Network::None {},
                build: Network::None {},
            },
        },
        options: Default::default(),
        storage: None,
    };
    let req = Request {
        platform: "linux/amd64".into(),
        provider: None,
        spot: false,
        submitted_ms: now_ms(),
        pull: false,
    };
    let bad_spec = db.enqueue(&spec, &req).unwrap();
    let bad_request = db.enqueue(&spec, &req).unwrap();
    let good = db.enqueue(&spec, &req).unwrap();
    db.transaction(|tx| {
        tx.execute(
            "UPDATE jobs SET spec='{\"job\":{}}' WHERE id=?1",
            [bad_spec.id],
        )?;
        tx.execute("UPDATE jobs SET request='{}' WHERE id=?1", [bad_request.id])?;
        Ok(())
    })
    .unwrap();
    assert_eq!(db.claim().unwrap().unwrap().id, good.id);
    for (id, part) in [(bad_spec.id, "spec"), (bad_request.id, "request")] {
        let failed = db.job(id).unwrap().unwrap();
        assert_eq!(failed.status, "failed");
        assert!(failed.error.unwrap().contains(&format!(
            "its stored {part} no longer parses (missing field"
        )),);
        let events = db.changes(id, 0).unwrap();
        assert_eq!(events.last().unwrap().kind, "failed");
    }
}

#[test]
fn pending_skips_a_stored_job_that_no_longer_parses() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(&dir.path().join("controller.sqlite"), CONFIG).unwrap();
    let spec = StoredSubmission {
        job: Job {
            source: dir.path().into(),
            container: ContainerSource::Image("alpine".into()),
            argv: vec!["true".into()],
            env: Default::default(),
            exclude: vec![],
            caches: Default::default(),
            output: None,
            fresh: false,
            network: Networks {
                run: Network::None {},
                build: Network::None {},
            },
        },
        options: Default::default(),
        storage: None,
    };
    let req = Request {
        platform: "linux/amd64".into(),
        provider: None,
        spot: false,
        submitted_ms: now_ms(),
        pull: false,
    };
    let bad = db.enqueue(&spec, &req).unwrap();
    db.enqueue(&spec, &req).unwrap();
    db.transaction(|tx| {
        tx.execute("UPDATE jobs SET request='{}' WHERE id=?1", [bad.id])?;
        Ok(())
    })
    .unwrap();
    assert_eq!(
        db.pending().unwrap().len(),
        usize::from(req.needs_aws()),
        "only the good job is listed"
    );
}
