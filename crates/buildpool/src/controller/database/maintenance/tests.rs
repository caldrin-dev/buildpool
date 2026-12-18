use super::super::{Database, tests::CONFIG};
use crate::{
    ContainerSource, Job, Network, Networks, RunOptions, controller::StoredSubmission,
    queue::Request,
};
use std::{num::NonZeroU32, time::Duration};

#[test]
fn planned_pauses_do_not_consume_a_queued_jobs_slot_budget() {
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
            fresh: true,
            network: Networks {
                run: Network::None {},
                build: Network::None {},
            },
        },
        options: RunOptions {
            wait_for_slot: Duration::from_millis(100),
            ..Default::default()
        },
        storage: None,
    };
    let submit = |when| {
        db.enqueue(
            &spec,
            &Request {
                platform: "linux/amd64".into(),
                provider: None,
                spot: true,
                submitted_ms: when,
                pull: false,
            },
        )
        .unwrap()
        .id
    };
    let before = submit(10);
    db.change_maintenance(NonZeroU32::MIN, true, 50)
        .unwrap()
        .unwrap();
    let during = submit(150);
    db.expire_queued_spot(300).unwrap();
    for id in [before, during] {
        assert_eq!(db.job(id).unwrap().unwrap().status, "queued");
    }
    db.change_maintenance(NonZeroU32::MIN, false, 350)
        .unwrap()
        .unwrap();
    let immediately_after = submit(350);
    db.change_maintenance(NonZeroU32::new(2).unwrap(), true, 370)
        .unwrap()
        .unwrap();
    db.change_maintenance(NonZeroU32::new(2).unwrap(), false, 420)
        .unwrap()
        .unwrap();
    let after_both = submit(450);

    for (time, before, during, immediately_after, after_both) in [
        (
            459,
            (before, "queued"),
            (during, "queued"),
            (immediately_after, "queued"),
            (after_both, "queued"),
        ),
        (
            460,
            (before, "failed"),
            (during, "queued"),
            (immediately_after, "queued"),
            (after_both, "queued"),
        ),
        (
            500,
            (before, "failed"),
            (during, "failed"),
            (immediately_after, "failed"),
            (after_both, "queued"),
        ),
        (
            550,
            (before, "failed"),
            (during, "failed"),
            (immediately_after, "failed"),
            (after_both, "failed"),
        ),
    ] {
        db.expire_queued_spot(time).unwrap();
        for (id, expected) in [before, during, immediately_after, after_both] {
            assert_eq!(db.job(id).unwrap().unwrap().status, expected, "at {time}");
        }
    }
}
