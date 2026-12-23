//! Wall clocks that are set while the controller runs (bp-0jo.49).
use super::{repeated::start, *};
use crate::controller::database::pull::clock::Reading;

/// An arbitrary time since boot.
const BOOT: u64 = 1_000_000;
const HOUR: i64 = 3_600_000;

impl Clock for Reading {
    fn read(self, _: i64) -> Result<Reading> {
        Ok(self)
    }
}

/// A controller that leased the first of two jobs when it started.
struct Scene {
    _dir: tempfile::TempDir,
    db: Database,
    place: Place,
    started: u64,
    id: i64,
    lease: Lease,
}

impl Scene {
    fn new(place: Place) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let db = open(dir.path());
        let started = now_ms();
        start(&db, started, BOOT);
        let id = submit(&db, place, "one");
        let patient = LocalTicket {
            wait_ms: 1_000 * HOUR.unsigned_abs(),
            ..ticket("two")
        };
        let market = matches!(place, Aws).then_some(Market::Spot);
        db.submit_local(WORKER, &patient, market).unwrap();
        let lease = claim(&db, place, 1, started).unwrap();
        Self {
            _dir: dir,
            db,
            place,
            started,
            id,
            lease,
        }
    }

    /// The clocks `age` after the start, if the wall clock is `set` ahead.
    fn at(&self, age: u64, set: i64) -> Reading {
        Reading {
            wall: (self.started + age).checked_add_signed(set).unwrap(),
            boot: BOOT + age,
        }
    }

    fn renews(&self, age: u64, set: i64) -> bool {
        let clock = self.at(age, set);
        self.db.renew_pull(WORKER, &self.lease, clock).unwrap()
    }

    /// The job runs and its slot is taken just before `age`, and both are over
    /// at `age`.
    fn ends_at(&self, age: u64, set: i64) {
        let Self { db, place, id, .. } = self;
        let context = format!("{place:?}, set by {set}");
        let next = |age| claim_at(db, *place, 2, self.at(age, set));
        assert!(next(age - 1).is_none(), "{context}");
        db.expire_pull(self.at(age - 1, set)).unwrap();
        assert_eq!(status(db, *id), "running", "{context}");
        db.expire_pull(self.at(age, set)).unwrap();
        assert_eq!(status(db, *id), "interrupted", "{context}");
        let job = db.job(*id).unwrap().unwrap();
        // History keeps the wall-clock time.
        let ended = i64::try_from(self.at(age, set).wall).unwrap();
        assert_eq!(job.finished_ms, Some(ended), "{context}");
        assert_eq!(job.error.as_deref(), Some("worker lease expired"));
        assert!(next(age).is_some(), "{context}");
    }

    fn deadline(&self) -> i64 {
        self.db
            .read(|conn| {
                Ok(conn.query_row(
                    "SELECT expires_ms FROM pull_jobs WHERE job_id=?1",
                    [self.id],
                    |row| row.get(0),
                )?)
            })
            .unwrap()
    }
}

/// Every place with a wall clock that is set forward and one set back.
fn cases() -> impl Iterator<Item = (Scene, i64)> {
    [Local, Aws]
        .into_iter()
        .flat_map(|place| [HOUR, -HOUR].map(|set| (Scene::new(place), set)))
}

#[test]
fn a_dead_agent_keeps_its_slot_for_one_period_however_the_clock_is_set() {
    for (scene, set) in cases() {
        scene.ends_at(LEASE_MS, set);
    }
}

#[test]
fn a_renewal_after_the_clock_was_set_lasts_one_period() {
    for (scene, set) in cases() {
        assert!(scene.renews(LEASE_MS - 1, set));
        scene.ends_at(2 * LEASE_MS - 1, set);
        assert!(!scene.renews(2 * LEASE_MS, set));
    }
}

#[test]
fn setting_the_clock_back_does_not_revive_an_expired_lease() {
    for (scene, set) in cases() {
        assert!(!scene.renews(LEASE_MS, set));
        let done = completion(scene.lease.clone());
        let late = scene.at(LEASE_MS, set);
        assert!(!scene.db.complete_pull(WORKER, &done, late).unwrap());
    }
}

#[test]
fn a_job_is_recovered_and_completed_after_the_clock_was_set() {
    for (scene, set) in cases() {
        let Scene { db, place, .. } = &scene;
        let again = claim_at(db, *place, 1, scene.at(LEASE_MS - 1, set));
        assert_eq!(again.as_ref(), Some(&scene.lease), "{place:?}");
        let done = completion(scene.lease.clone());
        // Set again, back to where it was.
        let later = scene.at(2 * LEASE_MS - 2, 0);
        assert!(db.complete_pull(WORKER, &done, later).unwrap());
        assert_eq!(status(db, scene.id), "succeeded", "{place:?}");
    }
}

#[test]
fn a_clock_that_is_set_again_and_again_does_not_change_the_period() {
    for place in [Local, Aws] {
        let scene = Scene::new(place);
        for (age, set) in [
            (1_000, HOUR),
            (2_000, -HOUR),
            (3_000, -HOUR + 999),
            (4_000, 0),
            (5_000, 999),
            (6_000, 1_000),
            (7_000, 24 * HOUR),
        ] {
            scene.db.expire_pull(scene.at(age, set)).unwrap();
            assert_eq!(status(&scene.db, scene.id), "running", "{place:?}");
        }
        scene.ends_at(LEASE_MS, -999);
    }
}

#[test]
fn a_restart_accepts_an_agent_however_far_the_clock_drifted_before() {
    // The clock moves by less than a second at a time, and is also set.
    for step in [400, -400, HOUR, -HOUR] {
        let scene = Scene::new(Local);
        let mut set = 0;
        for renewal in 1..=100 {
            set += step;
            assert!(scene.renews(renewal * 5_000, set));
        }
        let Reading { wall, boot } = scene.at(501_000, set);
        let expected = i64::try_from(scene.at(500_000 + LEASE_MS, set).wall).unwrap();
        assert!((scene.deadline() - expected).abs() < 1_000, "{step}");
        start(&scene.db, wall, boot);
        assert!(scene.renews(501_000, set), "{step}");
        scene.ends_at(501_000 + LEASE_MS, set);
    }
}

#[test]
fn a_reboot_gives_leases_a_new_base() {
    let scene = Scene::new(Local);
    let wall = scene.started + 20_000;
    start(&scene.db, wall, 5_000);
    for (age, expected) in [(LEASE_MS - 1, "running"), (LEASE_MS, "interrupted")] {
        let clock = Reading {
            wall: wall + age,
            boot: 5_000 + age,
        };
        scene.db.expire_pull(clock).unwrap();
        assert_eq!(status(&scene.db, scene.id), expected);
    }
}

#[test]
fn a_fenced_lease_names_its_instance_however_the_clock_is_set() {
    for (set, restarted) in [(HOUR, false), (-HOUR, false), (HOUR, true), (-HOUR, true)] {
        let scene = Scene::new(Aws);
        if restarted {
            start(&scene.db, scene.started, BOOT);
        }
        scene.db.fence_remote_pull(EC2).unwrap();
        assert!(!scene.renews(1, set));
        assert_eq!(scene.deadline(), 0);
        scene.db.expire_pull(scene.at(1, set)).unwrap();
        let job = scene.db.job(scene.id).unwrap().unwrap();
        assert_eq!(job.status, "interrupted");
        assert_eq!(
            job.error.as_deref(),
            Some("worker lease ended: its AWS instance was reclaimed or is no longer running")
        );
    }
}

#[test]
fn a_queue_deadline_stays_on_the_wall_clock() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let id = submit(&db, Local, "one");
    let submitted = db.job(id).unwrap().unwrap().submitted_ms;
    let deadline = u64::try_from(submitted).unwrap() + ticket("one").wait_ms;
    start(&db, deadline - 1, BOOT);
    for (wall, expected) in [(deadline - 1, "queued"), (deadline, "failed")] {
        db.expire_pull(Reading { wall, boot: BOOT }).unwrap();
        assert_eq!(status(&db, id), expected);
    }
}
