use super::*;
use crate::{
    Market, Timing,
    controller::{
        Admission, Database, Offer,
        pull::{Completion, Lease, LocalTicket, Poll},
    },
    queue::now_ms,
};
use serde_json::json;
use std::cell::Cell;

const CONFIG: &str = "default_platform = 'linux/amd64'
[[workers]]
name = 'aws'
provider = 'aws'
platform = 'linux/amd64'
slots = 1
engine = 'tailscale://tail.ts.net:1234'";
const PLATFORM: &str = "linux/amd64";
const MAC: &str = "pull:mac";
const OTHER: &str = "pull:other";
const COOLDOWN_S: u64 = COOLDOWN_MS / 1000;
const REFUSED: Option<EngineFault> = Some(EngineFault::Refused);
const UNANSWERED: Option<EngineFault> = Some(EngineFault::Unanswered);

/// A controller whose clock the test sets, in seconds since the scene began.
struct Scene {
    dir: tempfile::TempDir,
    db: Database,
    began: u64,
    jobs: Cell<u64>,
}

fn open(dir: &std::path::Path) -> Database {
    Database::open(&dir.join("controller.sqlite"), CONFIG).unwrap()
}

/// A worker with two slots, which have an engine each or share one.
fn worker(digit: char, shared: bool) -> Offer {
    let id = format!("i-{}", digit.to_string().repeat(17));
    let resources = (!shared).then(|| json!({"cpus": 4, "memory_mib": 7168}));
    Offer {
        worker: format!("ec2-{id}"),
        slots: 2,
        host: format!("buildpool-{id}.tail.ts.net"),
        target: serde_json::from_value(json!({
            "id": id, "market": "on-demand", "port": 1234, "slot_resources": resources
        }))
        .unwrap(),
    }
}

impl Scene {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        Self {
            db: open(dir.path()),
            dir,
            // Also in the past of the code that reads the real clock.
            began: now_ms() - 60_000,
            jobs: Cell::new(0),
        }
    }

    fn at(&self, seconds: u64) -> u64 {
        self.began + seconds * 1000
    }

    /// Submits a job for `who` and leases it, or withdraws it if no offer has
    /// a slot for it.
    fn lease(&self, who: &str, at: u64, offers: &[&Offer]) -> Option<Lease> {
        let number = self.jobs.replace(self.jobs.get() + 1);
        let ticket = LocalTicket {
            handle: format!("{number}"),
            digest: "d".into(),
            platform: PLATFORM.into(),
            wait_ms: 86_400_000,
            egress: None,
        };
        let id = self
            .db
            .submit_local(who, &ticket, Some(Market::OnDemand))
            .unwrap();
        let poll = Poll {
            session: format!("s{number}"),
            nonce: "n".into(),
            slot: 1,
            platform: PLATFORM.into(),
            remote: true,
        };
        let offers: Vec<Offer> = offers.iter().map(|offer| (*offer).clone()).collect();
        let lease = self
            .db
            .claim_remote_pull(
                who,
                1,
                &poll,
                Admission::open(8),
                Some((id, &offers)),
                || self.at(at),
            )
            .unwrap();
        if lease.is_none() {
            self.db.local_job(who, &ticket, true).unwrap().unwrap();
        }
        lease
    }

    fn finish(
        &self,
        who: &str,
        lease: Lease,
        at: u64,
        exit_code: Option<u8>,
        engine: Option<EngineFault>,
    ) -> bool {
        let completion = Completion {
            lease,
            exit_code,
            timing: Timing::default(),
            engine,
        };
        self.db
            .complete_pull(who, &completion, || self.at(at))
            .unwrap()
    }

    /// Runs a job of `who` that finds the engine of its slot in this state.
    fn finds(&self, who: &str, at: u64, offer: &Offer, engine: Option<EngineFault>) {
        let lease = self.lease(who, at, &[offer]).unwrap();
        assert!(self.finish(who, lease, at + 1, None, engine));
    }

    /// The worker and slot a job of `who` gets, which then succeeds.
    fn works(&self, who: &str, at: u64, offers: &[&Offer]) -> Option<(String, u16)> {
        let lease = self.lease(who, at, offers)?;
        let remote = lease.remote.clone().unwrap();
        assert!(self.finish(who, lease, at + 1, Some(0), None));
        Some((remote.worker, remote.slot))
    }

    /// The slots of `offer` that cool down: none, one, or all as `Some(None)`.
    fn cooling(&self, at: u64, offer: &Offer) -> Option<Option<u16>> {
        let active = self
            .db
            .read(|conn| active(conn, &offer.worker, self.at(at)))
            .unwrap();
        active.first().map(|cooldown| cooldown.slot)
    }
}

#[test]
fn a_dead_worker_gets_no_job_until_its_cool_down_ends() {
    for fault in [REFUSED, UNANSWERED] {
        let mut scene = Scene::new();
        let (dead, healthy) = (worker('a', true), worker('b', true));
        scene.finds(MAC, 0, &dead, fault);
        // Both slots and the lease are free again, yet nobody gets the worker.
        assert!(scene.lease(MAC, 2, &[&dead]).is_none());
        assert!(scene.lease(OTHER, 2, &[&dead]).is_none());
        assert_eq!(scene.db.lease(&dead.worker, 2, &[]).unwrap(), None);
        let (got, _) = scene.works(MAC, 3, &[&dead, &healthy]).unwrap();
        assert_eq!(got, healthy.worker);
        // Scaling sees a worker without a free slot, and the operator why.
        assert_eq!(scene.db.occupied(&dead.worker, 2).unwrap(), 2);
        let status = scene.db.worker_maintenance(&dead.worker).unwrap();
        assert_eq!(
            status.engine_cooldowns,
            [EngineCooldown {
                slot: None,
                fault: fault.unwrap(),
                reported_by: MAC.into(),
                since_ms: timestamp_ms(scene.at(1)),
                until_ms: timestamp_ms(scene.at(1 + COOLDOWN_S)),
            }]
        );
        assert_eq!(status.leases, 0);
        // A restart neither ends nor extends it.
        let path = scene.dir.path().to_owned();
        let Scene {
            dir,
            db,
            began,
            jobs,
        } = scene;
        drop(db);
        scene = Scene {
            db: open(&path),
            dir,
            began,
            jobs,
        };
        assert!(scene.lease(MAC, COOLDOWN_S, &[&dead]).is_none());
        let again = scene.works(MAC, 1 + COOLDOWN_S, &[&dead]).unwrap();
        assert_eq!(again.0, dead.worker);
    }
}

#[test]
fn a_clock_set_back_ends_a_cool_down_instead_of_extending_it() {
    let scene = Scene::new();
    let dead = worker('a', true);
    scene.finds(MAC, 30, &dead, REFUSED);
    assert_eq!(scene.cooling(31, &dead), Some(None));
    assert_eq!(scene.cooling(29, &dead), None);
}

#[test]
fn only_an_engine_failure_of_the_leased_slot_counts() {
    let scene = Scene::new();
    let offer = worker('a', true);
    // The agent failed for a reason of its own, or is older than the report.
    scene.finds(MAC, 0, &offer, None);
    assert_eq!(scene.cooling(1, &offer), None);
    // The command ran.
    let lease = scene.lease(MAC, 2, &[&offer]).unwrap();
    assert!(scene.finish(MAC, lease, 3, Some(1), REFUSED));
    // Another agent has no say, nor has the holder about another worker.
    let lease = scene.lease(MAC, 4, &[&offer]).unwrap();
    assert!(!scene.finish(OTHER, lease.clone(), 5, None, REFUSED));
    let mut moved = lease.clone();
    let other = worker('b', true);
    moved.remote.as_mut().unwrap().worker = other.worker.clone();
    assert!(!scene.finish(MAC, moved, 5, None, REFUSED));
    // The job was cancelled, or its lease is over.
    let ticket = lease.ticket.clone();
    scene.db.local_job(MAC, &ticket, true).unwrap().unwrap();
    assert!(!scene.finish(MAC, lease, 5, None, REFUSED));
    let lease = scene.lease(MAC, 6, &[&offer]).unwrap();
    assert!(!scene.finish(MAC, lease, 6 + LEASE_MS / 1000, None, REFUSED));
    for worker in [&offer, &other] {
        assert_eq!(scene.cooling(6 + LEASE_MS / 1000, worker), None);
    }
}

#[test]
fn an_agent_with_a_broken_network_takes_out_one_worker_at_most() {
    let scene = Scene::new();
    let pool = [worker('a', true), worker('b', true), worker('c', true)];
    for (at, offer) in (0..).step_by(2).zip(&pool) {
        scene.finds(MAC, at, offer, UNANSWERED);
    }
    assert_eq!(scene.cooling(6, &pool[0]), Some(None));
    assert_eq!(scene.cooling(6, &pool[1]), None);
    assert_eq!(scene.cooling(6, &pool[2]), None);
    // Another agent may condemn one too, and a refusal by the host is proof.
    scene.finds(OTHER, 7, &pool[1], UNANSWERED);
    assert_eq!(scene.cooling(8, &pool[1]), Some(None));
    scene.finds(MAC, 9, &pool[2], REFUSED);
    assert_eq!(scene.cooling(10, &pool[2]), Some(None));
}

#[test]
fn an_agent_that_just_used_another_worker_is_believed_about_a_second_one() {
    let proof = PROOF_MS / 1000;
    for (late, cooling) in [(proof, Some(None)), (proof + 1, None)] {
        let scene = Scene::new();
        let (first, second, good) = (worker('a', true), worker('b', true), worker('c', true));
        scene.finds(MAC, 0, &first, UNANSWERED);
        // Ends at 3, and the report comes `late` seconds after that.
        scene.works(MAC, 2, &[&good]).unwrap();
        scene.finds(MAC, 2 + late, &second, UNANSWERED);
        assert_eq!(scene.cooling(3 + late, &second), cooling, "{late}");
    }
}

#[test]
fn a_job_that_finishes_on_the_worker_meanwhile_protects_it() {
    // A shared engine works then. With an engine per slot the reported one may
    // still be dead, but only if the host itself said so.
    for (shared, fault, cooling) in [
        (true, REFUSED, None),
        (true, UNANSWERED, None),
        (false, UNANSWERED, None),
        (false, REFUSED, Some(Some(1))),
    ] {
        let scene = Scene::new();
        let offer = worker('a', shared);
        let waiting = scene.lease(MAC, 0, &[&offer]).unwrap();
        let (_, slot) = scene.works(OTHER, 1, &[&offer]).unwrap();
        assert_eq!(slot, 2);
        assert!(scene.finish(MAC, waiting, 5, None, fault));
        assert_eq!(scene.cooling(6, &offer), cooling, "{shared} {fault:?}");
        // The other slot goes on, and is the only one if the first cools down.
        let slot = scene.works(OTHER, 6, &[&offer]).unwrap().1;
        assert_eq!(slot, if cooling.is_some() { 2 } else { 1 });
    }
}

#[test]
fn a_worker_that_answers_again_is_used_again() {
    // A job that was running when the report came gets its result later.
    for (shared, fault, cooling) in [
        (true, REFUSED, None),
        (false, UNANSWERED, None),
        (false, REFUSED, Some(Some(1))),
    ] {
        let scene = Scene::new();
        let offer = worker('a', shared);
        let waiting = scene.lease(MAC, 0, &[&offer]).unwrap();
        let running = scene.lease(OTHER, 1, &[&offer]).unwrap();
        assert!(scene.finish(MAC, waiting, 2, None, fault));
        assert_eq!(scene.cooling(3, &offer), Some(None));
        assert!(scene.finish(OTHER, running, 4, Some(0), None));
        assert_eq!(scene.cooling(5, &offer), cooling, "{shared} {fault:?}");
    }
    // A stopped instance that starts again has a new engine.
    let scene = Scene::new();
    let offer = worker('a', true);
    scene.finds(MAC, 0, &offer, REFUSED);
    scene.db.clear_draining(&offer.worker).unwrap();
    assert!(scene.works(MAC, 2, &[&offer]).is_some());
}

#[test]
fn a_worker_found_dead_stays_the_last_choice_until_a_job_works_there() {
    let scene = Scene::new();
    let (dead, healthy) = (worker('a', true), worker('b', true));
    scene.finds(MAC, 0, &dead, REFUSED);
    let after = 2 + COOLDOWN_S;
    let offers = [&dead, &healthy];
    let first = |at| scene.works(MAC, at, &offers).unwrap().0;
    assert_eq!(first(after), healthy.worker);
    scene.works(MAC, after + 2, &[&dead]).unwrap();
    assert_eq!(first(after + 4), dead.worker);
}
