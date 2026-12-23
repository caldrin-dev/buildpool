//! A slot whose engine still ran an earlier session when a job gave up on it.
use super::*;
use crate::controller::WorkerMaintenance;

const OCCUPIED: Option<EngineFault> = Some(EngineFault::Occupied);

impl Scene {
    /// The same controller after a restart.
    fn restarted(self) -> Self {
        let Self {
            dir,
            db,
            began,
            jobs,
        } = self;
        drop(db);
        Self {
            db: open(dir.path()),
            dir,
            began,
            jobs,
        }
    }

    fn slot(&self, at: u64, offers: &[&Offer]) -> Option<u16> {
        self.works(MAC, at, offers).map(|(_, slot)| slot)
    }
}

#[test]
fn only_the_occupied_slot_takes_no_job_until_its_pause_ends() {
    let mut scene = Scene::new();
    let offer = worker('a', false);
    // No other job has shown that the host works, yet the worker stays in use.
    scene.finds(MAC, 0, &offer, OCCUPIED);
    assert_eq!(scene.cooling(1, &offer), Some(Some(1)));
    let other = scene.lease(MAC, 2, &[&offer]).unwrap();
    assert_eq!(other.remote.as_ref().unwrap().slot, 2);
    // With that one taken too, neither a leased nor a controller-run job gets
    // a slot, and scaling sees a full worker.
    assert!(scene.lease(OTHER, 3, &[&offer]).is_none());
    assert_eq!(scene.db.lease(&offer.worker, 2, &[]).unwrap(), None);
    assert_eq!(scene.db.occupied(&offer.worker, 2).unwrap(), 2);
    // A result on the other slot says nothing about this one.
    assert!(scene.finish(MAC, other, 4, Some(0), None));
    assert_eq!(scene.cooling(5, &offer), Some(Some(1)));
    // A restart neither ends nor extends the pause.
    scene = scene.restarted();
    assert_eq!(scene.slot(6, &[&offer]), Some(2));
    assert_eq!(scene.cooling(COOLDOWN_S, &offer), Some(Some(1)));
    assert_eq!(scene.cooling(1 + COOLDOWN_S, &offer), None);
}

#[test]
fn a_slot_that_was_occupied_is_the_last_choice_until_a_job_works_on_it() {
    let scene = Scene::new();
    let (spot, fallback) = (worker('a', false), worker('b', false));
    let offers = [&spot, &fallback];
    scene.finds(MAC, 0, &spot, OCCUPIED);
    // The worker keeps its place before the others for its other slot, during
    // the pause and after it.
    for at in [2, 2 + COOLDOWN_S] {
        let got = scene.works(MAC, at, &offers).unwrap();
        assert_eq!(got, (spot.worker.clone(), 2));
    }
    // With only the slot in question left there, another worker goes first.
    let busy = scene.lease(MAC, 10 + COOLDOWN_S, &offers).unwrap();
    assert_eq!(busy.remote.as_ref().unwrap().slot, 2);
    let got = scene.works(OTHER, 11 + COOLDOWN_S, &offers).unwrap();
    assert_eq!(got.0, fallback.worker);
    // A job that works on the slot makes it an ordinary one again.
    let got = scene.works(OTHER, 13 + COOLDOWN_S, &[&spot]).unwrap();
    assert_eq!(got.1, 1);
    assert!(scene.finish(MAC, busy, 15 + COOLDOWN_S, Some(0), None));
    assert_eq!(scene.slot(16 + COOLDOWN_S, &offers), Some(1));
}

#[test]
fn a_lone_slot_is_leased_again_after_its_pause_or_a_resume() {
    let scene = Scene::new();
    let mut offer = worker('a', false);
    offer.slots = 1;
    scene.finds(MAC, 0, &offer, OCCUPIED);
    assert_eq!(scene.slot(COOLDOWN_S, &[&offer]), None);
    assert_eq!(scene.slot(1 + COOLDOWN_S, &[&offer]), Some(1));

    let again = 10 + COOLDOWN_S;
    scene.finds(MAC, again, &offer, OCCUPIED);
    assert_eq!(scene.slot(again + 2, &[&offer]), None);
    let generation = 1.try_into().unwrap();
    for paused in [true, false] {
        scene
            .db
            .change_worker_maintenance(&offer.worker, generation, paused, scene.at(again + 3))
            .unwrap()
            .unwrap();
    }
    assert_eq!(scene.slot(again + 4, &[&offer]), Some(1));
}

#[test]
fn an_agent_pauses_only_the_slot_it_holds_and_only_while_it_holds_it() {
    let scene = Scene::new();
    let (offer, other) = (worker('a', false), worker('b', false));
    let lease = scene.lease(MAC, 0, &[&offer]).unwrap();
    assert!(!scene.finish(OTHER, lease.clone(), 1, None, OCCUPIED));
    let mut moved = lease.clone();
    moved.remote.as_mut().unwrap().slot = 2;
    assert!(!scene.finish(MAC, moved, 1, None, OCCUPIED));
    let mut moved = lease.clone();
    moved.remote.as_mut().unwrap().worker = other.worker.clone();
    assert!(!scene.finish(MAC, moved, 1, None, OCCUPIED));
    assert!(!scene.finish(MAC, lease, LEASE_MS / 1000, None, OCCUPIED));
    for worker in [&offer, &other] {
        assert_eq!(scene.cooling(LEASE_MS / 1000, worker), None);
    }
}

#[test]
fn a_job_that_waited_in_vain_says_which_slots_are_paused() {
    let scene = Scene::new();
    let offer = worker('a', false);
    let dead = worker('b', true);
    scene.finds(MAC, 0, &offer, OCCUPIED);
    scene.finds(MAC, 2, &dead, REFUSED);
    let error = |handle: &str, market, late: u64| {
        let ticket = LocalTicket {
            handle: handle.into(),
            digest: "d".into(),
            platform: PLATFORM.into(),
            wait_ms: 0,
            egress: None,
        };
        scene.db.submit_local(MAC, &ticket, market).unwrap();
        scene.db.expire_pull(|| now_ms() + late).unwrap();
        let status = scene.db.local_status(MAC, &ticket).unwrap().unwrap();
        status.error.unwrap()
    };
    let plain = "job exceeded its queue deadline";
    assert_eq!(
        error("leased", Some(Market::OnDemand), 0),
        format!(
            "{plain}; meanwhile paused after an engine fault, for any job: \
             slot 1 of {} (occupied), all slots of {} (refused)",
            offer.worker, dead.worker
        )
    );
    // Those slots mean nothing to a job that runs on its own machine, and a
    // pause that is over to none.
    assert_eq!(error("local", None, 0), plain);
    let late = error("late", Some(Market::OnDemand), COOLDOWN_MS);
    assert_eq!(late, plain);
}

#[test]
fn an_older_client_can_read_the_status_of_a_worker_with_an_occupied_slot() {
    let scene = Scene::new();
    let offer = worker('a', false);
    scene.finds(MAC, 0, &offer, OCCUPIED);
    let status = scene.db.worker_maintenance(&offer.worker).unwrap();
    assert_eq!(
        status.session_cooldowns,
        [EngineCooldown {
            slot: Some(1),
            fault: EngineFault::Occupied,
            reported_by: MAC.into(),
            since_ms: timestamp_ms(scene.at(1)),
            until_ms: timestamp_ms(scene.at(1 + COOLDOWN_S)),
        }]
    );
    // v0.14.0 fails on a fault it does not know in the list it reads, and
    // skips a field it does not know.
    let sent = serde_json::to_value(&status).unwrap();
    assert_eq!(sent.get("engine_cooldowns"), None);
    // An older controller sends no such field.
    let mut old = sent;
    old.as_object_mut().unwrap().remove("session_cooldowns");
    let read: WorkerMaintenance = serde_json::from_value(old).unwrap();
    assert_eq!(read.session_cooldowns, []);
}
