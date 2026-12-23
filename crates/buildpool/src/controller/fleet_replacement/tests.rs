use crate::{
    aws::{Group, LaunchTemplate, Member, RetirementRequestOutcome},
    controller::{
        Database, WorkerRuntimeObservation, WorkerRuntimeOutcome, WorkerRuntimePlan,
        fleet_runtime::FleetRuntimePlan,
    },
    fleet::{RECONCILE_GATE, dispatch_replacement},
    slots::Slots,
};
use std::{cell::Cell, num::NonZeroU32, time::Duration};

const GROUP: &str = "codex-test-fleet";
const OLD: &str = "1111111111111111111111111111111111111111111111111111111111111111";
const NEW: &str = "2222222222222222222222222222222222222222222222222222222222222222";
const FIRST: &str = "i-00000001";
const SECOND: &str = "i-00000002";
const SPARE: &str = "i-00000003";
const OTHER_SPARE: &str = "i-00000004";
const CONFIG: &str = r#"
default_platform = "linux/amd64"
[[workers]]
name = "local"
provider = "mac"
platform = "linux/amd64"
slots = 1
"#;

fn member(id: &str, version: &str) -> Member {
    Member {
        id: id.into(),
        in_service: true,
        launch_template: Some(LaunchTemplate {
            id: "lt-12345678".into(),
            version: version.into(),
        }),
    }
}

fn group() -> Group {
    Group {
        desired: 3,
        min: 1,
        max: 3,
        members: vec![member(FIRST, "1"), member(SECOND, "1"), member(SPARE, "2")],
        counts_instances: true,
    }
}

fn transition(database: &Database, actual: &Group) -> NonZeroU32 {
    let generation = NonZeroU32::new(2).unwrap();
    let current = FleetRuntimePlan {
        current_runtime_sha256: OLD.into(),
        candidate_runtime_sha256: None,
    };
    assert!(
        database
            .start_fleet_runtime(GROUP, NonZeroU32::MIN, &current, &actual.members)
            .unwrap()
            .is_some()
    );
    let next = FleetRuntimePlan {
        current_runtime_sha256: OLD.into(),
        candidate_runtime_sha256: Some(NEW.into()),
    };
    assert!(
        database
            .start_fleet_runtime(GROUP, generation, &next, &actual.members)
            .unwrap()
            .is_some()
    );
    generation
}

fn prove(database: &Database, generation: NonZeroU32, member: &Member, digest: &str) {
    assert!(
        database
            .approve_fleet_member(
                GROUP,
                generation,
                member,
                member.launch_template.as_ref().unwrap(),
                digest,
            )
            .unwrap()
    );
}

fn drain(database: &Database, generation: NonZeroU32, instance: &str) {
    let plan = WorkerRuntimePlan {
        previous_runtime_sha256: OLD.into(),
        expected_runtime_sha256: NEW.into(),
    };
    assert!(
        database
            .begin_worker_runtime_rollout(&format!("ec2-{instance}"), generation, &plan, 10,)
            .unwrap()
            .is_some()
    );
}

#[test]
fn capacity_reservation_holds_ordinary_reconcile_to_a_bounded_floor_bp_dwb_3_7() {
    let dir = tempfile::tempdir().unwrap();
    let database = Database::open(&dir.path().join("fleet.sqlite"), CONFIG).unwrap();
    let mut actual = group();
    let generation = transition(&database, &actual);
    assert!(
        !database
            .reserve_fleet_capacity(GROUP, generation, true, &actual, 3)
            .unwrap()
    );
    actual.desired = 2;
    assert!(
        !database
            .reserve_fleet_capacity(GROUP, generation, true, &actual, 2)
            .unwrap()
    );
    assert!(database.gate(RECONCILE_GATE).unwrap());
    assert!(
        !database
            .reserve_fleet_capacity(GROUP, generation, true, &actual, 3)
            .unwrap()
    );
    database.release_gate(RECONCILE_GATE).unwrap();
    assert!(
        database
            .reserve_fleet_capacity(GROUP, generation, true, &actual, 3)
            .unwrap()
    );
    let reserved = database.fleet_replacement(GROUP, &actual).unwrap();
    assert_eq!(reserved.minimum_desired(3), 3);
    assert_eq!(reserved.minimum_desired(2), 2);
    assert!(!reserved.allows_idle_retirement());

    assert!(
        !database
            .reserve_fleet_capacity(GROUP, generation, false, &actual, 3)
            .unwrap()
    );
    assert!(
        database
            .fleet_replacement(GROUP, &actual)
            .unwrap()
            .allows_idle_retirement()
    );
}

#[test]
fn competing_retirements_select_one_drained_tail_with_a_verified_spare_bp_dwb_3_7() {
    let dir = tempfile::tempdir().unwrap();
    let database = Database::open(&dir.path().join("fleet.sqlite"), CONFIG).unwrap();
    let mut actual = group();
    let generation = transition(&database, &actual);
    let worker_fence = NonZeroU32::new(7).unwrap();
    for member in actual.members.iter().filter(|member| member.id != SPARE) {
        prove(&database, generation, member, OLD);
        drain(&database, worker_fence, &member.id);
    }
    assert!(
        !database
            .request_fleet_retirement(GROUP, generation, &actual, FIRST, worker_fence, SPARE)
            .unwrap()
    );
    let spare = actual
        .members
        .iter()
        .find(|member| member.id == SPARE)
        .unwrap();
    prove(&database, generation, spare, NEW);
    let accepted = std::thread::scope(|scope| {
        let first = scope.spawn(|| {
            database
                .request_fleet_retirement(GROUP, generation, &actual, FIRST, worker_fence, SPARE)
                .unwrap()
        });
        let second = scope.spawn(|| {
            database
                .request_fleet_retirement(GROUP, generation, &actual, SECOND, worker_fence, SPARE)
                .unwrap()
        });
        [first.join().unwrap(), second.join().unwrap()]
    });
    assert_ne!(accepted[0], accepted[1]);
    let requested = database.fleet_replacement(GROUP, &actual).unwrap();
    assert!(!requested.allows_idle_retirement());
    let retirement = requested.retirement.unwrap();
    assert!(
        database
            .request_fleet_retirement(
                GROUP,
                generation,
                &actual,
                &retirement.instance,
                worker_fence,
                SPARE
            )
            .unwrap()
    );
    assert!(
        database
            .start_replacement_request(GROUP, &actual, &retirement, 1000)
            .unwrap()
            .is_some()
    );
    assert!(
        database
            .start_replacement_request(GROUP, &actual, &retirement, 1200)
            .unwrap()
            .is_none()
    );
    assert!(
        database
            .settle_fleet_runtime(GROUP, generation, true)
            .unwrap()
            .is_none()
    );

    actual
        .members
        .retain(|member| member.id != retirement.instance);
    assert!(
        database
            .fleet_replacement(GROUP, &actual)
            .unwrap()
            .retirement
            .is_none()
    );
    assert!(
        database
            .start_replacement_request(GROUP, &actual, &retirement, 40000)
            .unwrap()
            .is_none()
    );
}

#[test]
fn retirement_can_recover_with_another_spare_or_cancel_before_an_aws_request_bp_dwb_3_7() {
    let dir = tempfile::tempdir().unwrap();
    let database = Database::open(&dir.path().join("fleet.sqlite"), CONFIG).unwrap();
    let mut actual = group();
    let generation = transition(&database, &actual);
    let initial_fence = NonZeroU32::new(7).unwrap();
    let replacement_fence = NonZeroU32::new(8).unwrap();
    prove(&database, generation, &member(FIRST, "1"), OLD);
    prove(&database, generation, &member(SPARE, "2"), NEW);
    drain(&database, initial_fence, FIRST);
    assert!(
        database
            .request_fleet_retirement(GROUP, generation, &actual, FIRST, initial_fence, SPARE)
            .unwrap()
    );
    let restored = WorkerRuntimeObservation {
        outcome: WorkerRuntimeOutcome::Rollback,
        observed_runtime_sha256: OLD.into(),
    };
    let worker = format!("ec2-{FIRST}");
    assert!(
        database
            .finish_worker_runtime_rollout(&worker, initial_fence, &restored)
            .unwrap()
            .is_some()
    );
    assert!(
        database
            .fleet_replacement(GROUP, &actual)
            .unwrap()
            .retirement
            .is_none()
    );

    drain(&database, replacement_fence, FIRST);
    assert!(
        database
            .request_fleet_retirement(GROUP, generation, &actual, FIRST, replacement_fence, SPARE)
            .unwrap()
    );
    let intent = database
        .fleet_replacement(GROUP, &actual)
        .unwrap()
        .retirement
        .unwrap();
    assert!(
        database
            .start_replacement_request(GROUP, &actual, &intent, 1000)
            .unwrap()
            .is_some()
    );
    assert!(
        database
            .finish_worker_runtime_rollout(&worker, replacement_fence, &restored)
            .is_err()
    );

    actual.members.retain(|member| member.id != SPARE);
    let alternate = member(OTHER_SPARE, "2");
    actual.members.push(alternate.clone());
    assert!(
        !database
            .request_fleet_retirement(
                GROUP,
                generation,
                &actual,
                FIRST,
                replacement_fence,
                OTHER_SPARE
            )
            .unwrap()
    );
    prove(&database, generation, &alternate, NEW);
    assert!(
        database
            .request_fleet_retirement(
                GROUP,
                generation,
                &actual,
                FIRST,
                replacement_fence,
                OTHER_SPARE
            )
            .unwrap()
    );
    let revised = database
        .fleet_replacement(GROUP, &actual)
        .unwrap()
        .retirement
        .unwrap();
    assert_eq!(revised.spare_instance, OTHER_SPARE);
    assert!(
        database
            .start_replacement_request(GROUP, &actual, &revised, 1500)
            .unwrap()
            .is_none()
    );
    assert!(
        database
            .start_replacement_request(GROUP, &actual, &revised, 32000)
            .unwrap()
            .is_some()
    );
}

fn request_retirement(database: &Database, actual: &Group, worker_fence: NonZeroU32) {
    let generation = transition(database, actual);
    prove(database, generation, &member(FIRST, "1"), OLD);
    prove(database, generation, &member(SPARE, "2"), NEW);
    drain(database, worker_fence, FIRST);
    assert!(
        database
            .request_fleet_retirement(GROUP, generation, actual, FIRST, worker_fence, SPARE)
            .unwrap()
    );
}

#[tokio::test]
async fn stale_spare_observation_cannot_start_an_aws_retirement_bp_dwb_3_7() {
    let dir = tempfile::tempdir().unwrap();
    let database = Database::open(&dir.path().join("fleet.sqlite"), CONFIG).unwrap();
    let actual = group();
    request_retirement(&database, &actual, NonZeroU32::new(7).unwrap());
    let intent = database
        .fleet_replacement(GROUP, &actual)
        .unwrap()
        .retirement
        .unwrap();
    let slots = Slots::Sqlite(database.clone());
    let _reconcile = slots.exclusive(RECONCILE_GATE).unwrap().unwrap();
    let calls = Cell::new(0);
    let mut missing = group();
    missing.members.retain(|member| member.id != SPARE);
    dispatch_replacement(
        &slots,
        GROUP,
        3,
        &intent,
        async {
            assert!(!database.gate(RECONCILE_GATE).unwrap());
            assert!(!database.gate(&format!("ec2-{SPARE}")).unwrap());
            Ok(missing)
        },
        async {
            calls.set(calls.get() + 1);
            Ok(RetirementRequestOutcome::Accepted)
        },
    )
    .await
    .unwrap();
    assert_eq!(calls.get(), 0);
    dispatch_replacement(&slots, GROUP, 3, &intent, async { Ok(actual) }, async {
        assert!(!database.gate(&format!("ec2-{SPARE}")).unwrap());
        calls.set(calls.get() + 1);
        Ok(RetirementRequestOutcome::Accepted)
    })
    .await
    .unwrap();
    assert_eq!(calls.get(), 1);
}

#[tokio::test]
async fn a_rejection_during_a_short_database_lock_is_not_lost() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fleet.sqlite");
    let database = Database::open(&path, CONFIG).unwrap();
    request_retirement(&database, &group(), NonZeroU32::new(7).unwrap());
    let retirement = || {
        let replacement = database.fleet_replacement(GROUP, &group()).unwrap();
        replacement.retirement.unwrap()
    };
    let intent = retirement();
    let slots = Slots::Sqlite(database.clone());
    let _reconcile = slots.exclusive(RECONCILE_GATE).unwrap().unwrap();
    dispatch_replacement(&slots, GROUP, 3, &intent, async { Ok(group()) }, async {
        let other = rusqlite::Connection::open(&path)?;
        other.execute_batch("BEGIN IMMEDIATE")?;
        std::thread::spawn(move || {
            // Longer than one write waits.
            std::thread::sleep(Duration::from_secs(2));
            drop(other);
        });
        Ok(RetirementRequestOutcome::Rejected)
    })
    .await
    .unwrap();
    assert!(retirement().definitively_rejected);
}

#[tokio::test]
async fn stop_cancels_a_definite_rejection_but_keeps_ambiguous_retirement_fenced_bp_dwb_3_7() {
    for rejected in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let database = Database::open(&dir.path().join("fleet.sqlite"), CONFIG).unwrap();
        let worker_fence = NonZeroU32::new(7).unwrap();
        let fleet_fence = NonZeroU32::new(2).unwrap();
        request_retirement(&database, &group(), worker_fence);
        let intent = database
            .fleet_replacement(GROUP, &group())
            .unwrap()
            .retirement
            .unwrap();
        let slots = Slots::Sqlite(database.clone());
        let _reconcile = slots.exclusive(RECONCILE_GATE).unwrap().unwrap();
        let sent = dispatch_replacement(&slots, GROUP, 3, &intent, async { Ok(group()) }, async {
            if rejected {
                Ok(RetirementRequestOutcome::Rejected)
            } else {
                Err(anyhow::anyhow!("provider reply was lost"))
            }
        })
        .await;
        assert_eq!(sent.is_ok(), rejected);
        let durable = database
            .fleet_replacement(GROUP, &group())
            .unwrap()
            .retirement
            .unwrap();
        assert_eq!(durable.definitively_rejected, rejected);
        assert_eq!(
            database
                .fleet_retirement_rejected(GROUP, fleet_fence, FIRST, worker_fence)
                .unwrap(),
            rejected
        );
        for (fleet, instance, worker) in [
            (NonZeroU32::MIN, FIRST, worker_fence),
            (fleet_fence, SECOND, worker_fence),
            (fleet_fence, FIRST, NonZeroU32::MIN),
        ] {
            assert!(
                !database
                    .fleet_retirement_rejected(GROUP, fleet, instance, worker)
                    .unwrap()
            );
        }
        let later = database
            .start_replacement_request(GROUP, &group(), &durable, i64::MAX)
            .unwrap();
        if rejected {
            assert!(later.is_none());
        } else {
            // This later rejection is about the retry, not the earlier lost reply.
            database
                .reject_replacement_request(GROUP, &durable, later.unwrap())
                .unwrap();
        }
        let restored = WorkerRuntimeObservation {
            outcome: WorkerRuntimeOutcome::Rollback,
            observed_runtime_sha256: OLD.into(),
        };
        let stop = database.finish_worker_runtime_rollout(
            &format!("ec2-{FIRST}"),
            worker_fence,
            &restored,
        );
        if rejected {
            assert!(stop.unwrap().is_some());
            assert!(
                database
                    .fleet_replacement(GROUP, &group())
                    .unwrap()
                    .retirement
                    .is_none()
            );
            assert!(
                !database
                    .fleet_retirement_rejected(GROUP, fleet_fence, FIRST, worker_fence)
                    .unwrap()
            );
        } else {
            assert!(stop.is_err());
            assert!(
                database
                    .fleet_replacement(GROUP, &group())
                    .unwrap()
                    .retirement
                    .is_some()
            );
        }
    }
}
