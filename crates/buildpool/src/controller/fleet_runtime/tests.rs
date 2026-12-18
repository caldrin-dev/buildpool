use super::{Database, FleetRuntimePlan};
use crate::{
    aws::{LaunchTemplate, Member},
    fleet::FleetMembership,
};
use std::num::NonZeroU32;

const CONFIG: &str = r#"
default_platform = "linux/amd64"
[aws]
region = "us-east-2"
[[aws.fleets]]
name = "builds"
group = "builds-group"
market = "on-demand"
platform = "linux/amd64"
slots_per_instance = 1
max_instances = 2
"#;
const UNRELATED_POOL: &str = r#"
default_platform = "linux/amd64"
[[workers]]
name = "local"
provider = "mac"
platform = "linux/amd64"
slots = 1
"#;
const GROUP: &str = "builds-group";
const OLD: &str = "1111111111111111111111111111111111111111111111111111111111111111";
const NEW: &str = "2222222222222222222222222222222222222222222222222222222222222222";
const OTHER: &str = "3333333333333333333333333333333333333333333333333333333333333333";

fn member(id: &str, version: &str) -> (String, Member, FleetMembership) {
    let launch_template = Some(LaunchTemplate {
        id: "lt-12345678".into(),
        version: version.into(),
    });
    (
        format!("ec2-{id}"),
        Member {
            id: id.into(),
            in_service: true,
            launch_template: launch_template.clone(),
        },
        FleetMembership {
            group: GROUP.into(),
            launch_template,
        },
    )
}

fn enroll(database: &Database, members: &[Member]) {
    let plan = FleetRuntimePlan {
        current_runtime_sha256: OLD.into(),
        candidate_runtime_sha256: None,
    };
    assert!(
        database
            .start_fleet_runtime(GROUP, NonZeroU32::MIN, &plan, members)
            .unwrap()
            .is_some()
    );
}

#[test]
fn enrolling_a_fleet_cannot_downgrade_the_pull_job_schema() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(&directory.path().join("fleet.sqlite"), CONFIG).unwrap();
    let ticket = crate::controller::pull::LocalTicket {
        handle: "local".into(),
        digest: "digest".into(),
        platform: "linux/arm64".into(),
        wait_ms: 1_000,
        egress: None,
    };
    db.submit_local("pull:studio", &ticket, None).unwrap();
    enroll(&db, &[]);
    let version: u32 = db
        .read(|conn| Ok(conn.query_row("PRAGMA user_version", [], |row| row.get(0))?))
        .unwrap();
    assert_eq!(version, 3);
}

#[test]
fn enrolled_fleet_requires_live_identity_at_lease_time_bp_dwb_3_3() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fleet.sqlite");
    let database = Database::open(&path, CONFIG).unwrap();
    let (worker, healthy, membership) = member("i-00000001", "1");
    let lease = database
        .lease_for_worker(&worker, 1, &[], Some(&membership))
        .unwrap()
        .unwrap();
    database.release_slot(&worker, lease).unwrap();
    enroll(&database, std::slice::from_ref(&healthy));
    assert!(
        database
            .lease_for_worker(&worker, 1, &[], Some(&membership))
            .unwrap()
            .is_none()
    );
    assert!(database.lease(&worker, 1, &[]).unwrap().is_none());
    let (new_worker, joining, new_membership) = member("i-00000002", "1");
    assert!(
        database
            .lease_for_worker(&new_worker, 1, &[], Some(&new_membership))
            .unwrap()
            .is_none()
    );
    let expected = joining.launch_template.as_ref().unwrap();
    let wrong = LaunchTemplate {
        version: "2".into(),
        ..expected.clone()
    };
    let mut not_ready = joining.clone();
    not_ready.in_service = false;
    for (member, launch, runtime) in [
        (&joining, expected, OTHER),
        (&joining, &wrong, OLD),
        (&not_ready, expected, OLD),
    ] {
        assert!(
            !database
                .approve_fleet_member(GROUP, NonZeroU32::MIN, member, launch, runtime)
                .unwrap()
        );
    }
    assert!(
        database
            .approve_fleet_member(GROUP, NonZeroU32::MIN, &joining, expected, OLD)
            .unwrap()
    );
    drop(database);
    let database = Database::open(&path, CONFIG).unwrap();
    assert!(
        database
            .lease_for_worker(&new_worker, 1, &[], Some(&new_membership))
            .unwrap()
            .is_some()
    );
    let changed = FleetMembership {
        launch_template: Some(wrong),
        ..new_membership
    };
    assert!(
        database
            .lease_for_worker(&new_worker, 2, &[], Some(&changed))
            .unwrap()
            .is_none()
    );
    let version: u32 = database
        .read(|conn| Ok(conn.query_row("PRAGMA user_version", [], |row| row.get(0))?))
        .unwrap();
    assert_eq!(version, 2);
    assert!(
        database
            .replace_config(1, UNRELATED_POOL)
            .unwrap()
            .is_none()
    );
}

#[test]
fn fleet_transition_preserves_approved_leases_until_commit_or_rollback_bp_dwb_3_3() {
    for activate in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let database = Database::open(&directory.path().join("fleet.sqlite"), CONFIG).unwrap();
        let (old, old_member, old_scope) = member("i-00000001", "1");
        let (new, new_member, new_scope) = member("i-00000002", "2");
        enroll(&database, std::slice::from_ref(&old_member));
        assert!(
            database
                .approve_fleet_member(
                    GROUP,
                    NonZeroU32::MIN,
                    &old_member,
                    old_member.launch_template.as_ref().unwrap(),
                    OLD
                )
                .unwrap()
        );
        let generation = NonZeroU32::new(2).unwrap();
        let plan = FleetRuntimePlan {
            current_runtime_sha256: OLD.into(),
            candidate_runtime_sha256: Some(NEW.into()),
        };
        assert!(
            database
                .start_fleet_runtime(GROUP, generation, &plan, &[])
                .unwrap()
                .is_some()
        );
        assert!(
            !database
                .approve_fleet_member(
                    GROUP,
                    NonZeroU32::MIN,
                    &new_member,
                    new_member.launch_template.as_ref().unwrap(),
                    NEW
                )
                .unwrap()
        );
        assert!(
            database
                .approve_fleet_member(
                    GROUP,
                    generation,
                    &new_member,
                    new_member.launch_template.as_ref().unwrap(),
                    NEW
                )
                .unwrap()
        );
        let old_lease = database
            .lease_for_worker(&old, 1, &[], Some(&old_scope))
            .unwrap()
            .unwrap();
        let new_lease = database
            .lease_for_worker(&new, 1, &[], Some(&new_scope))
            .unwrap()
            .unwrap();
        assert!(
            database
                .settle_fleet_runtime(GROUP, generation, activate)
                .unwrap()
                .is_none()
        );
        let (admitted, rejected, scope) = if activate {
            database.release_slot(&old, old_lease).unwrap();
            database.release_slot(&new, new_lease).unwrap();
            ((new, new_scope), old, old_scope)
        } else {
            database.release_slot(&new, new_lease).unwrap();
            database.release_slot(&old, old_lease).unwrap();
            ((old, old_scope), new, new_scope)
        };
        assert!(
            database
                .settle_fleet_runtime(GROUP, generation, activate)
                .unwrap()
                .is_some()
        );
        assert!(
            database
                .lease_for_worker(&admitted.0, 1, &[], Some(&admitted.1))
                .unwrap()
                .is_some()
        );
        assert!(
            database
                .lease_for_worker(&rejected, 1, &[], Some(&scope))
                .unwrap()
                .is_none()
        );
    }
}
