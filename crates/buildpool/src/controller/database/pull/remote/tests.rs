use super::*;
use crate::{
    Outcome, Timing,
    controller::{database::tests::CONFIG, pull::Completion},
    slots::Slots,
};
use std::path::Path;

const WORKER: &str = "pull:studio-aws";
const EC2: &str = "ec2-i-0123456789abcdef0";
const PLATFORM: &str = "linux/amd64";

fn ticket() -> LocalTicket {
    LocalTicket {
        handle: "h".into(),
        digest: "d".into(),
        platform: PLATFORM.into(),
        wait_ms: 600_000,
    }
}

fn poll(session: &str) -> Poll {
    Poll {
        session: session.into(),
        nonce: "n".into(),
        slot: 1,
        platform: PLATFORM.into(),
        remote: true,
    }
}

fn offer() -> Offer {
    Offer {
        worker: EC2.into(),
        slots: 2,
        fleet: None,
        host: "buildpool-i-0123456789abcdef0.tail1.ts.net".into(),
        port: 1234,
        per_slot_ports: true,
        market: Market::Spot,
        slot_resources: None,
    }
}

fn open(path: &Path) -> Database {
    Database::open(&path.join("controller.sqlite"), CONFIG).unwrap()
}

fn ec2_leases(db: &Database) -> Vec<(u16, Option<i64>)> {
    db.read(|conn| {
        let mut stmt = conn.prepare("SELECT slot,job_id FROM leases WHERE worker=?1")?;
        Ok(stmt
            .query_map([EC2], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?)
    })
    .unwrap()
}

fn all_leases(db: &Database) -> i64 {
    db.read(|conn| Ok(conn.query_row("SELECT count(*) FROM leases", [], |row| row.get(0))?))
        .unwrap()
}

fn claim(db: &Database, session: &str, offers: &[Offer]) -> Option<Lease> {
    db.claim_remote_pull(WORKER, &poll(session), 8, offers, now_ms)
        .unwrap()
}

fn status(db: &Database, id: i64) -> String {
    db.read(|conn| {
        Ok(
            conn.query_row("SELECT status FROM jobs WHERE id=?1", [id], |row| {
                row.get(0)
            })?,
        )
    })
    .unwrap()
}

#[test]
fn queued_aws_tickets_are_demand_and_a_claim_leases_the_ec2_slot() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let id = db
        .submit_local(WORKER, &ticket(), Some(Market::Spot))
        .unwrap();
    let demand = db.pending().unwrap();
    assert_eq!(demand.len(), 1);
    assert_eq!(demand[0].provider, Some(crate::Provider::Aws));
    assert!(demand[0].spot && demand[0].platform == PLATFORM);
    assert!(db.pull_waiting(WORKER, PLATFORM).unwrap());
    // A local claim never takes an AWS ticket, and no ready worker means no lease.
    let mut local = poll("a".repeat(64).as_str());
    local.remote = false;
    assert!(db.claim_pull(WORKER, &local, 8, now_ms).unwrap().is_none());
    assert!(claim(&db, "b", &[]).is_none());
    // A draining worker is skipped exactly as controller admission skips it.
    Slots::Sqlite(db.clone()).mark_draining(EC2).unwrap();
    assert!(claim(&db, "c", &[offer()]).is_none());
    db.clear_draining(EC2).unwrap();

    let lease = claim(&db, "d", &[offer()]).unwrap();
    let remote = lease.remote.clone().unwrap();
    assert_eq!((lease.job_id, remote.worker.as_str()), (id, EC2));
    assert_eq!(
        remote.endpoint,
        "tcp://buildpool-i-0123456789abcdef0.tail1.ts.net:1234"
    );
    assert_eq!(ec2_leases(&db), [(1, Some(id))]);
    assert!(db.pending().unwrap().is_empty());
    assert!(!db.pull_waiting(WORKER, PLATFORM).unwrap());
    // A lost reply replays the same placement without a second slot.
    assert_eq!(claim(&db, "d", &[offer()]), Some(lease.clone()));
    assert_eq!(ec2_leases(&db).len(), 1);

    assert!(db.renew_pull(WORKER, &lease, now_ms).unwrap());
    let completion = Completion {
        lease,
        exit_code: Some(0),
        timing: Timing::default(),
    };
    assert!(db.complete_pull(WORKER, &completion, now_ms).unwrap());
    assert_eq!(all_leases(&db), 0);
    let attempt = &db.attempts(id).unwrap()[0];
    assert_eq!(attempt.provider, Some(crate::Provider::Aws));
    assert_eq!(attempt.worker.as_deref(), Some(EC2));
    assert_eq!(attempt.market, Some(Market::Spot));
    assert_eq!(attempt.outcome, Outcome::Passed);
}

#[test]
fn a_changed_placement_or_lost_ec2_lease_is_not_renewed() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    db.submit_local(WORKER, &ticket(), Some(Market::OnDemand))
        .unwrap();
    let lease = claim(&db, "a", &[offer()]).unwrap();
    let mut moved = lease.clone();
    moved.remote.as_mut().unwrap().slot = 2;
    assert!(!db.renew_pull(WORKER, &moved, now_ms).unwrap());
    let mut local = lease.clone();
    local.remote = None;
    assert!(!db.renew_pull(WORKER, &local, now_ms).unwrap());
    db.release_slot(EC2, 1).unwrap();
    assert!(!db.renew_pull(WORKER, &lease, now_ms).unwrap());
}

#[test]
fn an_interruption_fails_renewal_and_expiry_frees_both_slots() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let id = db
        .submit_local(WORKER, &ticket(), Some(Market::Spot))
        .unwrap();
    let lease = claim(&db, "a", &[offer()]).unwrap();
    Slots::Sqlite(db.clone()).mark_draining(EC2).unwrap();
    assert!(!db.renew_pull(WORKER, &lease, now_ms).unwrap());
    db.expire_pull(now_ms).unwrap();
    assert_eq!(status(&db, id), "interrupted");
    assert_eq!(all_leases(&db), 0);
    let completion = Completion {
        lease,
        exit_code: Some(0),
        timing: Timing::default(),
    };
    assert!(!db.complete_pull(WORKER, &completion, now_ms).unwrap());
}

#[test]
fn lost_renewals_cancellation_and_restart_free_the_ec2_slot() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let late = || now_ms() + crate::controller::pull::LEASE_MS + 1;

    let expired = db
        .submit_local(WORKER, &ticket(), Some(Market::Spot))
        .unwrap();
    let lease = claim(&db, "a", &[offer()]).unwrap();
    assert!(!db.renew_pull(WORKER, &lease, late).unwrap());
    db.expire_pull(late).unwrap();
    assert_eq!(status(&db, expired), "interrupted");
    assert_eq!(all_leases(&db), 0);

    let mut cancelled = ticket();
    cancelled.handle = "c".into();
    let id = db
        .submit_local(WORKER, &cancelled, Some(Market::Spot))
        .unwrap();
    let lease = claim(&db, "b", &[offer()]).unwrap();
    db.local_job(WORKER, &cancelled, true).unwrap().unwrap();
    assert!(!db.renew_pull(WORKER, &lease, now_ms).unwrap());
    let completion = Completion {
        lease,
        exit_code: None,
        timing: Timing::default(),
    };
    assert!(!db.complete_pull(WORKER, &completion, now_ms).unwrap());
    assert_eq!(status(&db, id), "cancelled");
    assert_eq!(all_leases(&db), 0);

    let mut restarted = ticket();
    restarted.handle = "r".into();
    let id = db
        .submit_local(WORKER, &restarted, Some(Market::Spot))
        .unwrap();
    claim(&db, "c", &[offer()]).unwrap();
    assert_eq!(ec2_leases(&db), [(1, Some(id))]);
    drop(db);
    let db = open(dir.path());
    assert_eq!(status(&db, id), "interrupted");
    assert_eq!(all_leases(&db), 0);
    // The old session can never be awarded again.
    assert!(claim(&db, "c", &[offer()]).is_none());
}

#[test]
fn an_existing_database_gains_the_placement_columns() {
    let dir = tempfile::tempdir().unwrap();
    drop(open(dir.path()));
    let conn = rusqlite::Connection::open(dir.path().join("controller.sqlite")).unwrap();
    conn.execute_batch(
        "ALTER TABLE pull_jobs DROP COLUMN remote; ALTER TABLE pull_jobs DROP COLUMN market;",
    )
    .unwrap();
    drop(conn);
    let db = open(dir.path());
    db.submit_local(WORKER, &ticket(), Some(Market::Spot))
        .unwrap();
    assert!(claim(&db, "a", &[offer()]).is_some());
}
