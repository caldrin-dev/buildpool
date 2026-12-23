use super::*;
use crate::{
    Outcome, Timing,
    controller::{database::tests::CONFIG, pull::Completion},
    slots::Slots,
};
use serde_json::json;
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
        egress: None,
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
        host: "buildpool-i-0123456789abcdef0.tail1.ts.net".into(),
        target: serde_json::from_value(json!({
            "id": "i-0123456789abcdef0", "market": "spot", "port": 1234
        }))
        .unwrap(),
    }
}

#[test]
fn a_normal_completion_needs_no_drain_verification_under_rollout() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    db.submit_local(WORKER, &ticket(), Some(Market::Spot))
        .unwrap();
    let lease = claim(&db, "a", &[offer()]).unwrap();
    let mut other = ticket();
    other.handle = "o".into();
    db.submit_local(WORKER, &other, Some(Market::Spot)).unwrap();
    let mut second = poll("b");
    second.slot = 2;
    let (job, ..) = db.pull_waiting(WORKER, PLATFORM).unwrap().unwrap();
    db.claim_remote_pull(
        WORKER,
        8,
        &second,
        Admission::open(8),
        Some((job, &[offer()])),
        now_ms,
    )
    .unwrap()
    .unwrap();
    roll_out(&db);
    let completion = Completion {
        lease,
        exit_code: Some(0),
        timing: Timing::default(),
        engine: None,
        cut: None,
    };
    assert!(db.complete_pull(WORKER, &completion, now_ms).unwrap());
    assert!(!needs_drain_verification(&db));
    // An expired lease stays unconfirmed.
    db.expire_pull(|| now_ms() + crate::controller::pull::LEASE_MS + 1)
        .unwrap();
    assert!(needs_drain_verification(&db));
}

#[test]
fn a_claim_that_cannot_be_handed_out_fails_and_frees_both_slots_unconfirmed() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let id = db
        .submit_local(WORKER, &ticket(), Some(Market::Spot))
        .unwrap();
    let lease = claim(&db, "a", &[offer()]).unwrap();
    // The agent's slot and the EC2 slot.
    assert_eq!(all_leases(&db), 2);
    roll_out(&db);
    assert!(db.fail_pull(WORKER, &lease, "no signer", now_ms).unwrap());
    assert_eq!(all_leases(&db), 0);
    let job = db.job(id).unwrap().unwrap();
    assert_eq!(job.status, "failed");
    assert_eq!(job.error.as_deref(), Some("no signer"));
    let attempts = db.attempts(id).unwrap();
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].outcome, Outcome::InfrastructureError);
    assert_eq!(attempts[0].worker.as_deref(), Some(EC2));
    // No agent reported the slot clean, so the rollout must verify it.
    assert!(needs_drain_verification(&db));
    // The lease is spent.
    assert!(!db.fail_pull(WORKER, &lease, "again", now_ms).unwrap());
    assert!(!db.renew_pull(WORKER, &lease, now_ms).unwrap());
}

/// Pauses the EC2 worker for a runtime rollout.
fn roll_out(db: &Database) {
    db.transaction(|tx| {
        tx.execute_batch(&format!(
            "INSERT INTO worker_maintenance(worker,generation,paused_ms) VALUES('{EC2}',1,1);
             INSERT INTO worker_runtime_rollout(worker,generation,previous_runtime_sha256,
                 expected_runtime_sha256) VALUES('{EC2}',1,'a','b');"
        ))?;
        Ok(())
    })
    .unwrap();
}

fn needs_drain_verification(db: &Database) -> bool {
    db.read(|conn| {
        Ok(conn.query_row(
            "SELECT requires_drain_verification FROM worker_runtime_rollout WHERE worker=?1",
            [EC2],
            |row| row.get(0),
        )?)
    })
    .unwrap()
}

#[test]
fn waiting_demand_keeps_its_market_and_age_and_is_capped_per_identity() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    db.submit_local(WORKER, &ticket(), Some(Market::Spot))
        .unwrap();
    let submitted = now_ms() - 120_000;
    db.transaction(|tx| {
        tx.execute("UPDATE jobs SET submitted_ms=?1", [timestamp_ms(submitted)])?;
        Ok(())
    })
    .unwrap();
    let (_, waiting, egress) = db.pull_waiting(WORKER, PLATFORM).unwrap().unwrap();
    assert!(waiting.spot && waiting.age_seconds() >= 120);
    assert_eq!(waiting.submitted_ms, submitted);
    // The ticket asks for no egress, so a controller without a signer serves it.
    assert!(!egress);
    // No agent has polled yet, so nothing scales.
    assert!(db.pending().unwrap().is_empty());
    let mut second = ticket();
    second.handle = "s".into();
    db.submit_local(WORKER, &second, Some(Market::Spot))
        .unwrap();
    db.claim_remote_pull(WORKER, 1, &poll("p"), Admission::open(8), None, now_ms)
        .unwrap();
    assert_eq!(db.pending().unwrap().len(), 1);
    db.claim_remote_pull(WORKER, 2, &poll("q"), Admission::open(8), None, now_ms)
        .unwrap();
    assert_eq!(db.pending().unwrap().len(), 2);
}

#[test]
fn reconciliation_fences_only_pull_leases_on_departed_workers() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    db.submit_local(WORKER, &ticket(), Some(Market::Spot))
        .unwrap();
    let lease = claim(&db, "a", &[offer()]).unwrap();
    db.fence_departed_pull(&[EC2.into()]).unwrap();
    db.fence_remote_pull("ec2-i-00000000000000009").unwrap();
    assert!(db.renew_pull(WORKER, &lease, now_ms).unwrap());
    db.fence_departed_pull(&[]).unwrap();
    assert!(!db.renew_pull(WORKER, &lease, now_ms).unwrap());
}

#[test]
fn a_misconfigured_offer_is_skipped() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    db.submit_local(WORKER, &ticket(), Some(Market::Spot))
        .unwrap();
    let mut bad = offer();
    bad.worker = "ec2-i-00000000000000009".into();
    bad.target.port = u16::MAX;
    bad.target.slot_resources = Some(crate::SlotResources {
        cpus: 4.try_into().unwrap(),
        memory_mib: 7168.try_into().unwrap(),
    });
    let lease = claim(&db, "a", &[bad, offer()]).unwrap();
    assert_eq!(lease.remote.unwrap().worker, EC2);
}

#[test]
fn a_gate_or_maintenance_pause_blocks_a_claim() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    db.submit_local(WORKER, &ticket(), Some(Market::Spot))
        .unwrap();
    assert!(db.gate(EC2).unwrap());
    assert!(claim(&db, "a", &[offer()]).is_none());
    db.transaction(|tx| {
        tx.execute_batch(&format!(
            "DELETE FROM gates; INSERT INTO worker_maintenance(worker,generation,paused_ms)
             VALUES('{EC2}',1,1);"
        ))?;
        Ok(())
    })
    .unwrap();
    assert!(claim(&db, "b", &[offer()]).is_none());
    // A push lease skips the slot a pull claim holds.
    db.transaction(|tx| {
        tx.execute_batch("DELETE FROM worker_maintenance")?;
        Ok(())
    })
    .unwrap();
    claim(&db, "c", &[offer()]).unwrap();
    assert_eq!(db.lease_for_worker(EC2, 2, &[], None).unwrap(), Some(2));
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

/// Claims as the server does: offers are made for the ticket `pull_waiting` chose.
fn claim(db: &Database, session: &str, offers: &[Offer]) -> Option<Lease> {
    let waiting = db.pull_waiting(WORKER, PLATFORM).unwrap();
    let waiting = waiting.map(|(job, ..)| (job, offers));
    db.claim_remote_pull(
        WORKER,
        8,
        &poll(session),
        Admission::open(8),
        waiting,
        now_ms,
    )
    .unwrap()
}

#[test]
fn demand_excludes_running_leases_and_stops_when_agents_stop_polling() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    for handle in ["a", "b", "c"] {
        let mut queued = ticket();
        queued.handle = handle.into();
        db.submit_local(WORKER, &queued, Some(Market::Spot))
            .unwrap();
    }
    let (job, ..) = db.pull_waiting(WORKER, PLATFORM).unwrap().unwrap();
    db.claim_remote_pull(
        WORKER,
        2,
        &poll("p"),
        Admission::open(8),
        Some((job, &[offer()])),
        now_ms,
    )
    .unwrap()
    .unwrap();
    let demand = |now: u64| db.read(|conn| pending_remote(conn, false, now)).unwrap();
    // Two agent slots, one holding a lease: one of two queued tickets is demand.
    assert_eq!(demand(now_ms()).len(), 1);
    assert!(demand(now_ms() + POLL_FRESH_MS + 1).is_empty());
}

#[test]
fn a_claim_takes_only_the_ticket_its_offers_were_made_for() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let first = db
        .submit_local(WORKER, &ticket(), Some(Market::Spot))
        .unwrap();
    let mut other = ticket();
    other.handle = "o".into();
    let second = db.submit_local(WORKER, &other, Some(Market::Spot)).unwrap();
    // Offers made for the second ticket while the first is still the oldest.
    let stale = Some((second, &[offer()][..]));
    assert!(
        db.claim_remote_pull(WORKER, 8, &poll("a"), Admission::open(8), stale, now_ms)
            .unwrap()
            .is_none()
    );
    assert!(ec2_leases(&db).iter().all(|(_, job)| job.is_none()));
    assert_eq!(status(&db, first), "queued");
    assert_eq!(status(&db, second), "queued");
    assert_eq!(claim(&db, "b", &[offer()]).unwrap().job_id, first);
}

#[test]
fn a_poll_whose_agent_has_gone_leases_no_ec2_slot_and_its_retry_does() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let id = db
        .submit_local(WORKER, &ticket(), Some(Market::Spot))
        .unwrap();
    let offers = [offer()];
    let attempt = |admission| {
        db.claim_remote_pull(
            WORKER,
            8,
            &poll("a"),
            admission,
            Some((id, &offers)),
            now_ms,
        )
        .unwrap()
    };
    let abandoned = Admission::open(8);
    abandoned.caller_gone.cancel();
    assert!(attempt(abandoned).is_none());
    assert_eq!(status(&db, id), "queued");
    assert_eq!(all_leases(&db), 0);
    assert_eq!(attempt(Admission::open(8)).unwrap().job_id, id);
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
    assert!(claim(&db, "z", &[]).is_none());
    let demand = db.pending().unwrap();
    assert_eq!(demand.len(), 1);
    assert_eq!(demand[0].provider, Some(crate::Provider::Aws));
    assert!(demand[0].spot && demand[0].platform == PLATFORM);
    assert!(db.pull_waiting(WORKER, PLATFORM).unwrap().is_some());
    // A local claim never takes an AWS ticket, and no ready worker means no lease.
    let mut local = poll("a".repeat(64).as_str());
    local.remote = false;
    assert!(
        db.claim_pull(WORKER, &local, Admission::open(8), now_ms)
            .unwrap()
            .is_none()
    );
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
    assert!(db.pull_waiting(WORKER, PLATFORM).unwrap().is_none());
    // A lost reply replays the same placement without a second slot.
    assert_eq!(claim(&db, "d", &[offer()]), Some(lease.clone()));
    assert_eq!(ec2_leases(&db).len(), 1);

    assert!(db.renew_pull(WORKER, &lease, now_ms).unwrap());
    let completion = Completion {
        lease,
        exit_code: Some(0),
        timing: Timing::default(),
        engine: None,
        cut: None,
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
        engine: None,
        cut: None,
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
        engine: None,
        cut: None,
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
    // Its agent may still run the job, so a restart frees it no sooner.
    let db = open(dir.path());
    assert_eq!(ec2_leases(&db), [(1, Some(id))]);
    db.expire_pull(late).unwrap();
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
