//! The listener's boundary for controller-signed egress on leased AWS slots.
use super::*;
use crate::{
    controller::{Offer, server::tests::test_state_with_config},
    job::{Network, Networks},
};
use std::time::Duration;

const TIMEOUT: Duration = Duration::from_secs(600);

fn network() -> Networks {
    Networks {
        run: Network::None {},
        build: Network::Allow {
            hosts: vec!["index.crates.io".into()],
        },
    }
}

pub(super) fn ticket() -> LocalTicket {
    LocalTicket {
        handle: "1".repeat(64),
        digest: "2".repeat(64),
        platform: "linux/arm64".into(),
        wait_ms: 60_000,
        egress: crate::egress::request(&network(), TIMEOUT).unwrap(),
    }
}

pub(super) fn poll() -> Poll {
    Poll {
        session: "3".repeat(64),
        nonce: "4".repeat(64),
        slot: 1,
        platform: "linux/arm64".into(),
        remote: true,
    }
}

/// One EC2 slot, as capacity would offer it.
pub(super) fn offer() -> Offer {
    Offer {
        worker: "ec2-i-0123456789abcdef0".into(),
        slots: 1,
        host: "buildpool-i-0123456789abcdef0.tail.ts.net".into(),
        target: serde_json::from_value(serde_json::json!({
            "id": "i-0123456789abcdef0", "market": "on-demand", "port": 1234
        }))
        .unwrap(),
    }
}

/// A controller with an egress signing key kept outside its workspace.
pub(super) fn signing_state(root: &std::path::Path, keys: &tempfile::TempDir) -> App {
    let key = crate::egress::tests::fixture(keys.path()).signing_key;
    let config = format!(
        "default_platform = 'linux/amd64'\n[[workers]]\nname = 'engine'\nprovider = 'mac'\n\
         platform = 'linux/amd64'\nslots = 1\n[egress]\nsigning_key = '{}'\n",
        key.display()
    );
    test_state_with_config(root, &config)
}

/// Serve one identity with `placement`; returns its worker and submit clients.
async fn serve_identity(app: &App, placement: Placement) -> (PullClient, PullClient) {
    let mut config = policy();
    config.workers[0].placement = placement;
    let bound = config.bind(&app.token, None, None).await.unwrap();
    let address = bound.socket.local_addr().unwrap();
    tokio::spawn(serve(app.clone(), Some(bound), app.shutdown.clone()));
    let client = |token: &str| PullClient::new(&format!("http://{address}"), token).unwrap();
    (client(&"a".repeat(64)), client(&"b".repeat(64)))
}

#[tokio::test]
async fn a_leased_aws_slot_carries_egress_signed_for_its_job() {
    let dir = tempfile::tempdir().unwrap();
    let keys = tempfile::tempdir().unwrap();
    let app = signing_state(dir.path(), &keys);
    let (worker, submitter) = serve_identity(&app, Placement::Aws).await;
    let job = submitter.submit(&ticket()).await.unwrap();
    // Claim the EC2 slot as capacity would, then let the agent's poll
    // collect the lease through the listener.
    app.database
        .direct()
        .claim_remote_pull(
            "pull:studio",
            1,
            &poll(),
            Admission::open(8),
            Some((job, &[offer()][..])),
            now_ms,
        )
        .unwrap()
        .unwrap();
    let lease = worker.poll(&poll()).await.unwrap().unwrap();
    assert_eq!(lease.job_id, job);
    let grant = lease.egress.unwrap();
    assert!(grant.run.is_none() && grant.build.is_some());
    let pinned = crate::egress::tests::pinned();
    let accept = |grant, job: &str| {
        let instance = "i-0123456789abcdef0";
        crate::egress::accept(grant, Some(&pinned), instance, &network(), job, 1, TIMEOUT)
    };
    accept(&grant, &job.to_string()).unwrap();
    // The tokens name this job only.
    assert!(accept(&grant, "999").is_err());
    // A replayed poll gets the same tokens: bound to the leased EC2 worker, with
    // an expiry that counts from the claim, not from the poll.
    let db = app.database.direct();
    let claimed = i64::try_from(now_ms()).unwrap() / 1000 - 300;
    db.transaction(|tx| {
        let ms = claimed * 1000;
        tx.execute("UPDATE jobs SET started_ms=?1 WHERE id=?2", (ms, job))?;
        Ok(())
    })
    .unwrap();
    let replayed = worker.poll(&poll()).await.unwrap().unwrap();
    assert_eq!(replayed.job_id, job);
    let grant = replayed.egress.as_ref().unwrap();
    accept(grant, &job.to_string()).unwrap();
    let key = ed25519_dalek::SigningKey::from_bytes(&[9; 32]).verifying_key();
    let token = grant.build.as_ref().unwrap();
    let claims = crate::egress_token::verify(token, &key, 0).unwrap();
    assert_eq!(claims.worker.as_deref(), Some("i-0123456789abcdef0"));
    // The timeout, 15 minutes of setup and 5 of grace.
    assert_eq!(
        claims.expires_at,
        u64::try_from(claimed).unwrap() + 600 + 900 + 300
    );
    // The lease, tokens included, still fits renewal and completion bodies.
    assert!(worker.renew(&replayed).await.unwrap());
    app.shutdown.cancel();
}

#[tokio::test]
async fn a_claim_without_a_signer_fails_its_job_instead_of_every_poll() {
    let dir = tempfile::tempdir().unwrap();
    let app = test_state(dir.path());
    let (worker, _) = serve_identity(&app, Placement::Aws).await;
    // Queued before the signer was removed, so the listener's 422 never ran.
    let job = app
        .database
        .direct()
        .submit_local("pull:studio", &ticket(), Some(crate::Market::OnDemand))
        .unwrap();
    // Claimed before the signer was removed: the replay fails the job and
    // frees its slots; later polls answer normally.
    app.database
        .direct()
        .claim_remote_pull(
            "pull:studio",
            1,
            &poll(),
            Admission::open(8),
            Some((job, &[offer()][..])),
            now_ms,
        )
        .unwrap()
        .unwrap();
    assert!(worker.poll(&poll()).await.unwrap().is_none());
    assert!(worker.poll(&poll()).await.unwrap().is_none());
    let view = app.database.direct().job(job).unwrap().unwrap();
    assert_eq!(view.status, "failed");
    assert!(view.error.unwrap().contains("egress"));
    app.shutdown.cancel();
}

#[tokio::test]
async fn queued_egress_tickets_fail_without_a_signer_and_free_younger_ones() {
    let dir = tempfile::tempdir().unwrap();
    let app = test_state(dir.path());
    let (worker, submitter) = serve_identity(&app, Placement::Aws).await;
    let db = app.database.direct();
    // Queued before the signer was removed, so the listener's 422 never ran.
    let queue = |handle: &str| {
        let ticket = LocalTicket {
            handle: handle.repeat(64),
            ..ticket()
        };
        db.submit_local("pull:studio", &ticket, Some(crate::Market::OnDemand))
            .unwrap()
    };
    let refused = [queue("5"), queue("6")];
    let plain = LocalTicket {
        egress: None,
        ..ticket()
    };
    let younger = submitter.submit(&plain).await.unwrap();
    let oldest = || {
        let waiting = db.pull_waiting("pull:studio", "linux/arm64").unwrap();
        waiting.map(|(job, ..)| job)
    };

    // A maintenance pause keeps every queued ticket, as it does past a deadline.
    let generation = std::num::NonZeroU32::new(1).unwrap();
    db.change_maintenance(generation, true, now_ms()).unwrap();
    assert!(worker.poll(&poll()).await.unwrap().is_none());
    assert_eq!(oldest(), Some(refused[0]));
    db.change_maintenance(generation, false, now_ms()).unwrap();

    // One poll fails them both and leaves only the younger ticket as demand.
    assert!(worker.poll(&poll()).await.unwrap().is_none());
    for job in refused {
        let view = db.job(job).unwrap().unwrap();
        assert_eq!(view.status, "failed");
        assert!(view.error.unwrap().contains("no egress signing key"));
        let attempts = db.attempts(job).unwrap();
        assert_eq!(attempts.len(), 1);
        assert_eq!(attempts[0].outcome, crate::Outcome::InfrastructureError);
        assert_eq!(attempts[0].worker, None);
    }
    assert_eq!(db.job(younger).unwrap().unwrap().status, "queued");
    assert_eq!(oldest(), Some(younger));
    assert_eq!(db.pending().unwrap().len(), 1);
    // A job that has ended is not refused again.
    assert!(!db.refuse_pull(refused[0], "again", now_ms).unwrap());
    app.shutdown.cancel();
}

#[tokio::test]
async fn the_largest_two_phase_allowlist_fits_every_pull_body() {
    let dir = tempfile::tempdir().unwrap();
    let keys = tempfile::tempdir().unwrap();
    let app = signing_state(dir.path(), &keys);
    let (worker, submitter) = serve_identity(&app, Placement::Aws).await;
    let largest = Networks {
        run: crate::egress::tests::largest_allowlist('r'),
        build: crate::egress::tests::largest_allowlist('b'),
    };
    let ticket = LocalTicket {
        egress: crate::egress::request(&largest, TIMEOUT).unwrap(),
        ..ticket()
    };
    let job = submitter.submit(&ticket).await.unwrap();
    app.database
        .direct()
        .claim_remote_pull(
            "pull:studio",
            1,
            &poll(),
            Admission::open(8),
            Some((job, &[offer()][..])),
            now_ms,
        )
        .unwrap()
        .unwrap();
    let lease = worker.poll(&poll()).await.unwrap().unwrap();
    let pinned = crate::egress::tests::pinned();
    let grant = lease.egress.as_ref().unwrap();
    let (instance, job_id) = ("i-0123456789abcdef0", job.to_string());
    crate::egress::accept(
        grant,
        Some(&pinned),
        instance,
        &largest,
        &job_id,
        1,
        TIMEOUT,
    )
    .unwrap();
    assert!(worker.renew(&lease).await.unwrap());
    let completion = Completion {
        lease,
        exit_code: Some(0),
        timing: Timing::default(),
        engine: None,
        cut: None,
    };
    assert!(serde_json::to_vec(&completion).unwrap().len() < 16_384);
    assert!(worker.complete(&completion).await.unwrap());
    app.shutdown.cancel();
}

#[tokio::test]
async fn a_local_identity_cannot_ask_for_egress() {
    let dir = tempfile::tempdir().unwrap();
    let keys = tempfile::tempdir().unwrap();
    let app = signing_state(dir.path(), &keys);
    let (_, submitter) = serve_identity(&app, Placement::Local).await;
    let error = submitter.submit(&ticket()).await.unwrap_err();
    assert!(format!("{error:#}").contains("400"), "{error:#}");
    assert!(app.database.direct().pending().unwrap().is_empty());
    app.shutdown.cancel();
}

#[tokio::test]
async fn a_controller_without_a_signer_refuses_egress_tickets() {
    let dir = tempfile::tempdir().unwrap();
    let app = test_state(dir.path());
    let (_, submitter) = serve_identity(&app, Placement::Aws).await;
    let error = submitter.submit(&ticket()).await.unwrap_err();
    assert!(format!("{error:#}").contains("422"), "{error:#}");
    // The same job without an allowlist is still accepted.
    let plain = LocalTicket {
        egress: None,
        ..ticket()
    };
    submitter.submit(&plain).await.unwrap();
    app.shutdown.cancel();
}
