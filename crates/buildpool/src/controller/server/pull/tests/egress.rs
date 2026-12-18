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

fn ticket() -> LocalTicket {
    LocalTicket {
        handle: "1".repeat(64),
        digest: "2".repeat(64),
        platform: "linux/arm64".into(),
        wait_ms: 60_000,
        egress: crate::egress::request(&network(), TIMEOUT).unwrap(),
    }
}

fn poll() -> Poll {
    Poll {
        session: "3".repeat(64),
        nonce: "4".repeat(64),
        slot: 1,
        platform: "linux/arm64".into(),
        remote: true,
    }
}

/// A controller with an egress signing key kept outside its workspace.
fn signing_state(root: &std::path::Path, keys: &tempfile::TempDir) -> App {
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
    tokio::spawn(serve(app.clone(), Some(bound)));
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
    let offer = Offer {
        worker: "ec2-i-0123456789abcdef0".into(),
        slots: 1,
        host: "buildpool-i-0123456789abcdef0.tail.ts.net".into(),
        target: serde_json::from_value(serde_json::json!({
            "id": "i-0123456789abcdef0", "market": "on-demand", "port": 1234
        }))
        .unwrap(),
    };
    app.database
        .claim_remote_pull(
            "pull:studio",
            1,
            &poll(),
            8,
            Some((job, &[offer][..])),
            now_ms,
        )
        .unwrap()
        .unwrap();
    let lease = worker.poll(&poll()).await.unwrap().unwrap();
    assert_eq!(lease.job_id, job);
    let grant = lease.egress.unwrap();
    assert!(grant.run.is_none() && grant.build.is_some());
    crate::egress::accept(&grant, &network(), &job.to_string(), 1, TIMEOUT).unwrap();
    // The tokens name this job only.
    assert!(crate::egress::accept(&grant, &network(), "999", 1, TIMEOUT).is_err());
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
    assert!(app.database.pending().unwrap().is_empty());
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
