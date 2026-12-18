use super::*;
use crate::Timing;
use crate::controller::{pull::PullClient, server::tests::test_state};

fn policy() -> PullListener {
    PullListener {
        listen: "127.0.0.1:0".parse().unwrap(),
        workers: vec![Identity {
            name: "studio".into(),
            platform: "linux/arm64".into(),
            slots: NonZeroU16::MIN,
            placement: Placement::Local,
            spot: false,
            worker_sha256: digest(&"a".repeat(64)),
            submit_sha256: digest(&"b".repeat(64)),
        }],
    }
}

#[tokio::test]
async fn pull_listener_refuses_exposure_and_shared_credentials() {
    let mut external = policy();
    external.listen = "0.0.0.0:0".parse().unwrap();
    assert!(external.bind("admin", None, None).await.is_err());
    let mut reused = policy();
    reused.workers[0].worker_sha256 = digest(&"b".repeat(64));
    assert!(reused.bind("admin", None, None).await.is_err());
    assert!(
        policy()
            .bind("admin", Some(&"b".repeat(64)), None)
            .await
            .is_err()
    );
    for url in [
        "http://100.64.1.1",
        "https://example.org",
        "https://a.ts.net.example.org",
        "http://127.0.0.1/admin",
        "http://t@127.0.0.1",
    ] {
        assert!(PullClient::new(url, &"a".repeat(64)).is_err());
    }
}

#[tokio::test]
async fn only_an_aws_identity_leases_aws_slots_and_only_to_remote_agents() {
    let mut spot = policy();
    spot.workers[0].spot = true;
    assert!(spot.bind("admin", None, None).await.is_err());
    let dir = tempfile::tempdir().unwrap();
    let app = test_state(dir.path());
    let mut config = policy();
    config.workers[0].placement = Placement::Aws;
    let bound = config.bind(&app.token, None, None).await.unwrap();
    let address = bound.socket.local_addr().unwrap();
    tokio::spawn(serve(app.clone(), Some(bound)));
    let worker = PullClient::new(&format!("http://{address}"), &"a".repeat(64)).unwrap();
    let submitter = PullClient::new(&format!("http://{address}"), &"b".repeat(64)).unwrap();
    let ticket = LocalTicket {
        handle: "1".repeat(64),
        digest: "2".repeat(64),
        platform: "linux/arm64".into(),
        wait_ms: 60_000,
    };
    submitter.submit(&ticket).await.unwrap();
    // AWS demand counts only once the identity's agent polls.
    assert!(app.database.pending().unwrap().is_empty());
    let mut request = Poll {
        session: "3".repeat(64),
        nonce: "4".repeat(64),
        slot: 1,
        platform: ticket.platform.clone(),
        remote: false,
    };
    assert!(worker.poll(&request).await.is_err());
    request.remote = true;
    // No AWS capacity is configured, so the ticket stays queued.
    assert_eq!(worker.poll(&request).await.unwrap(), None);
    let demand = app.database.pending().unwrap();
    assert_eq!(demand.len(), 1);
    assert!(!demand[0].spot && demand[0].provider == Some(crate::Provider::Aws));
    app.shutdown.cancel();
}

#[tokio::test]
async fn an_aws_identity_needs_capacity_reachable_over_tailscale() {
    let identity = |platform: &str| {
        let mut config = policy();
        config.workers[0].placement = Placement::Aws;
        config.workers[0].platform = platform.into();
        config.bind("admin", None, None)
    };
    let aws = |lines: &str| {
        crate::config::Config::parse(&format!(
            "default_platform = 'linux/arm64'\n[aws]\nregion = 'us-east-2'\n{lines}\n\
             [[aws.instances]]\nname = 'b'\ninstance_id = 'i-00000000000000001'\n\
             platform = 'linux/arm64'\nslots = 1\n"
        ))
        .unwrap()
        .aws
        .unwrap()
    };
    let arm = identity("linux/arm64").await.unwrap();
    assert!(arm.check_placement(None).is_err());
    // Without a suffix the instance is reached over SSM, which an agent cannot use.
    assert!(arm.check_placement(Some(&aws(""))).is_err());
    let tailscale = aws("tailscale_dns_suffix = 'tail.ts.net'");
    arm.check_placement(Some(&tailscale)).unwrap();
    let amd = identity("linux/amd64").await.unwrap();
    assert!(amd.check_placement(Some(&tailscale)).is_err());
    // A local identity needs no AWS configuration.
    let local = policy().bind("admin", None, None).await.unwrap();
    local.check_placement(None).unwrap();
}

#[test]
fn local_polls_and_leases_omit_the_remote_fields_older_peers_reject() {
    let poll = Poll {
        session: "3".repeat(64),
        nonce: "4".repeat(64),
        slot: 1,
        platform: "linux/arm64".into(),
        remote: false,
    };
    let json = serde_json::to_value(&poll).unwrap();
    assert!(json.get("remote").is_none());
    let lease = Lease {
        job_id: 1,
        token: "t".into(),
        session: poll.session.clone(),
        slot: 1,
        ticket: LocalTicket {
            handle: "1".repeat(64),
            digest: "2".repeat(64),
            platform: "linux/arm64".into(),
            wait_ms: 1,
        },
        remote: None,
    };
    let json = serde_json::to_value(&lease).unwrap();
    assert!(json.get("remote").is_none());
    let back: Lease = serde_json::from_value(json).unwrap();
    assert_eq!(back.remote, None);
}

#[tokio::test]
async fn a_local_identity_refuses_a_remote_poll() {
    let dir = tempfile::tempdir().unwrap();
    let app = test_state(dir.path());
    let bound = policy().bind(&app.token, None, None).await.unwrap();
    let address = bound.socket.local_addr().unwrap();
    tokio::spawn(serve(app.clone(), Some(bound)));
    let worker = PullClient::new(&format!("http://{address}"), &"a".repeat(64)).unwrap();
    let request = Poll {
        session: "3".repeat(64),
        nonce: "4".repeat(64),
        slot: 1,
        platform: "linux/arm64".into(),
        remote: true,
    };
    assert!(worker.poll(&request).await.is_err());
    app.shutdown.cancel();
}

#[tokio::test]
async fn pull_listener_scopes_claims_and_receipts_to_authenticated_worker() {
    let dir = tempfile::tempdir().unwrap();
    let mut app = test_state(dir.path());
    let mut config = policy();
    config.workers.push(Identity {
        name: "other".into(),
        platform: "linux/arm64".into(),
        slots: NonZeroU16::MIN,
        placement: Placement::Local,
        spot: false,
        worker_sha256: digest(&"c".repeat(64)),
        submit_sha256: digest(&"d".repeat(64)),
    });
    let bound = config.bind(&app.token, None, None).await.unwrap();
    Arc::get_mut(&mut app).unwrap().pull_workers = bound.names();
    let admin_socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let admin = crate::controller::Client::new(
        &format!("http://{}", admin_socket.local_addr().unwrap()),
        app.maintenance_token.clone().unwrap(),
    )
    .unwrap();
    let admin_router = super::super::router(app.clone());
    let admin_task =
        tokio::spawn(async move { axum::serve(admin_socket, admin_router).await.unwrap() });
    let url = format!("http://{}", bound.socket.local_addr().unwrap());
    let task = tokio::spawn(serve(app.clone(), Some(bound)));
    let client = |symbol: &str| PullClient::new(&url, &symbol.repeat(64)).unwrap();
    let (worker, local, other, other_local) = (client("a"), client("b"), client("c"), client("d"));
    let ticket = LocalTicket {
        handle: "1".repeat(64),
        digest: "2".repeat(64),
        platform: "linux/arm64".into(),
        wait_ms: 60_000,
    };
    let mut request = Poll {
        session: "3".repeat(64),
        nonce: "4".repeat(64),
        slot: 1,
        platform: ticket.platform.clone(),
        remote: false,
    };
    assert!(worker.submit(&ticket).await.is_err());
    assert!(local.poll(&request).await.is_err());
    assert!(
        crate::controller::Client::new(&url, app.token.clone())
            .unwrap()
            .config()
            .await
            .is_err()
    );
    let id = local.submit(&ticket).await.unwrap();
    let mut changed = ticket.clone();
    changed.wait_ms = 100;
    let conflict = reqwest::Client::builder()
        .no_proxy()
        .build()
        .unwrap()
        .post(format!("{url}/v1/local/submit"))
        .bearer_auth("b".repeat(64))
        .json(&changed)
        .send()
        .await
        .unwrap();
    assert_eq!(conflict.status(), StatusCode::CONFLICT);
    let generation = std::num::NonZeroU32::MIN;
    admin.pause_worker("pull:studio", generation).await.unwrap();
    assert!(worker.poll(&request).await.unwrap().is_none());
    admin
        .resume_worker("pull:studio", generation)
        .await
        .unwrap();
    assert!(other_local.cancel(&ticket).await.is_err());
    assert!(other.poll(&request).await.unwrap().is_none());
    for (slot, platform) in [(0, "linux/arm64"), (2, "linux/arm64"), (1, "linux/amd64")] {
        request.slot = slot;
        request.platform = platform.into();
        assert!(worker.poll(&request).await.is_err());
    }
    request.platform.clone_from(&ticket.platform);
    let lease = worker.poll(&request).await.unwrap().unwrap();
    assert_eq!(lease.job_id, id);
    assert!(worker.renew(&lease).await.unwrap());
    assert!(!other.renew(&lease).await.unwrap());
    let receipt = Completion {
        lease,
        exit_code: Some(0),
        timing: Timing::default(),
    };
    assert!(!other.complete(&receipt).await.unwrap());
    assert!(worker.complete(&receipt).await.unwrap());
    assert_eq!(local.status(&ticket).await.unwrap(), "succeeded");
    app.shutdown.cancel();
    task.await.unwrap().unwrap();
    admin_task.abort();
}
