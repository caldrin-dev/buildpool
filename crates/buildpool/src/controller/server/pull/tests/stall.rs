//! Agents' requests while the database is stalled.
use super::{
    egress::{offer, poll as aws_poll, signing_state, ticket as egress_ticket},
    *,
};
use crate::controller::server::{
    router,
    tests::stall::{hold_database, wait_for_idle, wait_for_work},
};
use std::{num::NonZeroUsize, time::Duration};

const LIMIT: Duration = Duration::from_secs(5);

pub(super) fn identity(placement: Placement) -> Arc<Identity> {
    let mut identity = policy().workers.remove(0);
    identity.name = format!("pull:{}", identity.name);
    identity.placement = placement;
    identity.slots = NonZeroU16::new(3).unwrap();
    Arc::new(identity)
}

fn ticket(handle: &str) -> LocalTicket {
    LocalTicket {
        handle: handle.repeat(64),
        digest: "2".repeat(64),
        platform: "linux/arm64".into(),
        wait_ms: 60_000,
        egress: None,
    }
}

/// The poll of an agent slot. Its session and nonce follow from the slot, so repeating it is
/// the retry an agent sends when it got no answer.
fn local_poll(slot: u16) -> Poll {
    Poll {
        session: slot.to_string().repeat(64),
        nonce: "4".repeat(64),
        slot,
        platform: "linux/arm64".into(),
        remote: false,
    }
}

fn claim(state: &App, slot: u16) -> Lease {
    state
        .database
        .direct()
        .claim_pull("pull:studio", &local_poll(slot), Admission::open(8), now_ms)
        .unwrap()
        .unwrap()
}

pub(super) fn status(state: &App, job: i64) -> String {
    state.database.direct().job(job).unwrap().unwrap().status
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn agent_requests_waiting_for_the_database_stall_no_other_route_and_then_finish() {
    let dir = tempfile::tempdir().unwrap();
    let state = test_state(dir.path());
    *state.max_in_flight.lock().unwrap() = NonZeroUsize::new(8).unwrap();
    let mut config = policy();
    config.workers[0].slots = NonZeroU16::new(3).unwrap();
    let mut cloud = policy().workers.remove(0);
    cloud.name = "cloud".into();
    cloud.placement = Placement::Aws;
    cloud.worker_sha256 = digest(&"c".repeat(64));
    cloud.submit_sha256 = digest(&"d".repeat(64));
    config.workers.push(cloud);
    let bound = config.bind(&state.token, None, None).await.unwrap();
    let address = bound.socket.local_addr().unwrap();
    let agents = tokio::spawn(serve(state.clone(), Some(bound), state.shutdown.clone()));
    let client = |token: &str| {
        Arc::new(PullClient::new(&format!("http://{address}"), &token.repeat(64)).unwrap())
    };
    let (local, remote) = (client("a"), client("c"));

    let database = state.database.direct();
    let jobs = ["1", "2", "3"].map(|handle| {
        database
            .submit_local("pull:studio", &ticket(handle), None)
            .unwrap()
    });
    let (renewing, completing) = (claim(&state, 1), claim(&state, 2));
    assert_eq!([renewing.job_id, completing.job_id], [jobs[0], jobs[1]]);
    let market = Some(crate::Market::OnDemand);
    let leased = database
        .submit_local("pull:cloud", &ticket("1"), market)
        .unwrap();
    // The controller has no AWS capacity to offer, so the poll collects a lease already made.
    let offers = [offer()];
    database
        .claim_remote_pull(
            "pull:cloud",
            1,
            &aws_poll(),
            Admission::open(8),
            Some((leased, &offers)),
            now_ms,
        )
        .unwrap()
        .unwrap();

    let admin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1/submissions", admin.local_addr().unwrap());
    let routes = router(state.clone());
    let server = tokio::spawn(async move { axum::serve(admin, routes).await.unwrap() });
    let browser = reqwest::Client::builder().no_proxy().build().unwrap();

    let release = hold_database(&state);
    let local_claim = tokio::spawn({
        let local = local.clone();
        async move { local.poll(&local_poll(3)).await }
    });
    let remote_claim = tokio::spawn(async move { remote.poll(&aws_poll()).await });
    let renewal = tokio::spawn({
        let local = local.clone();
        async move { local.renew(&renewing).await }
    });
    let completion = Completion {
        lease: completing,
        exit_code: Some(0),
        timing: Timing::default(),
        engine: None,
        cut: None,
    };
    let receipt = tokio::spawn(async move { local.complete(&completion).await });
    wait_for_work(&state, 4).await;

    let answer = browser.get(url).bearer_auth(&state.token).send();
    let answer = tokio::time::timeout(LIMIT, answer)
        .await
        .expect("a stalled agent request stalled the runtime")
        .unwrap();
    assert!(answer.status().is_success());
    release
        .send(())
        .expect("the database lock was released before the route answered");

    let lease = local_claim.await.unwrap().unwrap().unwrap();
    assert_eq!((lease.job_id, lease.slot), (jobs[2], 3));
    let lease = remote_claim.await.unwrap().unwrap().unwrap();
    assert_eq!(lease.job_id, leased);
    assert!(lease.remote.is_some());
    assert!(renewal.await.unwrap().unwrap());
    assert!(receipt.await.unwrap().unwrap());
    let [renewed, completed, claimed] = jobs.map(|job| status(&state, job));
    assert_eq!(
        [renewed, completed, claimed, status(&state, leased)],
        ["running", "succeeded", "running", "running"]
    );
    state.shutdown.cancel();
    agents.await.unwrap().unwrap();
    server.abort();
}

/// Run `request` against a held database and check that no replacement of the configuration
/// gets in before the request has finished with the one it started from.
async fn keeps_its_configuration<T: Send + 'static>(
    state: &App,
    request: impl Future<Output = ApiResult<T>> + Send + 'static,
) -> T {
    let release = hold_database(state);
    let request = tokio::spawn(request);
    wait_for_work(state, 1).await;
    let mut replacement = Box::pin(state.pool.clone().write_owned());
    assert!(
        tokio::time::timeout(Duration::from_millis(50), replacement.as_mut())
            .await
            .is_err(),
        "the configuration could change under a waiting request"
    );
    release.send(()).unwrap();
    let Ok(answer) = request.await.unwrap() else {
        panic!("the request failed");
    };
    tokio::time::timeout(LIMIT, replacement)
        .await
        .expect("the request kept the configuration locked");
    answer
}

#[tokio::test]
async fn a_waiting_aws_poll_keeps_the_configuration_it_claims_with() {
    let dir = tempfile::tempdir().unwrap();
    let state = test_state(dir.path());
    let aws = Extension(identity(Placement::Aws));
    let request = poll(State(state.clone()), aws, Json(aws_poll()));
    let Json(lease) = keeps_its_configuration(&state, request).await;
    assert!(lease.is_none());
}

#[tokio::test]
async fn a_waiting_egress_ticket_keeps_the_signer_it_was_accepted_for() {
    let dir = tempfile::tempdir().unwrap();
    let keys = tempfile::tempdir().unwrap();
    let state = signing_state(dir.path(), &keys);
    let aws = Extension(identity(Placement::Aws));
    let request = submit(State(state.clone()), aws, Json(egress_ticket()));
    let Json(job) = keeps_its_configuration(&state, request).await;
    assert_eq!(status(&state, job), "queued");
}

/// Send `request` against a held database and give up on it before the database is free.
async fn abandon(state: &App, identity: Arc<Identity>, request: Poll) {
    let release = hold_database(state);
    let attempt = tokio::spawn(poll(
        State(state.clone()),
        Extension(identity),
        Json(request),
    ));
    wait_for_work(state, 1).await;
    attempt.abort();
    assert!(attempt.await.is_err_and(|error| error.is_cancelled()));
    release.send(()).unwrap();
    wait_for_idle(state).await;
}

pub(super) async fn answer(state: &App, identity: Arc<Identity>, request: Poll) -> Option<Lease> {
    let answer = poll(State(state.clone()), Extension(identity), Json(request)).await;
    let Ok(Json(lease)) = answer else {
        panic!("the poll failed");
    };
    lease
}

#[tokio::test]
async fn an_abandoned_local_poll_claims_nothing_and_its_retry_claims_the_job() {
    let dir = tempfile::tempdir().unwrap();
    let state = test_state(dir.path());
    let database = state.database.direct();
    let job = database
        .submit_local("pull:studio", &ticket("1"), None)
        .unwrap();
    let local = identity(Placement::Local);
    abandon(&state, local.clone(), local_poll(1)).await;
    assert_eq!(status(&state, job), "queued");

    let lease = answer(&state, local.clone(), local_poll(1)).await.unwrap();
    assert_eq!(lease.job_id, job);
    // Had only the answer to that claim been lost, the same retry would recover the lease, even
    // after one more attempt that was given up.
    abandon(&state, local.clone(), local_poll(1)).await;
    let recovered = answer(&state, local, local_poll(1)).await.unwrap();
    assert_eq!((recovered.job_id, recovered.token), (job, lease.token));
}

#[tokio::test]
async fn a_poll_whose_connection_closes_claims_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let state = test_state(dir.path());
    let bound = policy().bind(&state.token, None, None).await.unwrap();
    let address = bound.socket.local_addr().unwrap();
    let agents = tokio::spawn(serve(state.clone(), Some(bound), state.shutdown.clone()));
    let agent = PullClient::new(&format!("http://{address}"), &"a".repeat(64)).unwrap();
    let database = state.database.direct();
    let job = database
        .submit_local("pull:studio", &ticket("1"), None)
        .unwrap();

    let release = hold_database(&state);
    let attempt = tokio::spawn(async move { agent.poll(&local_poll(1)).await });
    wait_for_work(&state, 1).await;
    let connected = Arc::strong_count(&state);
    attempt.abort();
    assert!(attempt.await.is_err_and(|error| error.is_cancelled()));
    // The connection and its handler own references to the state, so a lower count means that
    // the server has noticed.
    tokio::time::timeout(LIMIT, async {
        while Arc::strong_count(&state) >= connected {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the server did not notice that the agent had gone");
    release.send(()).unwrap();
    wait_for_idle(&state).await;
    assert_eq!(status(&state, job), "queued");
    state.shutdown.cancel();
    agents.await.unwrap().unwrap();
}

#[tokio::test]
async fn an_abandoned_aws_poll_does_not_count_as_an_agent_that_can_run_jobs() {
    let dir = tempfile::tempdir().unwrap();
    let state = test_state(dir.path());
    let database = state.database.direct();
    let market = Some(crate::Market::OnDemand);
    database
        .submit_local("pull:studio", &ticket("1"), market)
        .unwrap();
    let aws = identity(Placement::Aws);
    abandon(&state, aws.clone(), aws_poll()).await;
    assert!(database.pending().unwrap().is_empty());
    assert!(answer(&state, aws, aws_poll()).await.is_none());
    assert_eq!(database.pending().unwrap().len(), 1);
}
