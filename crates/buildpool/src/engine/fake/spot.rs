//! AWS workers and an EC2 that answers late or never, without an AWS account.
use crate::{
    Market, Pool, Provider,
    aws::Aws,
    config::Worker,
    fleet::{Candidate, FleetMembership, Inventory, Target},
};
use aws_config::{BehaviorVersion, Region, SdkConfig};
use aws_credential_types::{Credentials, provider::SharedCredentialsProvider};
use axum::Router;
use std::{
    num::NonZeroU16,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

/// A pool with one Spot fleet and no other worker.
pub(crate) const SPOT_CONFIG: &str = "default_platform = 'linux/amd64'
[aws]
region = 'us-east-2'
tailscale_dns_suffix = 'tail.ts.net'
[[aws.fleets]]
name = 'spot'
group = 'buildpool-spot'
market = 'spot'
platform = 'linux/amd64'
slots_per_instance = 1
max_instances = 1
";

const INSTANCE: &str = "i-0000000000000000a";

/// Gives `pool`, which has [`SPOT_CONFIG`], one worker that takes a job, and an EC2 API that
/// says its instance is terminated as soon as the pool asks.
pub(crate) async fn reclaimed_spot_worker(pool: &Pool) {
    current_inventory(pool, vec![spot_worker()]);
    let answer = CancellationToken::new();
    answer.cancel();
    ec2(
        pool,
        INSTANCE,
        "terminated",
        CancellationToken::new(),
        answer,
    )
    .await;
}

/// The Spot worker of [`SPOT_CONFIG`].
pub(crate) fn spot_worker() -> Candidate {
    let fleet = FleetMembership {
        group: "buildpool-spot".into(),
        launch_template: None,
    };
    aws_worker(INSTANCE, Market::Spot, Some(fleet))
}

pub(crate) fn aws_worker(id: &str, market: Market, fleet: Option<FleetMembership>) -> Candidate {
    Candidate {
        worker: Worker {
            name: format!("ec2-{id}"),
            provider: Provider::Aws,
            platform: "linux/amd64".into(),
            slots: NonZeroU16::MIN,
            engine: None,
        },
        target: Some(Target {
            id: id.into(),
            market,
            port: 8080,
            slot_resources: None,
            capacity_requested_ms: None,
            fallback_after_seconds: None,
            fleet,
        }),
    }
}

/// Gives `pool` an inventory that it does not refresh.
pub(crate) fn current_inventory(pool: &Pool, workers: Vec<Candidate>) {
    let config = pool.config.aws.as_ref().unwrap();
    let inventory = Inventory::fixture(config, Inventory::ALWAYS_CURRENT, workers);
    pool.slots
        .save_state("aws-inventory.json", &inventory)
        .unwrap();
}

/// Gives `pool` an EC2 API that says instance `id` is in `state`. It cancels `asked` at a
/// request and answers once `answer` is cancelled.
pub(crate) async fn ec2(
    pool: &Pool,
    id: &str,
    state: &'static str,
    asked: CancellationToken,
    answer: CancellationToken,
) {
    let answer = move |_| {
        let (asked, answer) = (asked.clone(), answer.clone());
        async move {
            asked.cancel();
            answer.cancelled().await;
            state
        }
    };
    ec2_answering(pool, id, answer).await;
}

/// Gives `pool` an EC2 API that says instance `id` runs, and at every later request that it is
/// terminated.
pub(crate) async fn departing_ec2(pool: &Pool, id: &str) {
    let state = |asked| std::future::ready(if asked == 0 { "running" } else { "terminated" });
    ec2_answering(pool, id, state).await;
}

/// Gives `pool` an EC2 API that says instance `id` is in the state that `state` returns.
/// `state` gets how often the API was asked before.
async fn ec2_answering<Fut>(
    pool: &Pool,
    id: &str,
    state: impl Fn(usize) -> Fut + Clone + Send + Sync + 'static,
) where
    Fut: Future<Output = &'static str> + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let id = id.to_owned();
    let asked = Arc::new(AtomicUsize::new(0));
    let app = Router::new().fallback(move || async move {
        let state = state(asked.fetch_add(1, Ordering::SeqCst)).await;
        format!(
            "<DescribeInstancesResponse><reservationSet><item><instancesSet><item>\
             <instanceId>{id}</instanceId>\
             <instanceState><name>{state}</name></instanceState>\
             </item></instancesSet></item></reservationSet></DescribeInstancesResponse>"
        )
    });
    tokio::spawn(async move { axum::serve(listener, app).await });
    assert!(pool.aws.set(Aws::new(&settings(endpoint))).is_ok());
}

/// Gives `pool` an EC2 API that accepts connections and never answers.
pub(crate) async fn silent_ec2(pool: &Pool) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let _open = listener;
        std::future::pending::<()>().await;
    });
    assert!(pool.aws.set(Aws::new(&settings(endpoint))).is_ok());
}

fn settings(endpoint: String) -> SdkConfig {
    let credentials = Credentials::new("test", "test", None, None, "test");
    SdkConfig::builder()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::from_static("us-east-2"))
        .endpoint_url(endpoint)
        .credentials_provider(SharedCredentialsProvider::new(credentials))
        .build()
}
