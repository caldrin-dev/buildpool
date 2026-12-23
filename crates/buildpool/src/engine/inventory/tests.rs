use super::*;
use crate::{
    Config,
    engine::fake::{ec2, silent_ec2},
};
use futures::poll;
use std::{path::Path, pin::pin, time::Duration};

const LIMIT: Duration = Duration::from_secs(10);
const INSTANCE: &str = "i-00000000000000001";
const CONFIG: &str = "default_platform = 'linux/amd64'
[aws]
region = 'us-east-2'
[[aws.instances]]
name = 'cloud'
instance_id = 'i-00000000000000001'
platform = 'linux/amd64'
slots = 1
";

fn pool(dir: &Path) -> Pool {
    Pool::new(Config::parse(CONFIG).unwrap(), dir, "dagger".into()).unwrap()
}

/// The workers in the saved inventory.
fn saved(pool: &Pool) -> Vec<String> {
    let config = pool.config.aws.as_ref().unwrap();
    let inventory = fleet::cached(config, &pool.slots).unwrap();
    let workers = inventory.candidates.into_iter();
    workers.map(|candidate| candidate.worker.name).collect()
}

fn refreshing(pool: &Pool) -> bool {
    let gate = pool.slots.exclusive(fleet::RECONCILE_GATE).unwrap();
    gate.is_none()
}

#[tokio::test]
async fn a_refresh_goes_on_when_nobody_waits_for_it() {
    let dir = tempfile::tempdir().unwrap();
    let pool = pool(dir.path());
    let answer = CancellationToken::new();
    ec2(
        &pool,
        INSTANCE,
        "running",
        CancellationToken::new(),
        answer.clone(),
    )
    .await;
    {
        let refresh = pin!(pool.cloud_candidates());
        assert!(poll!(refresh).is_pending());
    }
    assert!(refreshing(&pool));

    let mut finished = pin!(pool.finish_refreshes());
    assert!(poll!(&mut finished).is_pending());
    answer.cancel();
    timeout(LIMIT, finished).await.unwrap();
    assert_eq!(saved(&pool), [format!("ec2-{INSTANCE}")]);
    assert!(!refreshing(&pool));
}

#[tokio::test]
async fn a_refresh_without_an_answer_is_stopped_after_a_limit() {
    let dir = tempfile::tempdir().unwrap();
    let pool = pool(dir.path());
    silent_ec2(&pool).await;
    let mut refresh = pin!(pool.cloud_candidates());
    assert!(poll!(&mut refresh).is_pending());

    let mut finished = pin!(pool.finish_refreshes());
    assert!(poll!(&mut finished).is_pending());
    tokio::time::pause();
    tokio::time::advance(SESSION_STOP + Duration::from_millis(100)).await;
    tokio::time::resume();
    timeout(LIMIT, finished).await.unwrap();
    assert!(!refreshing(&pool));
    let error = refresh.await.err().unwrap().to_string();
    assert_eq!(error, "the AWS inventory refresh was stopped");
}
