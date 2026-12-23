//! An AWS inventory refresh that is still running when the controller stops or changes its config.
use super::*;
use crate::engine::fake;
use futures::poll;
use std::pin::pin;

const LIMIT: Duration = Duration::from_secs(10);
const INSTANCE: &str = "i-00000000000000001";
const AWS: &str = "default_platform = 'linux/amd64'
[aws]
region = 'us-east-2'
[[aws.instances]]
name = 'cloud'
instance_id = 'i-00000000000000001'
platform = 'linux/amd64'
slots = 1
";

struct Scene {
    _dir: tempfile::TempDir,
    state: App,
    asked: CancellationToken,
    answer: CancellationToken,
}

impl Scene {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state_with_config(dir.path(), AWS);
        let (asked, answer) = (CancellationToken::new(), CancellationToken::new());
        let pool = state.current_pool().await;
        fake::ec2(&pool, INSTANCE, "running", asked.clone(), answer.clone()).await;
        drop(pool);
        Self {
            _dir: dir,
            state,
            asked,
            answer,
        }
    }

    /// Whether a refresh has saved what it found.
    fn saved(&self) -> bool {
        let database = self.state.database.direct();
        database.state("aws-inventory.json").unwrap().is_some()
    }
}

#[tokio::test]
async fn a_stopping_controller_lets_a_refresh_end() {
    let scene = Scene::new().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut controller = tokio::spawn(run(scene.state.clone(), listener, None));
    tokio::time::timeout(LIMIT, scene.asked.cancelled())
        .await
        .expect("the controller did not ask AWS");

    scene.state.shutdown.cancel();
    let early = tokio::time::timeout(Duration::from_millis(300), &mut controller).await;
    assert!(early.is_err(), "the controller stopped during a refresh");
    scene.answer.cancel();
    let stopped = tokio::time::timeout(LIMIT, controller).await;
    stopped
        .expect("the controller did not stop")
        .unwrap()
        .unwrap();
    assert!(scene.saved());
}

#[tokio::test]
async fn a_new_config_waits_for_a_refresh_with_the_old_one() {
    let scene = Scene::new().await;
    let pool = scene.state.current_pool().await.clone();
    {
        let refresh = pin!(pool.reconcile());
        assert!(poll!(refresh).is_pending());
    }
    let config = ControllerConfig {
        version: 1,
        toml: CONFIG.into(),
    };
    let body = serde_json::to_string(&config).unwrap();
    let put = reqwest::Method::PUT;
    let mut change = pin!(send_request(
        scene.state.clone(),
        put,
        "/v1/config",
        &body,
        TOKEN,
        None
    ));
    let early = tokio::time::timeout(Duration::from_millis(300), &mut change).await;
    assert!(early.is_err(), "the config changed during a refresh");
    scene.answer.cancel();
    let (status, text) = tokio::time::timeout(LIMIT, change).await.unwrap();
    assert!(status.is_success(), "{text}");
    assert!(scene.saved());
}
