//! Which of several waiting controller jobs gets a slot that becomes free.
use super::*;
use crate::{
    ContainerSource, Network, Networks, RunOptions,
    controller::Database,
    engine::fake::{self, Run},
};
use futures::poll;
use std::pin::pin;
use tempfile::TempDir;

const LIMIT: Duration = Duration::from_secs(30);

/// Two platforms, each with one worker.
fn config(slots: u16) -> String {
    format!(
        "default_platform = 'linux/amd64'
[[workers]]
name = 'engine'
provider = 'mac'
platform = 'linux/amd64'
slots = {slots}
[[workers]]
name = 'arm'
provider = 'mac'
platform = 'linux/arm64'
slots = 1
engine = 'tcp://127.0.0.1:9'
"
    )
}

const AWS: &str = "[aws]
region = 'us-east-2'
[[aws.instances]]
name = 'cloud'
instance_id = 'i-00000000000000001'
platform = 'linux/amd64'
slots = 1
";

struct Scene {
    dir: TempDir,
    db: Database,
    pool: Pool,
}

impl Scene {
    /// A controller's pool with every slot of `engine` and `arm` taken.
    async fn new(slots: u16, more: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let config = config(slots) + more;
        let api = fake::session_api(Run::Exits(0)).await;
        let dagger = fake::dagger(dir.path(), api, "exit 0");
        let db = Database::open(&dir.path().join("controller.sqlite"), &config).unwrap();
        let root = dir.path().canonicalize().unwrap();
        let pool = Pool::managed(&config, db.clone(), dagger, &root).unwrap();
        for number in 1..=slots {
            assert_eq!(db.lease("engine", slots, &[]).unwrap(), Some(number));
        }
        assert_eq!(db.lease("arm", 1, &[]).unwrap(), Some(1));
        Self { dir, db, pool }
    }

    /// Controller job `id` looks for a slot.
    async fn job(&self, id: i64, platform: &str) -> Connected {
        let job = Job {
            source: self.dir.path().into(),
            container: ContainerSource::Image("alpine".into()),
            argv: vec!["true".into()],
            env: Default::default(),
            exclude: vec![],
            caches: Default::default(),
            output: None,
            fresh: false,
            network: Networks {
                run: Network::None {},
                build: Network::None {},
            },
        };
        let options = RunOptions {
            platform: Some(platform.into()),
            ..RunOptions::default()
        };
        let ticket = Ticket::managed(self.db.clone(), id, self.pool.request(&options), 0);
        let hour = Duration::from_secs(3600);
        self.pool
            .acquire(&job, &ticket, 1, hour, hour, false)
            .await
            .unwrap()
    }

    fn free(&self, worker: &str, slot: u16) {
        self.db.release_slot(worker, slot).unwrap();
    }
}

/// Makes every waiting job due for its next look, without the wait.
async fn next_look() {
    tokio::time::pause();
    tokio::time::advance(Duration::from_millis(1100)).await;
    tokio::time::resume();
}

async fn within<T>(work: impl Future<Output = T>) -> T {
    timeout(LIMIT, work).await.expect("the job got no slot")
}

#[tokio::test]
async fn a_free_slot_goes_to_the_longest_wait_whoever_looks_first() {
    let scene = Scene::new(1, "").await;
    let mut old = pin!(scene.job(9, "linux/amd64"));
    let mut new = pin!(scene.job(10, "linux/amd64"));
    assert!(poll!(&mut old).is_pending() && poll!(&mut new).is_pending());

    scene.free("engine", 1);
    next_look().await;
    assert!(poll!(&mut new).is_pending());
    let first = within(old).await;
    assert_eq!(first.slot.number, 1);

    drop(first);
    next_look().await;
    assert_eq!(within(new).await.slot.number, 1);
}

#[tokio::test]
async fn several_free_slots_go_to_the_longest_waits() {
    let scene = Scene::new(2, "").await;
    let mut first = pin!(scene.job(1, "linux/amd64"));
    let mut second = pin!(scene.job(2, "linux/amd64"));
    let mut third = pin!(scene.job(3, "linux/amd64"));
    // A retry after a lost worker joins last and keeps its turn.
    assert!(poll!(&mut third).is_pending() && poll!(&mut second).is_pending());
    assert!(poll!(&mut first).is_pending());

    scene.free("engine", 1);
    scene.free("engine", 2);
    next_look().await;
    assert!(poll!(&mut third).is_pending());
    let (first, second) = within(async { tokio::join!(first, second) }).await;
    assert_eq!((first.slot.number, second.slot.number), (1, 2));
    next_look().await;
    assert!(poll!(&mut third).is_pending());
    drop(second);
    next_look().await;
    assert_eq!(within(third).await.slot.number, 2);
}

#[tokio::test]
async fn an_older_job_for_another_platform_holds_nobody_back() {
    let scene = Scene::new(1, "").await;
    let mut other = pin!(scene.job(1, "linux/arm64"));
    let mut new = pin!(scene.job(2, "linux/amd64"));
    assert!(poll!(&mut other).is_pending() && poll!(&mut new).is_pending());

    scene.free("engine", 1);
    next_look().await;
    assert_eq!(within(new).await.slot.worker.name, "engine");
    assert!(poll!(&mut other).is_pending());
}

#[tokio::test]
async fn a_cancelled_older_job_holds_nobody_back() {
    for given in [false, true] {
        let scene = Scene::new(1, "").await;
        let mut old = Box::pin(scene.job(1, "linux/amd64"));
        let mut new = pin!(scene.job(2, "linux/amd64"));
        assert!(poll!(&mut old).is_pending() && poll!(&mut new).is_pending());
        if given {
            // The slot is the older job's, which has not noticed yet.
            scene.free("engine", 1);
            next_look().await;
            assert!(poll!(&mut new).is_pending());
            assert_eq!(scene.db.occupied("engine", 1).unwrap(), 1);
            drop(old);
            assert_eq!(scene.db.occupied("engine", 1).unwrap(), 0);
        } else {
            drop(old);
            scene.free("engine", 1);
        }
        next_look().await;
        assert_eq!(within(new).await.slot.number, 1);
    }
}

#[tokio::test]
async fn a_job_gets_its_slot_while_it_waits_for_an_answer_from_aws() {
    let scene = Scene::new(1, AWS).await;
    fake::silent_ec2(&scene.pool).await;
    let mut old = pin!(scene.job(1, "linux/amd64"));
    let mut new = pin!(scene.job(2, "linux/amd64"));
    assert!(poll!(&mut old).is_pending() && poll!(&mut new).is_pending());
    // The older job is the one that asks AWS.
    let gate = scene.pool.slots.exclusive(fleet::RECONCILE_GATE).unwrap();
    assert!(gate.is_none());

    scene.free("engine", 1);
    next_look().await;
    assert!(poll!(&mut new).is_pending());
    assert_eq!(within(old).await.slot.worker.name, "engine");
}
