//! Jobs that the controller runs itself, on a worker with an engine per slot.
use super::*;
use crate::{
    RunOptions,
    config::Worker,
    engine::Placement,
    fleet::{Candidate, Inventory},
    queue::Ticket,
};
use std::{
    cell::Cell,
    fmt::Write as _,
    future::pending,
    path::Path,
    process::Command,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};
use tempfile::TempDir;

const HOUR: Duration = Duration::from_secs(3600);

const AWS: &str = "default_platform = 'linux/amd64'
[aws]
region = 'us-east-2'
tailscale_dns_suffix = 'tail.ts.net'
[[aws.instances]]
name = 'slots'
instance_id = 'i-0123456789abcdef0'
platform = 'linux/amd64'
slots = 2
port = 1234
slot_resources = { cpus = 2, memory_mib = 4096 }
";

struct Engine {
    /// How many sessions it lists.
    sessions: Arc<AtomicUsize>,
    queries: Arc<Mutex<Vec<String>>>,
}

impl Engine {
    fn queries(&self) -> Vec<String> {
        self.queries.lock().unwrap().clone()
    }

    fn asked(&self) -> usize {
        asked(&self.queries())
    }
}

/// One AWS worker and the engines of its slots.
struct Scene {
    dir: TempDir,
    pool: Pool,
    worker: Worker,
    engines: Vec<Engine>,
}

impl Scene {
    /// The engine of slot n lists `sessions[n - 1]` sessions.
    async fn new(sessions: &[usize]) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut engines = Vec::new();
        let mut routes = String::new();
        for (number, count) in (1_u16..).zip(sessions) {
            let sessions = Arc::new(AtomicUsize::new(*count));
            let listed = sessions.clone();
            let list = move |_| Sessions::Listed(listed.load(Ordering::SeqCst));
            let (api, queries) = fake::slot_api(number, Run::Exits(17), list).await;
            let own = dir.path().join(format!("slot-{number}"));
            std::fs::create_dir(&own).unwrap();
            let dagger = fake::dagger(&own, api, "exit 0");
            let port = 1233 + number;
            writeln!(routes, "*:{port}) exec '{}' ;;", dagger.display()).unwrap();
            engines.push(Engine { sessions, queries });
        }
        let dagger = dir.path().join("dagger");
        script(
            &dagger,
            &format!("case \"$DAGGER_ENGINE\" in\n{routes}esac\nexit 1"),
        );
        let pool = Pool::new(Config::parse(AWS).unwrap(), dir.path(), dagger).unwrap();
        let (slot, mut target) = leased("");
        target.slot_resources = Some(SlotResources {
            cpus: 2.try_into().unwrap(),
            memory_mib: 4096.try_into().unwrap(),
        });
        let worker = Worker {
            slots: u16::try_from(sessions.len()).unwrap().try_into().unwrap(),
            engine: None,
            ..slot.worker.clone()
        };
        let candidate = Candidate {
            worker: worker.clone(),
            target: Some(target),
        };
        let config = pool.config.aws.as_ref().unwrap();
        let inventory = Inventory::fixture(config, Inventory::ALWAYS_CURRENT, vec![candidate]);
        pool.slots
            .save_state("aws-inventory.json", &inventory)
            .unwrap();
        Self {
            dir,
            pool,
            worker,
            engines,
        }
    }

    /// Runs a job that may wait for a slot for `wait`, while `meanwhile` happens.
    async fn run(
        &self,
        wait: Duration,
        meanwhile: impl Future<Output = ()>,
    ) -> Result<StorageResult> {
        let options = RunOptions {
            wait_for_slot: wait,
            ..RunOptions::default()
        };
        let logs = self.dir.path().join("logs");
        let ticket = Ticket::reserved(7, self.pool.request(&options), logs);
        let cancel = CancellationToken::new();
        let job = fake::leased::job(self.dir.path());
        let placement = Placement::Scheduled(None);
        tokio::select! {
            result = self.pool.execute_ticket(job, options, &ticket, &cancel, placement) => result,
            () = async { meanwhile.await; pending().await } => unreachable!(),
        }
    }

    /// Whether a job has a slot of the worker.
    fn taken(&self) -> bool {
        self.pool.slots.occupied(&self.worker).unwrap() > 0
    }
}

/// Writes an executable shell script. Another process writes the file: a child
/// that another test starts in the meantime could inherit an open file of this
/// one, and running the script would then fail with "Text file busy".
fn script(path: &Path, commands: &str) {
    let written = Command::new("/bin/sh")
        .args([
            "-c",
            r#"printf '#!/bin/sh\n%s\n' "$2" >"$1" && chmod 700 "$1""#,
        ])
        .arg("sh")
        .arg(path)
        .arg(commands)
        .status()
        .unwrap();
    assert!(written.success(), "writing {}", path.display());
}

/// Waits in real time, as the clock of Tokio may be moved.
async fn until(reached: impl Fn() -> bool) {
    let started = std::time::Instant::now();
    while !reached() {
        assert!(started.elapsed() < MINUTE, "the job did not get this far");
        sleep(Duration::from_millis(5)).await;
    }
}

/// Moves the clock on without the wait.
async fn skip(time: Duration) {
    tokio::time::pause();
    tokio::time::advance(time).await;
    tokio::time::resume();
}

#[tokio::test]
async fn a_controller_job_leaves_an_occupied_slot_for_another_one() {
    // The second is a job that does not wait for a slot to become free.
    for wait in [HOUR, Duration::ZERO] {
        let scene = Scene::new(&[2, 1]).await;
        let [occupied, free] = &scene.engines[..] else {
            panic!("the worker has two slots");
        };
        let give_up = async {
            until(|| occupied.asked() > 0).await;
            assert_eq!(free.asked(), 0);
            skip(Duration::from_secs(16)).await;
        };
        let command = scene.run(wait, give_up).await.unwrap().command;
        assert_eq!((command.exit_code, command.slot), (17, 2));
        assert_eq!(started(&occupied.queries()), None);
        assert!(started(&free.queries()).is_some());
        // The time on the slot it left counts as queueing only.
        let timing = command.timing;
        assert!(timing.queue_ms >= 16_000, "{timing:?}");
        assert!(
            timing.connection_ms.unwrap() + 16_000 <= timing.queue_ms,
            "{timing:?}"
        );
    }
}

#[tokio::test]
async fn a_controller_job_that_does_not_wait_ends_when_every_slot_is_occupied() {
    let scene = Scene::new(&[2]).await;
    let engine = &scene.engines[0];
    let give_up = async {
        until(|| engine.asked() > 0).await;
        skip(Duration::from_secs(43)).await;
    };
    let error = scene.run(Duration::ZERO, give_up).await.err().unwrap();
    assert_eq!(outcome_of(&error), Some(Outcome::QueueDeadline));
    assert_eq!(timing_of(&error).unwrap().connection_ms, None);
    let error = format!("{error:#}");
    assert!(
        error.contains("slot 1: worker readiness timed out"),
        "{error}"
    );
    assert_eq!(started(&engine.queries()), None);
}

#[tokio::test]
async fn a_controller_job_tries_the_slot_again_after_a_pause() {
    let scene = Scene::new(&[2]).await;
    let engine = &scene.engines[0];
    let before = Cell::new(0);
    let free_later = async {
        until(|| engine.asked() > 0).await;
        skip(LIMIT).await;
        until(|| !scene.taken()).await;
        assert_eq!(started(&engine.queries()), None);
        before.set(engine.asked());
        engine.sessions.store(1, Ordering::SeqCst);
        while !scene.taken() {
            skip(Duration::from_millis(1100)).await;
            sleep(Duration::from_millis(5)).await;
        }
    };
    let command = scene.run(HOUR, free_later).await.unwrap().command;
    assert_eq!(command.exit_code, 17);
    assert_eq!(engine.asked(), before.get() + 1);
    let timing = command.timing;
    let limit = u64::try_from(LIMIT.as_millis()).unwrap();
    assert!(
        timing.connection_ms.unwrap() + limit <= timing.queue_ms,
        "{timing:?}"
    );
}
