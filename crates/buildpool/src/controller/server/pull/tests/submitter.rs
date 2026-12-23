//! A real submitter, and a real agent with a stand-in engine, whose controller
//! goes away and comes back on the same database (bp-0jo.48).
use super::*;
use crate::{
    Config, ContainerSource, Job, JobResult, Network, Networks, Pool, RunOptions,
    controller::{
        Submission,
        agent::{self, Link, PullOutcome, PullStatus},
        database::Database,
        server::run,
    },
    engine::fake::{self, Run},
};
use axum::{body::Bytes, http::Uri};
use std::{
    fs,
    future::pending,
    path::{Path, PathBuf},
    sync::Mutex,
    time::Duration,
};
use tokio::{
    net::UnixListener,
    task::JoinHandle,
    time::{Instant, sleep, timeout},
};

mod ended;
mod keyed;

/// Turns a hang into a failure.
const HANG: Duration = Duration::from_secs(120);

/// Leases that no agent here gives up by itself. What is left that depends on
/// the speed of the machine is the controller's own lease of 30 seconds.
const PATIENT: agent::Terms = agent::Terms {
    renewal: Duration::from_millis(50),
    retry: Duration::from_millis(50),
    lease: HANG,
    margin: Duration::from_secs(1),
    binding: HANG,
};

/// The proxy in front of the controller. Its address stays the same when the
/// controller restarts, and it fails every request while there is none.
#[derive(Default)]
struct Front {
    controller: Mutex<Option<SocketAddr>>,
    /// Loses the answer to the next submission, and the controller with it.
    lose_submission: Mutex<bool>,
    /// The paths of the requests that got no answer.
    unanswered: Mutex<Vec<String>>,
}

impl Front {
    async fn relay(
        State(front): State<Arc<Self>>,
        uri: Uri,
        headers: axum::http::HeaderMap,
        body: Bytes,
    ) -> Response {
        let controller = *front.controller.lock().unwrap();
        if let Some(controller) = controller {
            let mut request = reqwest::Client::new()
                .post(format!("http://{controller}{uri}"))
                .body(body);
            for name in [AUTHORIZATION, axum::http::header::CONTENT_TYPE] {
                request = request.header(&name, &headers[&name]);
            }
            if let Ok(answer) = request.send().await {
                let status = answer.status();
                let answer = answer.bytes().await.unwrap();
                let submission = uri.path() == "/v1/local/submit";
                if !submission || !std::mem::take(&mut *front.lose_submission.lock().unwrap()) {
                    return (status, answer).into_response();
                }
                assert!(status.is_success());
                *front.controller.lock().unwrap() = None;
            }
        }
        let path = uri.path().to_owned();
        front.unanswered.lock().unwrap().push(path);
        StatusCode::BAD_GATEWAY.into_response()
    }

    fn count(&self, path: &str) -> usize {
        let unanswered = self.unanswered.lock().unwrap();
        unanswered.iter().filter(|seen| *seen == path).count()
    }

    /// Waits until `more` further requests to `path` got no answer.
    async fn fails(&self, path: &str, more: usize) {
        let count = self.count(path) + more;
        while self.count(path) < count {
            sleep(Duration::from_millis(1)).await;
        }
    }
}

struct Controller {
    app: App,
    task: JoinHandle<Result<()>>,
}

impl Controller {
    fn database(&self) -> &Database {
        self.app.database.direct()
    }

    /// The numbers and states of all jobs.
    fn jobs(&self) -> Vec<(i64, String)> {
        let jobs = self.database().list(None, 10).unwrap();
        jobs.into_iter().map(|job| (job.id, job.status)).collect()
    }
}

struct Scene {
    tmp: tempfile::TempDir,
    front: Arc<Front>,
    submitter: PullClient,
    worker: PullClient,
    pool: Pool,
    running: CancellationToken,
    finish: CancellationToken,
}

impl Scene {
    /// A scene without a controller, whose jobs run until `finish` is
    /// cancelled and then exit with status 17.
    async fn new() -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        for name in ["controller", "state", "source"] {
            fs::create_dir(root.join(name)).unwrap();
        }
        let (running, finish) = (CancellationToken::new(), CancellationToken::new());
        let api = fake::session_api(Run::Held {
            running: running.clone(),
            finish: finish.clone(),
            exit: 17,
        })
        .await;
        let engine = root.join("engine.sock");
        let socket = UnixListener::bind(&engine).unwrap();
        tokio::spawn(async move {
            while let Ok((stream, _)) = socket.accept().await {
                tokio::spawn(crate::engine_probe::answer(stream));
            }
        });
        let config = format!(
            "default_platform = 'linux/amd64'\n[[workers]]\nname = 'studio'\nprovider = 'mac'\n\
             platform = 'linux/amd64'\nengine = 'unix://{}'\nslots = 1",
            engine.display()
        );
        let dagger = fake::dagger(root, api, "exit 0");
        let pool = Pool::new(Config::parse(&config).unwrap(), &root.join("state"), dagger);

        let front = Arc::new(Front::default());
        let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", socket.local_addr().unwrap());
        let relay = Router::new()
            .fallback(Front::relay)
            .with_state(front.clone());
        tokio::spawn(async move { axum::serve(socket, relay).await });
        let client = |symbol: &str| PullClient::new(&url, &symbol.repeat(64)).unwrap();
        Self {
            front,
            submitter: client("b"),
            worker: client("a"),
            pool: pool.unwrap(),
            running,
            finish,
            tmp,
        }
    }

    fn state(&self) -> PathBuf {
        self.tmp.path().join("state")
    }

    /// Starts a controller on the scene's one database.
    async fn start(&self) -> Controller {
        let app = test_state(&self.tmp.path().join("controller"));
        let mut policy = policy();
        policy.workers[0].platform = "linux/amd64".into();
        let bound = policy.bind(&app.token, None, None).await.unwrap();
        let address = bound.socket.local_addr().unwrap();
        let admin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let task = tokio::spawn(run(app.clone(), admin, Some(bound)));
        *self.front.controller.lock().unwrap() = Some(address);
        Controller { app, task }
    }

    async fn stop(&self, controller: Controller) {
        *self.front.controller.lock().unwrap() = None;
        controller.app.shutdown.cancel();
        controller.task.await.unwrap().unwrap();
    }

    fn submission(&self) -> Submission {
        let offline = Network::None {};
        Submission {
            job: Job {
                source: self.tmp.path().join("source"),
                container: ContainerSource::Image(format!("alpine@sha256:{}", "0".repeat(64))),
                argv: vec!["check".into()],
                env: Default::default(),
                network: Networks {
                    build: offline.clone(),
                    run: offline,
                },
                exclude: Vec::new(),
                caches: Default::default(),
                fresh: true,
                output: None,
            },
            options: RunOptions::default(),
        }
    }

    async fn submit(&self, shutdown: impl Future<Output = ()>) -> Result<Option<JobResult>> {
        let (pool, state) = (&self.pool, self.state());
        agent::submit(&self.submitter, pool, &state, self.submission(), shutdown).await
    }

    async fn serve(&self, stop: &CancellationToken) {
        self.serve_on(PATIENT, stop).await;
    }

    async fn serve_on(&self, terms: agent::Terms, stop: &CancellationToken) {
        let (state, stopped) = (self.state(), stop.cancelled());
        agent::serve_on(&self.worker, &self.pool, &state, 1, terms, stopped)
            .await
            .unwrap();
    }

    /// The entries in the spool of foreground jobs.
    fn spooled(&self) -> usize {
        entries(&self.state().join("local-jobs"))
    }
}

fn entries(dir: &Path) -> usize {
    let entries = fs::read_dir(dir).unwrap();
    let names = entries.map(|entry| entry.unwrap().file_name());
    names
        .filter(|name| name.to_str().is_some_and(identifier))
        .count()
}

/// Submits a job that an agent runs, while `drive` moves the controller.
/// Returns the result and the last controller.
async fn driven(
    scene: &Scene,
    drive: impl AsyncFnOnce() -> Controller,
) -> (Option<JobResult>, Controller) {
    let stop = CancellationToken::new();
    let submitted = async {
        let result = scene.submit(pending()).await;
        stop.cancel();
        result
    };
    let all = async { tokio::join!(submitted, scene.serve(&stop), drive()) };
    let (result, (), controller) = timeout(HANG, all).await.unwrap();
    (result.unwrap(), controller)
}

#[tokio::test]
async fn a_foreground_job_ends_with_its_own_exit_code_after_a_restart() {
    let scene = Scene::new().await;
    let first = scene.start().await;
    let (result, controller) = driven(&scene, async || {
        scene.running.cancelled().await;
        scene.stop(first).await;
        scene.front.fails("/v1/local/status", 3).await;
        let next = scene.start().await;
        scene.finish.cancel();
        next
    })
    .await;
    assert_eq!(result.unwrap().exit_code, 17);
    assert_eq!(controller.jobs(), [(1, "failed".into())]);
    assert_eq!(scene.front.count("/v1/local/cancel"), 0);
    assert_eq!(scene.spooled(), 0);
}

#[tokio::test]
async fn a_submission_whose_answer_was_lost_is_the_same_job_after_a_restart() {
    let scene = Scene::new().await;
    let first = scene.start().await;
    *scene.front.lose_submission.lock().unwrap() = true;
    scene.finish.cancel();
    let (result, controller) = driven(&scene, async || {
        scene.front.fails("/v1/local/submit", 3).await;
        assert_eq!(first.jobs().len(), 1);
        scene.stop(first).await;
        scene.start().await
    })
    .await;
    assert_eq!(result.unwrap().exit_code, 17);
    assert_eq!(controller.jobs(), [(1, "failed".into())]);
}

#[tokio::test]
async fn an_interruption_during_an_outage_cancels_the_job_once_the_controller_is_back() {
    let scene = Scene::new().await;
    let first = scene.start().await;
    let (stop, interrupt) = (CancellationToken::new(), CancellationToken::new());
    let front = &scene.front;
    let drive = async {
        scene.running.cancelled().await;
        scene.stop(first).await;
        front.fails("/v1/local/status", 1).await;
        interrupt.cancel();
        front.fails("/v1/local/cancel", 1).await;
        // The submitter no longer waits for the job.
        let asked = front.count("/v1/local/status");
        front.fails("/v1/local/cancel", 2).await;
        assert_eq!(front.count("/v1/local/status"), asked);
        scene.start().await
    };
    let submitted = async {
        let (result, controller) = tokio::join!(scene.submit(interrupt.cancelled()), drive);
        assert!(result.unwrap().is_none());
        // The agent learns of the cancellation when it renews its lease.
        while controller.jobs() != [(1, "cancelled".into())] {
            sleep(Duration::from_millis(1)).await;
        }
        stop.cancel();
    };
    timeout(HANG, async { tokio::join!(submitted, scene.serve(&stop)) })
        .await
        .unwrap();
}

#[tokio::test]
async fn an_interrupted_submission_that_never_arrived_leaves_no_job() {
    let scene = Scene::new().await;
    let state = scene.state();
    // An agent that ran once, so that it accepts keyed jobs.
    let stopped = CancellationToken::new();
    stopped.cancel();
    scene.serve(&stopped).await;
    let interrupt = CancellationToken::new();
    let link = Link::new(&scene.submitter);
    let keyed = agent::submit_keyed(
        &link,
        &scene.pool,
        &state,
        scene.submission(),
        "key-1",
        interrupt.cancelled(),
    );
    let drive = async {
        scene.front.fails("/v1/local/submit", 3).await;
        interrupt.cancel();
        scene.front.fails("/v1/local/cancel", 1).await;
        scene.start().await
    };
    let both = async { tokio::join!(keyed, drive) };
    let (job, controller) = timeout(HANG, both).await.unwrap();
    assert!(job.unwrap().is_none());
    assert_eq!(controller.jobs(), []);
}

#[tokio::test]
async fn a_watcher_and_a_log_reader_outlast_a_restart() {
    let scene = Scene::new().await;
    let state = scene.state();
    let stopped = CancellationToken::new();
    stopped.cancel();
    scene.serve(&stopped).await;
    let first = scene.start().await;
    let client = &scene.submitter;
    let submission = scene.submission();
    let job = agent::submit_durable(client, &scene.pool, &state, submission, None, true)
        .await
        .unwrap();
    scene.stop(first).await;
    let drive = async {
        // Each of the two asked at least three times.
        scene.front.fails("/v1/local/status", 10).await;
        let next = scene.start().await;
        assert!(job.cancel(&Link::new(client)).await.unwrap());
        next
    };
    let all = async { tokio::join!(job.report(client), job.follow(client, 0), drive) };
    let (report, page, controller) = timeout(HANG, all).await.unwrap();
    assert_eq!(report.status, PullStatus::Cancelled, "{report:?}");
    page.unwrap();
    assert_eq!(controller.jobs(), [(1, "cancelled".into())]);
}

#[tokio::test]
async fn an_outage_over_the_limit_ends_a_foreground_job_and_a_watcher_but_no_detached_job() {
    let scene = Scene::new().await;
    let state = scene.state();
    let stopped = CancellationToken::new();
    stopped.cancel();
    scene.serve(&stopped).await;
    let first = scene.start().await;
    let client = &scene.submitter;
    let submission = scene.submission();
    let job = agent::submit_durable(client, &scene.pool, &state, submission, None, true)
        .await
        .unwrap();
    let drive = async {
        while first.jobs().len() < 2 {
            sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(scene.spooled(), 1);
        scene.stop(first).await;
        // From here on every request fails, whether the front answers it in
        // the time that is skipped or not.
        scene.front.fails("/v1/local/status", 2).await;
        tokio::time::pause();
        Instant::now()
    };
    let submitted = async { (scene.submit(pending()).await, Instant::now()) };
    let watched = async { (job.report(client).await, Instant::now()) };
    let ((result, gave_up), (report, left), away) = tokio::join!(submitted, watched, drive);
    // The outage began just before the clock stopped for one of the two, and
    // at its next request for the other. The requests around it take up to
    // five seconds each.
    for waited in [gave_up - away, left - away] {
        assert!((50..90).contains(&waited.as_secs()), "{waited:?}");
    }
    let error = format!("{:#}", result.err().unwrap());
    let message = "the controller did not answer for 60 seconds";
    assert!(error.starts_with(message), "{error}");
    assert_eq!(scene.spooled(), 0);
    assert_eq!(
        (report.status, report.outcome),
        (PullStatus::Unknown, PullOutcome::Infrastructure)
    );
    assert!(report.error.unwrap().starts_with(message));

    tokio::time::resume();
    let next = scene.start().await;
    let detached = (job.id(), "queued".to_owned());
    assert!(next.jobs().contains(&detached));
}
