//! Agents that lease AWS slots, and how they get through controller outages.
use super::*;
use crate::{
    Outcome,
    controller::pull::Remote,
    engine::fake::{self, Run},
};
use axum::{
    Json, Router,
    extract::{Query, State},
    http::StatusCode,
    routing::post,
};
use std::{collections::HashMap, os::unix::fs::PermissionsExt, sync::Mutex};
use tokio::net::TcpListener;

/// An agent leasing AWS slots.
const LEASING: &str = "default_platform = 'linux/amd64'
[[workers]]
name = 'aws'
provider = 'aws'
platform = 'linux/amd64'
slots = 1
engine = 'tailscale://tail.ts.net:1234'";
mod engine_fault;
type Answer<T> = Result<T, StatusCode>;
const DOWN: Answer<bool> = Err(StatusCode::INTERNAL_SERVER_ERROR);

/// What an agent asks its controller.
enum Call {
    Poll,
    Renew,
    Complete(Box<Completion>),
}

/// A controller with one job. It replies to a call as `answer` says, from how
/// many calls of its kind came before. `true` to a poll leases the job.
struct Controller {
    ticket: LocalTicket,
    answer: Box<dyn Fn(Call, u64) -> Answer<bool> + Send + Sync>,
    /// The session and nonce of every poll.
    polls: Arc<Mutex<Vec<[String; 2]>>>,
    renewals: AtomicU64,
    completions: AtomicU64,
}

async fn poll(
    State(controller): State<Arc<Controller>>,
    Json(poll): Json<Poll>,
) -> Answer<Json<Option<Lease>>> {
    let number = {
        let mut polls = controller.polls.lock().unwrap();
        polls.push([poll.session.clone(), poll.nonce]);
        polls.len() as u64 - 1
    };
    let leases = (controller.answer)(Call::Poll, number)?;
    let id = "i-0123456789abcdef0";
    Ok(Json(leases.then(|| Lease {
        job_id: 13,
        token: "a".repeat(64),
        slot: poll.slot,
        session: poll.session,
        ticket: controller.ticket.clone(),
        remote: Some(Remote {
            worker: format!("ec2-{id}"),
            slot: 1,
            endpoint: format!("tcp://buildpool-{id}.tail.ts.net:1234"),
            market: crate::Market::Spot,
            slot_resources: None,
        }),
        egress: None,
    })))
}

async fn renew(State(controller): State<Arc<Controller>>) -> Answer<Json<bool>> {
    let number = controller.renewals.fetch_add(1, Ordering::SeqCst);
    (controller.answer)(Call::Renew, number).map(Json)
}

async fn complete(
    State(controller): State<Arc<Controller>>,
    Query(query): Query<HashMap<String, String>>,
    Json(mut completion): Json<Completion>,
) -> Answer<Json<bool>> {
    completion.engine = query
        .get("engine")
        .and_then(|name| crate::controller::EngineFault::parse(name));
    completion.cut = query.get("ended").and_then(|name| Cut::parse(name));
    let number = controller.completions.fetch_add(1, Ordering::SeqCst);
    (controller.answer)(Call::Complete(completion.into()), number).map(Json)
}

/// An agent and the job spooled for it.
struct Scene {
    _tmp: tempfile::TempDir,
    root: PathBuf,
    pool: Pool,
    pending: spool::Pending,
    polls: Arc<Mutex<Vec<[String; 2]>>>,
}

impl Scene {
    /// The agent dials `engine` for every leased one, and runs the `dagger`
    /// that is made in the given directory.
    fn new(engine: &str, dagger: impl FnOnce(&Path) -> PathBuf) -> Result<Self> {
        let tmp = fixture()?;
        let root = tmp.path().canonicalize()?;
        let mut pool = Pool::new(Config::parse(LEASING)?, &root, dagger(&root))?;
        pool.dial_leased_engines(engine.trim_start_matches("tcp://").into());
        let base = spool::root(&root)?;
        let pending = spool::Pending::stage(
            &base,
            submission(&root),
            "linux/amd64".into(),
            60_000,
            true,
            &CancellationToken::new(),
        )?;
        pending.bind(13)?;
        Ok(Self {
            _tmp: tmp,
            root,
            pool,
            pending,
            polls: Arc::default(),
        })
    }

    /// A scene whose engine works. A job on it goes as `run` says, and its
    /// session closes with the shell command `closing`.
    async fn working(run: Run, closing: &str) -> Result<Self> {
        let (engine, _) = fake::engine(0).await;
        let api = fake::session_api(run).await;
        Self::new(&engine, |dir| fake::dagger(dir, api, closing))
    }

    /// Runs the agent until `stop`.
    async fn serve(
        &self,
        stop: &CancellationToken,
        answer: impl Fn(Call, u64) -> Answer<bool> + Send + Sync + 'static,
    ) -> Result<()> {
        self.serve_on(TERMS, stop, answer).await
    }

    async fn serve_on(
        &self,
        terms: Terms,
        stop: &CancellationToken,
        answer: impl Fn(Call, u64) -> Answer<bool> + Send + Sync + 'static,
    ) -> Result<()> {
        let controller = Controller {
            ticket: self.pending.ticket.clone(),
            answer: Box::new(answer),
            polls: self.polls.clone(),
            renewals: AtomicU64::new(0),
            completions: AtomicU64::new(0),
        };
        let app = Router::new()
            .route("/v1/worker/poll", post(poll))
            .route("/v1/worker/renew", post(renew))
            .route("/v1/worker/complete", post(complete))
            .with_state(Arc::new(controller));
        let socket = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", socket.local_addr()?);
        let client = PullClient::new(&url, &"f".repeat(64))?;
        timeout(Duration::from_secs(60), async {
            tokio::select! {
                result = axum::serve(socket, app) => result.map_err(anyhow::Error::from),
                result = serve_on(
                    &client, &self.pool, &self.root, 1, terms, stop.cancelled(),
                ) => result,
            }
        })
        .await
        .context("the agent did not stop")?
    }

    /// The outcome that the agent recorded for a job without a result.
    fn outcome(&self) -> Result<Outcome> {
        let outcome = fs::read(self.pending.dir().join("outcome"))?;
        Ok(serde_json::from_slice(&outcome)?)
    }
}

#[test]
fn a_leased_job_may_wait_for_its_engine_on_top_of_its_own_budgets() -> Result<()> {
    let tmp = fixture()?;
    let root = tmp.path().canonicalize()?;
    let budget = |config: &str| {
        let pool = Pool::new(Config::parse(config)?, &root, PathBuf::from("dagger"))?;
        let mut submission = submission(&root);
        submission.options.platform = None;
        admit(&pool, submission).map(|(.., budget)| budget)
    };
    assert_eq!(budget(LEASING)?, budget(CONFIG)? + LEASED_SETUP);
    Ok(())
}

#[tokio::test]
async fn a_lease_stays_renewed_while_its_engine_starts_and_ends_when_withdrawn() -> Result<()> {
    renewed_until_withdrawn(|_, _| true).await
}

#[tokio::test]
async fn a_job_outlives_renewals_that_the_controller_could_not_answer() -> Result<()> {
    // The very first renewal fails, and the second one during the wait.
    renewed_until_withdrawn(|waiting, number| number != u64::from(waiting)).await
}

/// Leases a job whose engine never starts and withdraws it during the wait.
/// `answers` says whether the controller answers a renewal or fails, from
/// whether the job already waits and how many renewals came before in that
/// phase.
async fn renewed_until_withdrawn(answers: fn(bool, u64) -> bool) -> Result<()> {
    // Stands for the leased name: connections succeed and nothing answers.
    let silent = TcpListener::bind("127.0.0.1:0").await?;
    let scene = Scene::new(&silent.local_addr()?.to_string(), |_| {
        PathBuf::from("/usr/bin/false")
    })?;
    let probed = Arc::new(AtomicBool::new(false));
    let seen = probed.clone();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((stream, _)) = silent.accept().await {
            held.push(stream);
            seen.store(true, Ordering::SeqCst);
        }
    });
    // Four renewals fall into the wait. The next one finds the lease withdrawn,
    // by a cancellation or an interruption notice.
    let renewals = Arc::new(AtomicU64::new(0));
    let renewed = renewals.clone();
    let before = AtomicU64::new(0);
    let stop = CancellationToken::new();
    let signal = stop.clone();
    let completed = Arc::new(Mutex::new(None));
    let received = completed.clone();
    let served = scene.serve(&stop, move |call, _| match call {
        Call::Poll => Ok(true),
        Call::Renew => {
            let waiting = probed.load(Ordering::SeqCst);
            let phase = if waiting { &renewed } else { &before };
            let number = phase.fetch_add(1, Ordering::SeqCst);
            if answers(waiting, number) {
                Ok(!waiting || number < 4)
            } else {
                DOWN
            }
        }
        Call::Complete(completion) => {
            *received.lock().unwrap() = Some(completion);
            signal.cancel();
            Ok(false)
        }
    });
    served.await?;
    assert_eq!(renewals.load(Ordering::SeqCst), 5);
    let completion = completed.lock().unwrap().take().context("no completion")?;
    assert_eq!((completion.lease.job_id, completion.exit_code), (13, None));
    // A wait cut short says nothing about the engine.
    assert_eq!(completion.engine, None);
    // The controller learns how long the job waited: three renewal periods lie
    // between the first and the last of those renewals.
    assert!(completion.timing.connection_ms.unwrap() >= 150);
    let pool = &scene.pool;
    assert!(pool.reserve_local(local(pool)?, 1)?.is_some());
    Ok(())
}

#[tokio::test]
async fn an_outage_that_outlasts_the_time_limit_cancels_the_running_job() -> Result<()> {
    let running = CancellationToken::new();
    let scene = Scene::working(Run::Endless(running.clone()), "exit 0").await?;
    let failed = Arc::new(AtomicU64::new(0));
    let failures = failed.clone();
    let stop = CancellationToken::new();
    let signal = stop.clone();
    let completed = Arc::new(Mutex::new(None));
    let received = completed.clone();
    let served = scene.serve(&stop, move |call, _| match call {
        Call::Poll => Ok(true),
        // The controller is out of reach from the moment the job runs.
        Call::Renew if running.is_cancelled() => {
            failures.fetch_add(1, Ordering::SeqCst);
            DOWN
        }
        Call::Renew => Ok(true),
        Call::Complete(completion) => {
            *received.lock().unwrap() = Some(completion);
            signal.cancel();
            Ok(true)
        }
    });
    served.await?;
    // The job went on through the first failures, and was stopped in the end.
    assert!(failed.load(Ordering::SeqCst) > 1);
    let completion = completed.lock().unwrap().take().context("no completion")?;
    assert_eq!((completion.lease.job_id, completion.exit_code), (13, None));
    assert_eq!(completion.cut, Some(Cut::Stopped));
    assert!(completion.timing.dagger_session_ms.is_some());
    assert_eq!(scene.outcome()?, Outcome::Cancelled);
    // Its submitter does not take the cancelled run for a finished one.
    assert!(!spool::acknowledged(scene.pending.dir()));
    Ok(())
}

/// Terms under which no renewal is due while a job runs.
const UNHURRIED: Terms = Terms {
    renewal: Duration::from_secs(600),
    lease: Duration::from_secs(600),
    ..TERMS
};

/// Runs one job whose renewals are answered as `renew` says, from how many came
/// before, on [`UNHURRIED`] terms. Returns the agent's report.
async fn reported(
    scene: &Scene,
    renew: impl Fn(u64) -> bool + Send + Sync + 'static,
) -> Result<Completion> {
    let stop = CancellationToken::new();
    let signal = stop.clone();
    let completed = Arc::new(Mutex::new(None));
    let received = completed.clone();
    let served = scene.serve_on(UNHURRIED, &stop, move |call, number| match call {
        Call::Poll => Ok(true),
        Call::Renew => Ok(renew(number)),
        Call::Complete(completion) => {
            *received.lock().unwrap() = Some(*completion);
            signal.cancel();
            Ok(true)
        }
    });
    served.await?;
    let completion = completed.lock().unwrap().take();
    completion.context("no completion")
}

#[tokio::test]
async fn a_submitter_is_only_reported_as_gone_if_the_agent_saw_it_wait() -> Result<()> {
    // Its lock is gone before the agent looks, or once the job has its lease.
    for (seen, cut) in [(false, None), (true, Some(Cut::Abandoned))] {
        let scene = Scene::working(Run::Exits(0), "exit 0").await?;
        let alive = scene.pending.dir().join("alive");
        if !seen {
            fs::remove_file(&alive)?;
        }
        let renew = move |_| {
            fs::remove_file(&alive).unwrap();
            true
        };
        let completion = reported(&scene, renew).await?;
        assert_eq!((completion.exit_code, completion.cut), (None, cut));
    }
    Ok(())
}

#[tokio::test]
async fn a_submitter_whose_lock_cannot_be_read_is_not_reported_as_gone() -> Result<()> {
    let scene = Scene::working(Run::Exits(0), "exit 0").await?;
    let alive = scene.pending.dir().join("alive");
    let renew = move |_| {
        fs::set_permissions(&alive, fs::Permissions::from_mode(0o000)).unwrap();
        true
    };
    let completion = reported(&scene, renew).await?;
    assert_eq!((completion.exit_code, completion.cut), (None, None));
    Ok(())
}

#[tokio::test]
async fn a_job_that_failed_just_before_its_agent_stops_is_not_reported_as_stopped() -> Result<()> {
    let scene = Scene::working(Run::Fails, "exit 0").await?;
    let stop = CancellationToken::new();
    let completed = Arc::new(Mutex::new(None));
    let received = completed.clone();
    let served = scene.serve_on(UNHURRIED, &stop, move |call, _| match call {
        Call::Poll | Call::Renew => Ok(true),
        Call::Complete(completion) => {
            *received.lock().unwrap() = Some(completion);
            Ok(true)
        }
    });
    // Polled before the agent, and in the same task. The agent is therefore
    // told to stop before it learns that the run has recorded its failure.
    let failed = std::future::poll_fn(|_| {
        if spool::has_result(scene.pending.dir()) {
            stop.cancel();
        }
        std::task::Poll::<()>::Pending
    });
    tokio::select! {
        biased;
        () = failed => {}
        served = served => served?,
    }
    let completion = completed.lock().unwrap().take().context("no completion")?;
    assert_eq!((completion.exit_code, completion.cut), (None, None));
    assert_eq!(scene.outcome()?, Outcome::InfrastructureError);
    Ok(())
}

#[tokio::test]
async fn a_job_whose_lease_was_lost_before_it_started_is_reported_as_stopped() -> Result<()> {
    // The agent renews the lease twice before it starts the job.
    for lost in [0, 1] {
        let scene = Scene::working(Run::Exits(0), "exit 0").await?;
        let completion = reported(&scene, move |number| number < lost).await?;
        let ended = (completion.exit_code, completion.cut);
        assert_eq!(ended, (None, Some(Cut::Stopped)), "{lost}");
        assert!(!spool::has_result(scene.pending.dir()), "{lost}");
    }
    Ok(())
}

#[tokio::test]
async fn a_job_that_failed_by_itself_is_not_reported_as_ended_by_the_agent() -> Result<()> {
    // Whether its submitter still waits or was killed just before the end.
    for killed in [false, true] {
        let scene = Scene::working(Run::Fails, "exit 0").await?;
        let alive = scene.pending.dir().join("alive");
        let renew = move |number| {
            if killed && number == 1 {
                fs::remove_file(&alive).unwrap();
            }
            true
        };
        let completion = reported(&scene, renew).await?;
        assert_eq!((completion.exit_code, completion.cut), (None, None));
        assert_eq!(scene.outcome()?, Outcome::InfrastructureError, "{killed}");
    }
    Ok(())
}

#[tokio::test]
async fn a_finished_job_is_reported_after_a_short_outage() -> Result<()> {
    let scene = Scene::working(Run::Fails, "exit 0").await?;
    let stop = CancellationToken::new();
    let signal = stop.clone();
    let served = scene.serve(&stop, move |call, number| match call {
        Call::Poll | Call::Renew => Ok(true),
        Call::Complete(_) if number < 5 => DOWN,
        Call::Complete(_) => {
            signal.cancel();
            Ok(true)
        }
    });
    served.await?;
    assert!(spool::acknowledged(scene.pending.dir()));
    assert_eq!(scene.outcome()?, Outcome::InfrastructureError);
    Ok(())
}

#[tokio::test]
async fn an_agent_keeps_serving_after_an_outage_that_outlasts_a_lease() -> Result<()> {
    let scene = Scene::working(Run::Fails, "exit 0").await?;
    let stop = CancellationToken::new();
    let signal = stop.clone();
    let served = scene.serve(&stop, move |call, number| match call {
        Call::Renew => Ok(true),
        Call::Complete(_) => DOWN,
        Call::Poll => match number {
            0 => Ok(true),
            1..4 => DOWN,
            _ => {
                signal.cancel();
                Ok(false)
            }
        },
    });
    served.await?;
    assert!(stop.is_cancelled());
    assert!(!spool::acknowledged(scene.pending.dir()));
    Ok(())
}

#[tokio::test]
async fn a_poll_without_an_answer_is_repeated_until_it_gets_one() -> Result<()> {
    let scene = Scene::working(Run::Exits(0), "exit 0").await?;
    let stop = CancellationToken::new();
    let signal = stop.clone();
    let completed = Arc::new(Mutex::new(None));
    let received = completed.clone();
    let served = scene.serve(&stop, move |call, number| match call {
        // The first poll may have leased the job that the sixth one gets. The
        // agent polls twice in a row, so this outage spans three of its rounds.
        Call::Poll if number < 5 => DOWN,
        Call::Poll if number == 5 => Ok(true),
        Call::Poll => {
            if number == 7 {
                signal.cancel();
            }
            Ok(false)
        }
        Call::Renew => Ok(true),
        Call::Complete(completion) => {
            *received.lock().unwrap() = completion.exit_code;
            Ok(true)
        }
    });
    served.await?;
    let failure = spool::failure(scene.pending.dir())?;
    assert_eq!(*completed.lock().unwrap(), Some(0), "{failure:?}");
    let polls = scene.polls.lock().unwrap();
    assert!(polls[..6].iter().all(|poll| *poll == polls[0]));
    // A lease and an empty answer each end their poll.
    assert_ne!(polls[6], polls[5]);
    assert_ne!(polls[7], polls[6]);
    Ok(())
}

#[tokio::test]
async fn a_finished_job_is_reported_however_its_session_closes() -> Result<()> {
    for exit in [0, 17] {
        for closing in ["exit 0", "exit 3", "exec sleep 60"] {
            let mut scene = Scene::working(Run::Exits(exit), closing).await?;
            let pool = &mut scene.pool;
            pool.limit_closing(Duration::from_millis(100), Duration::from_millis(500));
            let stop = CancellationToken::new();
            let signal = stop.clone();
            let completed = Arc::new(Mutex::new(None));
            let received = completed.clone();
            let served = scene.serve(&stop, move |call, number| match call {
                Call::Poll if number == 0 => Ok(true),
                Call::Poll => {
                    signal.cancel();
                    Ok(false)
                }
                Call::Renew => Ok(true),
                Call::Complete(completion) => {
                    *received.lock().unwrap() = completion.exit_code;
                    Ok(true)
                }
            });
            served.await?;
            assert_eq!(*completed.lock().unwrap(), Some(exit), "{closing}");
            assert!(spool::acknowledged(scene.pending.dir()));
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_finished_job_is_reported_if_the_agent_stops_while_its_session_closes() -> Result<()> {
    let closing = ": >\"${0%/*}/closing\"\nexec sleep 60";
    let mut scene = Scene::working(Run::Exits(17), closing).await?;
    // Only the stop ends the wait for the session within the test's time.
    let pool = &mut scene.pool;
    pool.limit_closing(Duration::from_millis(100), Duration::from_secs(600));
    let marker = scene.root.join("closing");
    let stop = CancellationToken::new();
    let signal = stop.clone();
    let completed = Arc::new(Mutex::new(None));
    let received = completed.clone();
    let served = scene.serve(&stop, move |call, _| match call {
        Call::Poll => Ok(true),
        // The lease stays renewed while the session closes.
        Call::Renew => {
            if marker.exists() {
                signal.cancel();
            }
            Ok(true)
        }
        Call::Complete(completion) => {
            *received.lock().unwrap() = completion.exit_code;
            Ok(true)
        }
    });
    served.await?;
    assert_eq!(*completed.lock().unwrap(), Some(17));
    Ok(())
}

#[tokio::test]
async fn a_finished_job_whose_lease_is_lost_while_its_session_closes_is_refused() -> Result<()> {
    let closing = ": >\"${0%/*}/closing\"\nexec sleep 60";
    let mut scene = Scene::working(Run::Exits(17), closing).await?;
    // Only the lost lease ends the wait for the session within the test's time.
    let pool = &mut scene.pool;
    pool.limit_closing(Duration::from_millis(100), Duration::from_secs(600));
    let marker = scene.root.join("closing");
    let stop = CancellationToken::new();
    let signal = stop.clone();
    let completed = Arc::new(Mutex::new(Vec::new()));
    let received = completed.clone();
    let served = scene.serve(&stop, move |call, number| match call {
        Call::Poll if number == 0 => Ok(true),
        // The agent goes on to its next poll.
        Call::Poll => {
            signal.cancel();
            Ok(false)
        }
        Call::Renew => Ok(!marker.exists()),
        Call::Complete(completion) => {
            received.lock().unwrap().push(completion.exit_code);
            Ok(false)
        }
    });
    served.await?;
    // The command did end, and only the controller knows that it is too late.
    assert_eq!(*completed.lock().unwrap(), [Some(17)]);
    assert!(!spool::acknowledged(scene.pending.dir()));
    // The slot is free for the next job.
    let pool = &scene.pool;
    assert!(pool.reserve_local(local(pool)?, 1)?.is_some());
    Ok(())
}

#[tokio::test]
async fn an_agent_whose_credential_is_denied_ends() -> Result<()> {
    let scene = Scene::working(Run::Fails, "exit 0").await?;
    let denied = Err(StatusCode::UNAUTHORIZED);
    let never = CancellationToken::new();
    let served = scene.serve(&never, move |call, _| match call {
        Call::Poll | Call::Renew => Ok(true),
        Call::Complete(_) => denied,
    });
    let error = served.await.unwrap_err();
    assert!(error.to_string().contains("401"), "{error:#}");
    Ok(())
}

#[tokio::test]
async fn a_slot_whose_session_did_not_close_is_left_to_its_lease() -> Result<()> {
    for (closing, reports) in [("exit 0", 1), ("exit 3", 0)] {
        // The job ends by itself, or its lease is withdrawn while it runs.
        for withdrawn in [false, true] {
            let running = CancellationToken::new();
            let run = if withdrawn {
                Run::Endless(running.clone())
            } else {
                Run::Fails
            };
            let scene = Scene::working(run, closing).await?;
            let stop = CancellationToken::new();
            let signal = stop.clone();
            let reported = Arc::new(AtomicU64::new(0));
            let received = reported.clone();
            let served = scene.serve(&stop, move |call, number| match call {
                Call::Poll if number == 0 => Ok(true),
                // The agent is done with the job once it polls again.
                Call::Poll => {
                    signal.cancel();
                    Ok(false)
                }
                Call::Renew => Ok(!running.is_cancelled()),
                Call::Complete(_) => {
                    received.fetch_add(1, Ordering::SeqCst);
                    Ok(true)
                }
            });
            served.await?;
            let reported = reported.load(Ordering::SeqCst);
            assert_eq!(reported, reports, "{closing}, withdrawn: {withdrawn}");
        }
    }
    Ok(())
}
