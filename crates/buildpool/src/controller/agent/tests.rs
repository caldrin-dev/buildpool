use super::*;
use crate::{Config, ContainerSource, Job, Network, Networks, Output, RunOptions, Timing};
use std::{
    fs,
    path::PathBuf,
    sync::{Arc, atomic::AtomicU64},
};

const CONFIG: &str = r#"default_platform = "linux/arm64"
[[workers]]
name = "studio"
provider = "mac"
platform = "linux/arm64"
engine = "unix:///tmp/test-engine.sock"
slots = 2"#;

fn submission(root: &Path) -> Submission {
    Submission {
        job: Job {
            source: root.join("worktree"),
            container: ContainerSource::DockerContext(root.join("context")),
            argv: vec!["check".into()],
            env: Default::default(),
            network: Networks {
                build: Network::None {},
                run: Network::None {},
            },
            exclude: vec!["ignored".into()],
            caches: Default::default(),
            fresh: true,
            output: Some(Output {
                path: "product".into(),
                destination: root.join("published"),
            }),
        },
        options: RunOptions {
            platform: Some("linux/arm64".into()),
            ..RunOptions::default()
        },
    }
}

fn fixture() -> Result<tempfile::TempDir> {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path();
    fs::create_dir(root.join("worktree"))?;
    fs::create_dir(root.join("context"))?;
    fs::write(root.join("worktree/file"), "original")?;
    fs::write(root.join("worktree/.env"), "private")?;
    fs::write(root.join("worktree/ignored"), "ignored")?;
    fs::write(root.join("context/Dockerfile"), "FROM scratch")?;
    fs::write(root.join("context/.env"), "private")?;
    Ok(tmp)
}

#[test]
fn local_authorization_binds_snapshot_and_job_once() -> Result<()> {
    let tmp = fixture()?;
    let root = tmp.path().canonicalize()?;
    let spool = spool::root(&root)?;
    let pending = spool::Pending::stage(
        &spool,
        submission(&root),
        "linux/arm64".into(),
        60_000,
        false,
    )?;
    let dir = spool.join(&pending.ticket.handle);
    pending.bind(13)?;
    fs::write(root.join("worktree/file"), "changed")?;
    assert!(spool::consume(&dir, &pending.ticket, 14).is_err());
    let mut altered = pending.ticket.clone();
    altered.platform = "linux/amd64".into();
    assert!(spool::consume(&dir, &altered, 13).is_err());
    let manifest = spool::consume(&dir, &pending.ticket, 13)?;
    assert_eq!(manifest.worktree, root.join("worktree"));
    assert_eq!(
        fs::read_to_string(manifest.submission.job.source.join("file"))?,
        "original"
    );
    for path in ["source/.env", "context/.env", "source/ignored"] {
        assert!(!dir.join(path).exists());
    }
    assert!(spool::consume(&dir, &pending.ticket, 13).is_err());
    Ok(())
}

#[test]
fn a_leased_ticket_carries_the_largest_allowlist_through_the_spool() -> Result<()> {
    let tmp = fixture()?;
    let root = tmp.path().canonicalize()?;
    let spool = spool::root(&root)?;
    let network = Networks {
        run: crate::egress::tests::largest_allowlist('r'),
        build: crate::egress::tests::largest_allowlist('b'),
    };
    let job = || {
        let mut job = submission(&root);
        job.job.network = network.clone();
        job
    };
    let local = spool::Pending::stage(&spool, job(), "linux/arm64".into(), 60_000, false)?;
    assert!(local.ticket.egress.is_none());
    let leased = spool::Pending::stage(&spool, job(), "linux/arm64".into(), 60_000, true)?;
    let timeout = RunOptions::default().timeout;
    assert_eq!(
        leased.ticket.egress,
        crate::egress::request(&network, timeout)?
    );
    let dir = spool.join(&leased.ticket.handle);
    assert_eq!(spool::ticket(&dir)?, leased.ticket);
    leased.bind(13)?;
    spool::consume(&dir, &leased.ticket, 13)?;
    Ok(())
}

#[test]
fn changed_snapshot_or_manifest_cannot_be_consumed() -> Result<()> {
    let tmp = fixture()?;
    let root = tmp.path().canonicalize()?;
    let spool = spool::root(&root)?;
    for path in ["source/file", "context/Dockerfile", "manifest"] {
        let pending = spool::Pending::stage(
            &spool,
            submission(&root),
            "linux/arm64".into(),
            60_000,
            false,
        )?;
        let dir = spool.join(&pending.ticket.handle);
        pending.bind(13)?;
        fs::write(dir.join(path), "changed")?;
        assert!(spool::consume(&dir, &pending.ticket, 13).is_err());
    }
    Ok(())
}

#[test]
fn a_receipt_for_a_submitter_that_removed_its_spool_is_not_an_error() -> Result<()> {
    let tmp = fixture()?;
    let root = tmp.path().canonicalize()?;
    let spool = spool::root(&root)?;
    let pending = spool::Pending::stage(
        &spool,
        submission(&root),
        "linux/arm64".into(),
        60_000,
        false,
    )?;
    let dir = spool.join(&pending.ticket.handle);
    super::receipt(&dir, Some(0))?;
    assert!(spool::acknowledged(&dir));
    // The foreground submitter returns and drops its spool.
    drop(pending);
    assert!(!dir.exists());
    super::receipt(&dir, Some(0))?;
    Ok(())
}

#[test]
fn publication_requires_matching_success_and_never_clobbers() -> Result<()> {
    let tmp = fixture()?;
    let root = tmp.path().canonicalize()?;
    let spool = spool::root(&root)?;
    let output = root.join("published");
    for (receipt, accepted) in [
        (None, true),
        (Some(0), false),
        (Some(0), true),
        (Some(0), true),
    ] {
        let pending = spool::Pending::stage(
            &spool,
            submission(&root),
            "linux/arm64".into(),
            60_000,
            false,
        )?;
        let dir = spool.join(&pending.ticket.handle);
        let existing = output.exists();
        fs::write(
            dir.join("artifact"),
            if existing { "replacement" } else { "result" },
        )?;
        spool::result(
            &dir,
            &Ok(JobResult {
                worker: "studio".into(),
                slot: 1,
                exit_code: 0,
                attempts: 1,
                stdout: String::new(),
                stderr: String::new(),
                timing: Timing::default(),
                wall_ms: 0,
            }),
        )?;
        if let Some(code) = receipt {
            spool::acknowledge(&dir, Some(code))?;
        }
        assert_eq!(
            pending.finish(accepted).is_ok(),
            receipt.is_some() && accepted && !existing
        );
        assert_eq!(output.exists(), receipt.is_some() && accepted);
        assert!(!dir.exists());
    }
    assert_eq!(fs::read_to_string(output)?, "result");
    Ok(())
}

#[test]
fn reserving_an_exact_slot_respects_direct_mode_and_unclean_shutdown() -> Result<()> {
    let state = tempfile::tempdir()?;
    let pool = Pool::new(
        Config::parse(CONFIG)?,
        state.path(),
        PathBuf::from("dagger"),
    )?;
    let worker = local(&pool)?;
    let second = pool.reserve_local(worker, 2)?.unwrap();
    assert_eq!(second.number, 2);
    assert!(pool.reserve_local(worker, 2)?.is_none());
    assert!(pool.reserve_local(worker, 1)?.is_some());
    drop(second);
    fs::write(state.path().join("studio.2.unclean"), "")?;
    assert!(pool.reserve_local(worker, 2)?.is_none());
    let direct = crate::slots::Slots::open(state.path())?;
    let first = direct.try_acquire(worker)?.unwrap();
    assert_eq!(first.number, 1);
    assert!(direct.try_acquire(worker)?.is_none());
    assert!(pool.reserve_local(worker, 0).is_err());
    assert!(pool.reserve_local(worker, 3).is_err());
    Ok(())
}

#[test]
fn a_macos_agent_admits_only_offline_jobs_on_its_tart_base() -> Result<()> {
    const TART: &str = r#"default_platform = "darwin/arm64"
[[workers]]
name = "studio-macos"
provider = "mac"
platform = "darwin/arm64"
engine = "tart://buildpool-golden-gate"
slots = 2"#;
    let tmp = fixture()?;
    let root = tmp.path().canonicalize()?;
    let pool = Pool::new(Config::parse(TART)?, &root, PathBuf::from("dagger"))?;
    assert_eq!(local(&pool)?.name, "studio-macos");
    let macos = || {
        let mut submission = submission(&root);
        submission.job.container = ContainerSource::Image("buildpool-golden-gate".into());
        submission.options.platform = None;
        submission
    };
    let (admitted, platform, ..) = admit(&pool, macos())?;
    assert_eq!(platform, "darwin/arm64");
    assert_eq!(admitted.options.provider, Some(Provider::Mac));
    let mut linux = macos();
    linux.options.platform = Some("linux/arm64".into());
    assert!(admit(&pool, linux).is_err());
    let mut foreign = macos();
    foreign.job.container = ContainerSource::Image("alpine:3.22".into());
    assert!(admit(&pool, foreign).is_err());
    let mut online = macos();
    online.job.network.run = Network::Allow {
        hosts: vec!["example.com".into()],
    };
    assert!(admit(&pool, online).is_err());
    assert!(admit(&pool, submission(&root)).is_err());

    // A macOS slot is a local file slot that also needs its Tart lock free.
    use std::os::unix::fs::PermissionsExt;
    let home = root.join("tart-home");
    let locks = home.join("buildpool-slots");
    fs::create_dir_all(&locks)?;
    let pool = pool.with_tart(home, PathBuf::from("/nonexistent/tart"));
    let worker = local(&pool)?;
    assert_eq!(pool.reserve_local(worker, 2)?.unwrap().number, 2);
    assert!(pool.reserve_local(worker, 3).is_err());
    let path = locks.join("buildpool-golden-gate-2.lock");
    let lock = fs::File::create(&path)?;
    lock.lock()?;
    assert!(
        pool.reserve_local(worker, 2)?.is_none(),
        "a supervisor holds it"
    );
    assert!(pool.reserve_local(worker, 1)?.is_some());
    lock.unlock()?;
    assert!(pool.reserve_local(worker, 2)?.is_some());
    // An unreadable lock counts as held instead of stopping the agent.
    fs::set_permissions(&path, fs::Permissions::from_mode(0o000))?;
    assert!(pool.reserve_local(worker, 2)?.is_none());
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
    assert!(pool.reserve_local(worker, 2)?.is_some());
    Ok(())
}

#[tokio::test]
async fn worker_releases_the_slot_but_withholds_unaccepted_results() -> Result<()> {
    use axum::{Json, Router, routing::post};
    let tmp = fixture()?;
    let root = tmp.path().canonicalize()?;
    let spool = spool::root(&root)?;
    // The external engine fails to connect. Even that failure needs an
    // acknowledged receipt before the submitter can consume its diagnostic.
    // The engine socket answers the probe, so the agent leases.
    let socket = root.join("engine.sock");
    let _engine = engine_gate::answering_engine(&socket)?;
    let pool = Pool::new(
        Config::parse(&CONFIG.replace("/tmp/test-engine.sock", &socket.display().to_string()))?,
        &root,
        PathBuf::from("/usr/bin/false"),
    )?;
    let durable = spool::durable_root(&root)?;
    // The worker serves leases for foreground and durable entries alike.
    for (accepted, base) in [(false, &spool), (true, &spool), (true, &durable)] {
        let pending =
            spool::Pending::stage(base, submission(&root), "linux/arm64".into(), 60_000, false)?;
        pending.bind(13)?;
        let ticket = pending.ticket.clone();
        let stop = CancellationToken::new();
        let signal = stop.clone();
        let polls = std::sync::Arc::new(AtomicU64::new(0));
        let counter = polls.clone();
        let app = Router::new()
            .route(
                "/v1/worker/poll",
                post(move |Json(poll): Json<Poll>| {
                    let ticket = ticket.clone();
                    counter.fetch_add(1, Ordering::SeqCst);
                    async move {
                        Json(Lease {
                            job_id: 13,
                            token: "a".repeat(64),
                            slot: poll.slot,
                            session: poll.session,
                            ticket,
                            remote: None,
                            egress: None,
                        })
                    }
                }),
            )
            .route("/v1/worker/renew", post(async || Json(true)))
            .route(
                "/v1/worker/complete",
                post(move |Json(result): Json<Completion>| {
                    let signal = signal.clone();
                    async move {
                        signal.cancel();
                        Json(accepted && result.exit_code.is_none())
                    }
                }),
            );
        let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let client = PullClient::new(&format!("http://{}", socket.local_addr()?), &"f".repeat(64))?;
        let worker = serve(&client, &pool, &root, 2, stop.cancelled());
        // The completion handler stops the worker, so it returns on its own
        // after exactly one lease, however slowly the machine runs. The
        // bound only turns a regression into a failure instead of a hang.
        timeout(Duration::from_secs(60), async {
            tokio::select! {
                result = axum::serve(socket, app) => result.map_err(anyhow::Error::from),
                result = worker => result,
            }
        })
        .await
        .context("the worker never finished its lease")??;
        assert_eq!(polls.load(Ordering::SeqCst), 1);
        assert!(spool::durable_supported(&spool));
        assert!(!pending.dir().join("source").exists());
        assert!(base.join(&pending.ticket.handle).join("result").is_file());
        assert_eq!(spool::acknowledged(pending.dir()), accepted);
        assert!(pool.reserve_local(local(&pool)?, 2)?.is_some());
    }
    Ok(())
}

/// An agent leasing AWS slots.
const LEASING: &str = "default_platform = 'linux/amd64'
[[workers]]
name = 'aws'
provider = 'aws'
platform = 'linux/amd64'
slots = 1
engine = 'tailscale://tail.ts.net:1234'";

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
    use crate::controller::pull::Remote;
    use axum::{Json, Router, routing::post};
    let tmp = fixture()?;
    let root = tmp.path().canonicalize()?;
    let mut pool = Pool::new(
        Config::parse(LEASING)?,
        &root,
        PathBuf::from("/usr/bin/false"),
    )?;
    // Stands for the leased name: connections succeed and nothing answers.
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    pool.dial_leased_engines(silent.local_addr()?.to_string());
    let probed = Arc::new(AtomicBool::new(false));
    let seen = probed.clone();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((stream, _)) = silent.accept().await {
            held.push(stream);
            seen.store(true, Ordering::SeqCst);
        }
    });
    let base = spool::root(&root)?;
    let pending =
        spool::Pending::stage(&base, submission(&root), "linux/amd64".into(), 60_000, true)?;
    pending.bind(13)?;
    let ticket = pending.ticket.clone();
    let lease = move |Json(poll): Json<Poll>| {
        let id = "i-0123456789abcdef0";
        let lease = Lease {
            job_id: 13,
            token: "a".repeat(64),
            slot: poll.slot,
            session: poll.session,
            ticket: ticket.clone(),
            remote: Some(Remote {
                worker: format!("ec2-{id}"),
                slot: 1,
                endpoint: format!("tcp://buildpool-{id}.tail.ts.net:1234"),
                market: crate::Market::Spot,
                slot_resources: None,
            }),
            egress: None,
        };
        async move { Json(lease) }
    };
    // Four renewals fall into the wait. The next one finds the lease withdrawn,
    // by a cancellation or an interruption notice.
    let renewals = Arc::new(AtomicU64::new(0));
    let renewed = renewals.clone();
    let before = Arc::new(AtomicU64::new(0));
    let renew = move || {
        let waiting = probed.load(Ordering::SeqCst);
        let phase = if waiting { &renewed } else { &before };
        let number = phase.fetch_add(1, Ordering::SeqCst);
        let reply = if answers(waiting, number) {
            Ok(Json(!waiting || number < 4))
        } else {
            Err(axum::http::StatusCode::INTERNAL_SERVER_ERROR)
        };
        async move { reply }
    };
    let stop = CancellationToken::new();
    let signal = stop.clone();
    let completed = Arc::new(std::sync::Mutex::new(None));
    let received = completed.clone();
    let complete = move |Json(completion): Json<Completion>| {
        *received.lock().unwrap() = Some(completion);
        signal.cancel();
        async { Json(false) }
    };
    let app = Router::new()
        .route("/v1/worker/poll", post(lease))
        .route("/v1/worker/renew", post(renew))
        .route("/v1/worker/complete", post(complete));
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let client = PullClient::new(&format!("http://{}", socket.local_addr()?), &"f".repeat(64))?;
    timeout(Duration::from_secs(60), async {
        tokio::select! {
            result = axum::serve(socket, app) => result.map_err(anyhow::Error::from),
            result = serve(&client, &pool, &root, 1, stop.cancelled()) => result,
        }
    })
    .await
    .context("the wait outlived its lease")??;
    assert_eq!(renewals.load(Ordering::SeqCst), 5);
    let completion = completed.lock().unwrap().take().context("no completion")?;
    assert_eq!((completion.lease.job_id, completion.exit_code), (13, None));
    // The controller learns how long the job waited: three renewal periods lie
    // between the first and the last of those renewals.
    assert!(completion.timing.connection_ms.unwrap() >= 150);
    assert!(pool.reserve_local(local(&pool)?, 1)?.is_some());
    Ok(())
}

/// A fake controller that numbers submissions from 21 and reports `status`.
pub(super) struct Controller {
    _tmp: tempfile::TempDir,
    pub root: PathBuf,
    pub pool: Pool,
    pub url: String,
    pub submits: std::sync::Arc<std::sync::atomic::AtomicI64>,
}

impl Controller {
    pub fn client(&self, token: char) -> Result<PullClient> {
        PullClient::new(&self.url, &token.to_string().repeat(64))
    }

    pub fn submission(&self) -> Submission {
        submission(&self.root)
    }
}

/// A fake controller from before outcome details: every status request gets
/// the bare string.
pub(super) async fn controller(status: &'static str) -> Result<Controller> {
    controller_replying(serde_json::json!(status)).await
}

/// A fake controller that answers every status request with `reply`.
pub(super) async fn controller_replying(reply: serde_json::Value) -> Result<Controller> {
    use axum::{Json, Router, routing::post};
    use std::sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    };
    let tmp = fixture()?;
    let root = tmp.path().canonicalize()?;
    let pool = Pool::new(Config::parse(CONFIG)?, &root, PathBuf::from("dagger"))?;
    let submits = Arc::new(AtomicI64::new(0));
    let counter = submits.clone();
    let numbers = Arc::new(std::sync::Mutex::new(std::collections::HashMap::new()));
    let app = Router::new()
        .route(
            "/v1/local/submit",
            // Like the controller, a resubmitted ticket keeps its number.
            post(move |Json(ticket): Json<LocalTicket>| {
                let numbers = numbers.clone();
                let counter = counter.clone();
                async move {
                    let mut numbers = numbers.lock().expect("numbers");
                    Json(
                        *numbers
                            .entry(ticket.handle)
                            .or_insert_with(|| 21 + counter.fetch_add(1, Ordering::SeqCst)),
                    )
                }
            }),
        )
        .route("/v1/local/status", post(async move || Json(reply)))
        .route("/v1/local/cancel", post(async || Json(true)));
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", socket.local_addr()?);
    tokio::spawn(async move { axum::serve(socket, app).await });
    spool::advertise_durable(&spool::root(&root)?)?;
    Ok(Controller {
        _tmp: tmp,
        root,
        pool,
        url,
        submits,
    })
}

#[test]
fn only_abandoned_spools_are_reclaimed() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = spool::root(tmp.path())?;
    let dir = root.join("f".repeat(64));
    fs::create_dir(&dir)?;
    let owner = File::create_new(dir.join("alive"))?;
    let executing = File::create_new(dir.join("executing"))?;
    File::open(&dir)?.set_modified(std::time::SystemTime::UNIX_EPOCH)?;
    // bp-7xe: a concurrent fork can retain both descriptors until exec.
    let _inherited_owner = owner.try_clone()?;
    let _inherited_executor = executing.try_clone()?;
    let owner = spool::SpoolLock::acquire(owner)?;
    spool::reap(&root)?;
    assert!(dir.exists());
    let executing = spool::SpoolLock::acquire(executing)?;
    drop(owner);
    assert!(!spool::alive(&dir));
    spool::reap(&root)?;
    assert!(dir.exists());
    drop(executing);
    spool::reap(&root)?;
    assert!(!dir.exists());
    Ok(())
}

/// A loopback controller that answers every poll with "no work" and counts them.
async fn counting_controller() -> Result<(PullClient, Arc<AtomicU64>)> {
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}/", listener.local_addr()?);
    let polls = Arc::new(AtomicU64::new(0));
    let seen = polls.clone();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let seen = seen.clone();
            tokio::spawn(async move {
                let mut buffer = [0_u8; 8192];
                let Ok(read) = stream.read(&mut buffer).await else {
                    return;
                };
                if buffer[..read].starts_with(b"POST /v1/worker/poll") {
                    seen.fetch_add(1, Ordering::SeqCst);
                }
                let _ = stream
                    .write_all(
                        b"HTTP/1.1 200 OK\r\ncontent-length: 4\r\nconnection: close\r\n\r\nnull",
                    )
                    .await;
            });
        }
    });
    Ok((PullClient::new(&url, &"a".repeat(64))?, polls))
}

#[tokio::test]
async fn an_agent_polls_only_while_its_engine_is_reachable() -> Result<()> {
    let state = tempfile::tempdir()?;
    let socket = state.path().join("engine.sock");
    let config = CONFIG.replace("/tmp/test-engine.sock", &socket.display().to_string());
    let pool = Pool::new(
        Config::parse(&config)?,
        state.path(),
        PathBuf::from("dagger"),
    )?;
    let (client, polls) = counting_controller().await?;
    let stop = CancellationToken::new();
    let agent = serve(&client, &pool, state.path(), 1, stop.cancelled());
    let drive = async {
        // Absent socket: several backoff periods pass without a poll.
        sleep(Duration::from_millis(400)).await;
        assert_eq!(polls.load(Ordering::SeqCst), 0);
        // A stale socket file refuses connections too.
        drop(std::os::unix::net::UnixListener::bind(&socket)?);
        sleep(Duration::from_millis(200)).await;
        assert_eq!(polls.load(Ordering::SeqCst), 0);
        // The engine returns and polling resumes.
        fs::remove_file(&socket)?;
        let _engine = engine_gate::answering_engine(&socket)?;
        timeout(Duration::from_secs(5), async {
            while polls.load(Ordering::SeqCst) == 0 {
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await?;
        stop.cancel();
        Ok::<_, anyhow::Error>(())
    };
    let (served, driven) = tokio::join!(agent, drive);
    served?;
    driven
}

#[tokio::test]
async fn an_agent_stops_without_waiting_out_an_engine_probe() -> Result<()> {
    let state = tempfile::tempdir()?;
    let socket = state.path().join("engine.sock");
    // Accepts into its backlog and never answers, so each probe runs to its
    // two-second timeout.
    let _silent = tokio::net::UnixListener::bind(&socket)?;
    let config = CONFIG.replace("/tmp/test-engine.sock", &socket.display().to_string());
    let pool = Pool::new(
        Config::parse(&config)?,
        state.path(),
        PathBuf::from("dagger"),
    )?;
    let (client, polls) = counting_controller().await?;
    let stop = CancellationToken::new();
    let agent = serve(&client, &pool, state.path(), 1, stop.cancelled());
    let drive = async {
        sleep(Duration::from_millis(200)).await;
        stop.cancel();
        Instant::now()
    };
    let (served, stopped) = tokio::join!(agent, drive);
    served?;
    assert!(stopped.elapsed() < Duration::from_millis(500));
    assert_eq!(polls.load(Ordering::SeqCst), 0);
    Ok(())
}
