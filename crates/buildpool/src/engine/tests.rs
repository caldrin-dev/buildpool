use super::*;
use crate::Networks;

const CONFIG: &str = r#"default_platform = "linux/amd64"
[[workers]]
name = "engine"
provider = "mac"
platform = "linux/amd64"
slots = 1"#;

fn job(source: &Path, run: Network, build: Network) -> Job {
    Job {
        source: source.into(),
        container: ContainerSource::Image("alpine".into()),
        argv: vec!["true".into()],
        env: Default::default(),
        exclude: vec![],
        caches: Default::default(),
        output: None,
        fresh: false,
        network: Networks { run, build },
    }
}

fn refusal(run: Network, build: Network) -> String {
    let dir = tempfile::tempdir().unwrap();
    let pool = Pool::new(Config::parse(CONFIG).unwrap(), dir.path(), "dagger".into()).unwrap();
    let mut job = job(dir.path(), run, build);
    pool.prepare(&mut job, &RunOptions::default())
        .unwrap_err()
        .to_string()
}

fn allow() -> Network {
    Network::Allow {
        hosts: vec!["index.crates.io".into()],
    }
}

#[test]
fn a_leased_job_needs_the_pinned_key_and_any_other_job_the_signing_key() {
    let dir = tempfile::tempdir().unwrap();
    let keys = tempfile::tempdir().unwrap();
    let mut pool = Pool::new(Config::parse(CONFIG).unwrap(), dir.path(), "dagger".into()).unwrap();
    let refusal = |pool: &Pool, leased, run| {
        let mut job = job(dir.path(), run, Network::None {});
        pool.prepare_for(&mut job, &RunOptions::default(), leased)
            .err()
            .map(|error| error.to_string())
    };
    let (pin, signer) = (
        "needs [leased_egress] public_key",
        "requires an egress signing key",
    );
    let refused = |pool: &Pool, leased, reason| {
        refusal(pool, leased, allow()).is_some_and(|error| error.contains(reason))
    };
    // With neither key, only a job that allows no hosts may run.
    assert!(refused(&pool, true, pin) && refused(&pool, false, signer));
    assert_eq!(refusal(&pool, true, Network::None {}), None);
    // The pinned public key signs nothing for the pool's own jobs.
    pool.leased_egress = Some(egress::tests::pinned());
    assert_eq!(refusal(&pool, true, allow()), None);
    assert!(refused(&pool, false, signer));
    // Nor does a signing key say which controller key the agent trusts.
    pool.leased_egress = None;
    pool.egress = Some(Egress::load(egress::tests::fixture(keys.path())).unwrap());
    assert_eq!(refusal(&pool, false, allow()), None);
    assert!(refused(&pool, true, pin));
}

#[tokio::test]
async fn a_failed_execution_carries_how_its_attempt_ended() {
    use crate::ended::outcome_of;
    let dir = tempfile::tempdir().unwrap();
    let pool = Pool::new(Config::parse(CONFIG).unwrap(), dir.path(), "dagger".into()).unwrap();
    let options = || RunOptions {
        wait_for_slot: Duration::ZERO,
        ..RunOptions::default()
    };
    let ticket = Ticket::new(dir.path(), pool.request(&options())).unwrap();
    let run = |cancel: CancellationToken| {
        let job = job(dir.path(), Network::None {}, Network::None {});
        let options = options();
        let (pool, ticket) = (&pool, &ticket);
        async move { pool.run_ticket(job, options, ticket, &cancel, None).await }
    };
    // No engine answers: the slot was never obtained in time.
    let error = run(CancellationToken::new()).await.err().unwrap();
    assert_eq!(
        outcome_of(&error),
        Some(Outcome::QueueDeadline),
        "{error:#}"
    );
    let cancelled = CancellationToken::new();
    cancelled.cancel();
    let error = run(cancelled).await.err().unwrap();
    assert_eq!(outcome_of(&error), Some(Outcome::Cancelled), "{error:#}");
}

#[tokio::test]
async fn history_reports_whether_a_job_forced_execution() {
    let dir = tempfile::tempdir().unwrap();
    let pool = Pool::new(Config::parse(CONFIG).unwrap(), dir.path(), "dagger".into()).unwrap();
    // Cancelled before it connects, so no engine is needed for an attempt.
    let cancelled = CancellationToken::new();
    cancelled.cancel();
    for fresh in [true, false] {
        let options = RunOptions::default();
        let ticket = Ticket::new(dir.path(), pool.request(&options)).unwrap();
        let mut job = job(dir.path(), Network::None {}, Network::None {});
        job.fresh = fresh;
        let run = pool.run_ticket(job, options, &ticket, &cancelled, None);
        assert!(run.await.is_err());
        let history = pool.history(Duration::from_secs(3600)).unwrap();
        let attempt = history
            .iter()
            .find(|attempt| attempt.job == ticket.id)
            .unwrap();
        assert_eq!(attempt.timing.forced_execution, fresh);
    }
}

#[tokio::test]
async fn an_unreachable_engine_on_a_reserved_slot_is_an_infrastructure_failure() {
    use crate::ended::outcome_of;
    let dir = tempfile::tempdir().unwrap();
    let pool = Pool::new(Config::parse(CONFIG).unwrap(), dir.path(), "dagger".into()).unwrap();
    let slot = pool.reserve_local(&pool.workers()[0], 1).unwrap().unwrap();
    let options = RunOptions::default();
    let ticket = Ticket::reserved(7, pool.request(&options), dir.path().join("logs"));
    let job = job(dir.path(), Network::None {}, Network::None {});
    let placement = Placement::Local {
        slot,
        worktree: dir.path().into(),
    };
    let error = pool
        .execute_ticket(job, options, &ticket, &CancellationToken::new(), placement)
        .await
        .err()
        .unwrap();
    // The slot was held all along: this is a broken engine, not a queue wait.
    assert_eq!(
        outcome_of(&error),
        Some(Outcome::InfrastructureError),
        "{error:#}"
    );
}

#[test]
fn an_allow_job_is_refused_without_egress() {
    assert_eq!(
        refusal(allow(), Network::None {}),
        "Buildpool requires an egress signing key for jobs that allow hosts"
    );
}

#[test]
fn a_build_allow_with_an_image_source_is_refused() {
    let message = refusal(Network::None {}, allow());
    assert!(message.contains("has no build step"), "{message}");
}

#[tokio::test(start_paused = true)]
async fn one_job_reserves_only_one_slot_during_admission() {
    use std::pin::pin;

    let dir = tempfile::tempdir().unwrap();
    let dagger = dir.path().join("dagger");
    // Hold the Dagger handshake until the job is dropped.
    fake::script(&dagger, "read -r _");
    let config = Config::parse(&format!(
        "{CONFIG}\n[[workers]]\nname = \"second\"\nprovider = \"mac\"\nplatform = \"linux/amd64\"\nslots = 1\nengine = \"tcp://127.0.0.1:1234\""
    ))
    .unwrap();
    let pool = Pool::new(config, dir.path(), dagger).unwrap();

    // bp-dcs: short deadlines and immediate admission must also leave the
    // second worker available while the first handshake is pending.
    let occupied = || {
        pool.workers()
            .iter()
            .map(|worker| pool.slots.occupied(worker).unwrap())
            .collect::<Vec<_>>()
    };
    for (wait_for_slot, advance_ms) in [
        (RunOptions::default().wait_for_slot, 13_000),
        (Duration::from_secs(2), 1_100),
        (Duration::ZERO, 13_000),
    ] {
        let mut run = pin!(pool.run(
            job(dir.path(), Network::None {}, Network::None {}),
            RunOptions {
                wait_for_slot,
                ..RunOptions::default()
            }
        ));
        assert!(futures::poll!(run.as_mut()).is_pending());
        assert_eq!(occupied(), [1, 0], "wait {wait_for_slot:?}");
        tokio::time::advance(Duration::from_millis(advance_ms)).await;
        assert!(futures::poll!(run.as_mut()).is_pending());
        assert_eq!(occupied(), [0, 1], "fallback with wait {wait_for_slot:?}");
    }

    assert_eq!(occupied(), [0, 0]);
}

#[test]
fn uses_a_signer_only_from_the_runtime_config() {
    let dir = tempfile::tempdir().unwrap();
    let key = crate::egress::tests::fixture(dir.path());
    let config_file = dir.path().join("buildpool.toml");
    let config = format!(
        "{CONFIG}\n[egress]\nsigning_key = {}\n",
        serde_json::json!(key.signing_key)
    );
    std::fs::write(&config_file, &config).unwrap();
    assert_eq!(Config::parse(&config).unwrap().workers.len(), 1);
    let pool = Pool::from_config_file(&config_file, dir.path(), "dagger".into()).unwrap();
    let worktree = dir.path().join("worktree");
    std::fs::create_dir(&worktree).unwrap();
    let mut submitted = job(&worktree, allow(), Network::None {});
    pool.prepare(&mut submitted, &RunOptions::default())
        .unwrap();
    for key in ["HTTPS_PROXY", "https_proxy", "No_Proxy"] {
        submitted.env.insert(key.into(), "invalid".into());
        let error = pool
            .prepare(&mut submitted, &RunOptions::default())
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "proxy environment variables are managed by Buildpool"
        );
        submitted.env.clear();
    }
    submitted.source = dir.path().to_owned();
    let error = pool
        .prepare(&mut submitted, &RunOptions::default())
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("egress signing key must be outside")
    );
    submitted.source = worktree;
    std::fs::write(dir.path().join("Dockerfile"), "FROM alpine").unwrap();
    submitted.container = ContainerSource::DockerContext(dir.path().to_owned());
    let error = pool
        .prepare(&mut submitted, &RunOptions::default())
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("egress signing key must be outside")
    );
    let db = controller::Database::open(&dir.path().join("controller.sqlite"), &config).unwrap();
    let root = dir.path().canonicalize().unwrap();
    let managed = Pool::managed(&config, db, "dagger".into(), &root);
    assert!(
        matches!(managed, Err(error) if error.to_string().contains("egress signing key must be outside"))
    );
}

const LEASED: &str = "default_platform = 'linux/amd64'
[[workers]]
name = 'aws'
provider = 'aws'
platform = 'linux/amd64'
slots = 2
engine = ";

#[test]
fn a_leased_aws_worker_needs_a_suffix_and_port_and_stays_out_of_controllers() {
    for engine in [
        "'tailscale://tail.ts.net'",
        "'tailscale://tail.ts.net:0'",
        "'tailscale://example.org:8080'",
        "'tailscale://:8080'",
    ] {
        assert!(
            Config::parse(&format!("{LEASED}{engine}")).is_err(),
            "{engine}"
        );
    }
    let mac = LEASED.replace("provider = 'aws'", "provider = 'mac'");
    assert!(Config::parse(&format!("{mac}'tailscale://tail.ts.net:8080'")).is_err());
    let config = format!("{LEASED}'tailscale://tail.ts.net:8080'");
    let worker = &Config::parse(&config).unwrap().workers[0];
    assert_eq!(worker.leased_engine().unwrap(), ("tail.ts.net", 8080));
    let dir = tempfile::tempdir().unwrap();
    let db = controller::Database::open(&dir.path().join("controller.sqlite"), &config).unwrap();
    let root = dir.path().canonicalize().unwrap();
    let managed = Pool::managed(&config, db, "dagger".into(), &root);
    assert!(matches!(managed, Err(error) if error.to_string().contains("pull agent config")));
}

#[cfg(target_os = "macos")]
const TART: &str = r#"default_platform = "darwin/arm64"
[[workers]]
name = "studio-macos"
provider = "mac"
platform = "darwin/arm64"
slots = 2
engine = "tart://buildpool-golden-gate""#;

/// A Tart home and a stand-in `tart` binary that accepts every command.
#[cfg(target_os = "macos")]
fn tart_host(dir: &Path) -> (PathBuf, PathBuf) {
    use std::os::unix::fs::PermissionsExt;
    let (home, bin) = (dir.join("tart-home"), dir.join("tart"));
    std::fs::create_dir_all(home.join("buildpool-slots")).unwrap();
    std::fs::write(&bin, "#!/bin/sh\nexit 0\n").unwrap();
    std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o700)).unwrap();
    (home, bin)
}

#[tokio::test]
async fn a_lost_spot_worker_is_recognised_although_its_notice_cannot_be_recorded() {
    for locked in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("controller.sqlite");
        let db = controller::Database::open(&path, fake::SPOT_CONFIG).unwrap();
        let pool = Pool::managed(
            fake::SPOT_CONFIG,
            db.clone(),
            "dagger".into(),
            &dir.path().canonicalize().unwrap(),
        )
        .unwrap();
        let worker = fake::spot_worker();
        let (name, target) = (worker.worker.name, worker.target.unwrap());
        fake::departing_ec2(&pool, &target.id).await;
        let other = rusqlite::Connection::open(&path).unwrap();
        if locked {
            db.read(|conn| Ok(conn.busy_timeout(Duration::ZERO)?))
                .unwrap();
            other.execute_batch("BEGIN IMMEDIATE").unwrap();
            let refused = pool.slots.mark_draining(&name).unwrap_err();
            assert!(controller::is_locked(&refused), "{refused:#}");
        }
        // Without a notice, a running instance means that the job itself failed.
        assert_eq!(pool.confirm_worker_loss(&target, &name).await, locked);
    }
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn a_held_tart_slot_leaves_the_other_slot_to_the_scheduler() {
    // Readiness starts a real Python and shell. On a busy machine they can
    // outlast the wait, which is not what this test is about.
    let _clock = crate::frozen_clock::FrozenClock::new();
    let dir = tempfile::tempdir().unwrap();
    let (home, bin) = tart_host(dir.path());
    let pool = Pool::new(Config::parse(TART).unwrap(), dir.path(), "dagger".into())
        .unwrap()
        .with_tart(home.clone(), bin);
    let mut macos = job(dir.path(), Network::None {}, Network::None {});
    macos.container = ContainerSource::Image("buildpool-golden-gate".into());
    let ticket = Ticket::new(dir.path(), pool.request(&RunOptions::default())).unwrap();
    let clone = format!("bp-job-{}", "d".repeat(32));
    let held = |slot: u16| {
        let path = home.join(format!("buildpool-slots/buildpool-golden-gate-{slot}.lock"));
        std::fs::write(&path, &clone).unwrap();
        crate::slots::lock(&path, false).unwrap().unwrap()
    };
    let acquire = |wait| pool.acquire(&macos, &ticket, 1, wait, Duration::from_secs(60), false);

    // An orphaned supervisor holds slot 1; the job still runs on slot 2.
    let first = held(1);
    let connected = acquire(Duration::from_secs(5)).await.unwrap();
    assert_eq!(connected.slot.number, 2);
    drop(connected);

    // With both held, the refusal names each slot and its recorded clone.
    let second = held(2);
    let error = format!("{:#}", acquire(Duration::ZERO).await.err().unwrap());
    for slot in 1..=2 {
        assert!(
            error.contains(&format!(
                "studio-macos slot {slot}: Tart slot {slot} is still held by a stopping \
                 supervisor or another Buildpool process (recorded clone {clone})"
            )),
            "{error}"
        );
    }
    drop((first, second));
    assert_eq!(acquire(Duration::ZERO).await.unwrap().slot.number, 1);
}
