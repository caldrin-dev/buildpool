//! A pinned, local macOS base. The guest gets no host network or credentials.
use super::*;
use crate::Provider;
use std::{collections::HashSet, process::Stdio};
use tokio::process::Command;

fn base(worker: &Worker) -> Option<&str> {
    worker.engine.as_deref()?.strip_prefix("tart://")
}

pub(super) fn validate(job: &Job, config: &Config) -> Result<()> {
    let ContainerSource::Image(image) = &job.container else {
        bail!("macOS requires a configured Tart image, not a Docker context");
    };
    ensure!(
        config
            .workers
            .iter()
            .any(|worker| worker.platform == "darwin/arm64"
                && worker.provider == Provider::Mac
                && base(worker) == Some(image.as_str())),
        "unknown macOS base image"
    );
    ensure!(
        job.network.run == Network::None {} && job.network.build == Network::None {},
        "macOS guests support offline execution only"
    );
    ensure!(
        job.caches.values().all(|p| p.starts_with("/workspace")),
        "macOS caches must be under /workspace"
    );
    ensure!(
        job.exclude
            .iter()
            .all(|s| !s.starts_with('!') && !s.contains(['\n', '\r'])),
        "unsupported macOS source exclusion"
    );
    Ok(())
}

fn driver() -> Command {
    let mut cmd = Command::new("/usr/bin/python3");
    cmd.env_clear()
        .env("HOME", std::env::var_os("HOME").unwrap_or_default())
        .env("PATH", "/opt/homebrew/bin:/usr/bin:/bin:/usr/sbin:/sbin")
        .env(
            "TART_HOME",
            std::env::var_os("TART_HOME")
                .unwrap_or_else(|| "/Volumes/Containers/buildpool-tart".into()),
        )
        .env("TART_NO_AUTO_PRUNE", "1")
        .args(["-I", "-c", include_str!("tart.py")]);
    cmd
}

pub(super) async fn ready(worker: &Worker) -> Result<()> {
    ensure!(cfg!(target_os = "macos"), "Tart requires a macOS host");
    let status = driver()
        .arg(base(worker).context("missing Tart base")?)
        .kill_on_drop(true)
        .status()
        .await?;
    ensure!(status.success(), "Tart base unavailable or invalid");
    Ok(())
}

#[derive(serde::Deserialize)]
struct Reply {
    exit_code: u8,
    stdout: String,
    stderr: String,
    source_sync_ms: u64,
    environment_ms: u64,
    execution_request_ms: u64,
    export_ms: Option<u64>,
}

type Run = std::result::Result<Result<JobResult>, tokio::time::error::Elapsed>;

/// The supervisor's request. Caches are keyed by the submitting worktree,
/// which a pull job's private snapshot does not change.
fn request(
    job: &Job,
    slot: u16,
    worktree: &Path,
    scoped: &HashSet<String>,
    rules: &[String],
) -> serde_json::Value {
    serde_json::json!({"job":job,"slot":slot,"worktree":worktree,"scoped":scoped,"rules":rules})
}

pub(super) async fn execute(
    job: &Job,
    slot: &Slot,
    settings: &SourceSettings<'_>,
    timing: &mut Timing,
    cancel: &CancellationToken,
    limit: Duration,
) -> Run {
    timing.forced_execution = true;
    let mut process = None;
    let work = match tempfile::tempdir() {
        Ok(work) => work,
        Err(err) => return Ok(Err(err.into())),
    };
    let run = async {
        ensure!(
            !settings
                .internal_paths
                .iter()
                .any(|p| p.starts_with(&job.source)),
            "macOS source cannot contain controller state"
        );
        ensure!(
            !work.path().canonicalize()?.starts_with(&job.source),
            "source includes staging directory"
        );
        let source = job.source.clone();
        let excludes = job.exclude.clone();
        let rules = tokio::task::spawn_blocking(move || {
            crate::source_files::filters::rules(&source, &excludes)
        })
        .await??
        .context("macOS cannot safely stage these source filters or tree size")?;
        let request = request(
            job,
            slot.number,
            settings.worktree,
            settings.scoped_caches,
            &rules,
        );
        std::fs::write(work.path().join("request"), serde_json::to_vec(&request)?)?;
        // EOF tells the supervisor to destroy its clone even if the controller exits.
        let child = process.insert(
            driver()
                .arg(base(&slot.worker).context("missing Tart base")?)
                .arg(work.path())
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .spawn()?,
        );
        let input = child.stdin.take();
        let status = child.wait().await?;
        drop(input);
        ensure!(
            status.success(),
            "macOS VM setup, execution or cleanup failed"
        );
        let reply: Reply = serde_json::from_slice(&std::fs::read(work.path().join("reply"))?)?;
        timing.source_sync_ms = Some(reply.source_sync_ms);
        timing.environment_ms = Some(reply.environment_ms);
        timing.execution_request_ms = Some(reply.execution_request_ms);
        timing.export_ms = reply.export_ms;
        if let Some(logs) = settings.logs
            && logs.record_finished(&reply.stdout, &reply.stderr).is_err()
        {
            eprintln!("buildpool: could not persist macOS job logs");
        }
        Ok(JobResult {
            worker: slot.worker.name.clone(),
            slot: slot.number,
            exit_code: reply.exit_code,
            stdout: reply.stdout,
            stderr: reply.stderr,
            attempts: 1,
            wall_ms: 0,
            timing: Timing::default(),
        })
    };
    let result = tokio::select! {
        biased;
        _ = cancel.cancelled() => Ok(Err(anyhow::anyhow!("macOS job cancelled"))),
        result = timeout(limit,run) => result,
    };
    if let Some(mut child) = process {
        // Hold the lease until the supervisor has reaped Tart and removed the clone.
        if timeout(Duration::from_secs(45), child.wait())
            .await
            .is_err()
        {
            let _ = child.kill().await;
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Networks;

    const POOL: &str = r#"
        default_platform = "darwin/arm64"
        [[workers]]
        name = "studio-macos"
        platform = "darwin/arm64"
        provider = "mac"
        slots = 2
        engine = "tart://buildpool-golden-gate"
    "#;

    #[test]
    fn require_local_bounded_tart_pool() {
        Config::parse(POOL).unwrap();
        for (from, to) in [
            ("slots = 2", "slots = 3"),
            ("mac\"", "aws\""),
            ("tart://", "tcp://"),
            ("darwin/", "linux/"),
            ("buildpool-golden-gate", "other"),
            ("buildpool-golden-gate", "buildpool-../x"),
        ] {
            assert!(
                Config::parse(&POOL.replace(from, to)).is_err(),
                "{from} -> {to}"
            );
        }
    }

    #[test]
    fn only_accept_configured_offline_jobs() {
        let cfg = Config::parse(POOL).unwrap();
        let mut job = Job {
            source: ".".into(),
            container: ContainerSource::Image("buildpool-golden-gate".into()),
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
        validate(&job, &cfg).unwrap();
        job.network.run = Network::Allow {
            hosts: vec!["example.com".into()],
        };
        assert!(validate(&job, &cfg).is_err());
        job.network.run = Network::None {};
        job.caches.insert("target".into(), "/Users".into());
        assert!(validate(&job, &cfg).is_err());
        job.caches.clear();
        job.container = ContainerSource::Image("foreign".into());
        assert!(validate(&job, &cfg).is_err());
        job.container = ContainerSource::DockerContext(".".into());
        assert!(validate(&job, &cfg).is_err());
    }

    #[test]
    fn caches_follow_the_worktree_not_a_pull_snapshot() {
        let job = Job {
            source: "/state/local-jobs/abc/source".into(),
            container: ContainerSource::Image("buildpool-golden-gate".into()),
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
        let scoped = HashSet::from(["target".to_owned()]);
        let value = request(&job, 2, Path::new("/repo"), &scoped, &["/.git".into()]);
        assert_eq!(value["worktree"], "/repo");
        assert_eq!(value["job"]["source"], "/state/local-jobs/abc/source");
        assert_eq!(value["slot"], 2);
        assert!(include_str!("tart.py").contains(r#"request["slot"], request["worktree"]"#));
    }

    #[test]
    fn finished_output_reaches_the_pull_spool() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("logs");
        crate::dagger::LogTarget::Spool(&path, 1).record_finished("built\n", "warned\n")?;
        let rows: Vec<serde_json::Value> = std::fs::read_to_string(&path)?
            .lines()
            .map(serde_json::from_str)
            .collect::<Result<_, _>>()?;
        assert_eq!(
            rows,
            [
                serde_json::json!({"attempt": 1, "stream": "stdout", "text": "built\n"}),
                serde_json::json!({"attempt": 1, "stream": "stderr", "text": "warned\n"}),
            ]
        );
        Ok(())
    }
}
