//! A pinned, local macOS base. The guest gets no host network or credentials.
use super::*;
use crate::{Provider, log::Failures, slots::FileLock};
use std::{
    collections::{BTreeMap, HashSet},
    process::Stdio,
    sync::{Arc, Mutex, PoisonError},
};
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

/// Where Tart keeps its VMs, and Buildpool its slot locks and caches.
#[derive(Clone, Debug)]
pub(crate) struct Host {
    home: PathBuf,
    binary: PathBuf,
    /// The log of each slot lock that cannot be read, by worker and slot.
    unreadable: Arc<Mutex<BTreeMap<(String, u16), Failures>>>,
}

impl Default for Host {
    fn default() -> Self {
        Self {
            home: std::env::var_os("TART_HOME")
                .unwrap_or_else(|| "/Volumes/Containers/buildpool-tart".into())
                .into(),
            binary: "/opt/homebrew/bin/tart".into(),
            unreadable: Arc::default(),
        }
    }
}

/// Who holds a Tart slot's lock.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Hold {
    Free,
    /// A supervisor or its VM holds the slot. `clone` is the clone it
    /// recorded, if any, so that an orphaned guest can be found and stopped.
    Held {
        clone: Option<String>,
    },
}

impl Host {
    #[cfg(test)]
    pub(crate) fn new(home: PathBuf, binary: PathBuf) -> Self {
        Self {
            home,
            binary,
            unreadable: Arc::default(),
        }
    }

    /// Whether a new guest can start on this slot. A lock that cannot be read
    /// counts as held, so that a pull agent keeps serving its other slot.
    pub(super) fn slot_free(&self, worker: &Worker, slot: u16) -> bool {
        let (free, line) = self.check_slot(worker, slot, std::time::Instant::now());
        if let Some(line) = line {
            crate::log_line!("{line}");
        }
        free
    }

    /// [`Self::slot_free`], with the line it logs.
    fn check_slot(
        &self,
        worker: &Worker,
        slot: u16,
        now: std::time::Instant,
    ) -> (bool, Option<String>) {
        let hold = self.slot_hold(worker, slot);
        let line = self
            .unreadable
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry((worker.name.clone(), slot))
            .or_insert_with(|| {
                Failures::new(
                    format!("buildpool: {} Tart slot {slot}", worker.name),
                    "lock unreadable, treating it as held",
                )
            })
            .next_line(&hold, now);
        (matches!(hold, Ok(Hold::Free)), line)
    }

    /// Whether a supervisor, or the VM it started, still holds this slot.
    /// Every Buildpool process sharing the Tart home shares these locks, so a
    /// restarted agent or a controller never starts a second guest on a busy
    /// slot.
    pub(super) fn slot_hold(&self, worker: &Worker, slot: u16) -> Result<Hold> {
        let base = base(worker).context("missing Tart base")?;
        let path = self
            .home
            .join("buildpool-slots")
            .join(format!("{base}-{slot}.lock"));
        match open_lock(&path) {
            Ok(file) => probe(file, &path),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Hold::Free),
            Err(error) => Err(error).with_context(|| format!("opening {}", path.display())),
        }
    }

    fn driver(&self) -> Command {
        let mut cmd = Command::new("/usr/bin/python3");
        cmd.env_clear()
            .env("HOME", std::env::var_os("HOME").unwrap_or_default())
            .env("PATH", "/opt/homebrew/bin:/usr/bin:/bin:/usr/sbin:/sbin")
            .env("TART_HOME", &self.home)
            .env("BUILDPOOL_TART", &self.binary)
            .env("TART_NO_AUTO_PRUNE", "1")
            .args(["-I", "-c", include_str!("tart.py")]);
        cmd
    }
}

/// Opens a slot's lock file as `tart.py` does: a symlink is refused, and
/// anything else that is not a regular file neither blocks nor passes as one.
fn open_lock(path: &Path) -> std::io::Result<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt;
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    if !file.metadata()?.is_file() {
        return Err(std::io::Error::other("not a regular file"));
    }
    Ok(file)
}

/// Takes a slot's lock just long enough to see whether someone else holds it.
fn probe(file: std::fs::File, path: &Path) -> Result<Hold> {
    match FileLock::acquire(file) {
        Ok(_probe) => Ok(Hold::Free),
        Err(std::fs::TryLockError::WouldBlock) => Ok(Hold::Held {
            clone: recorded_clone(path),
        }),
        Err(std::fs::TryLockError::Error(error)) => {
            Err(error).with_context(|| format!("locking {}", path.display()))
        }
    }
}

/// The clone name a holder recorded in its lock file. Read without the lock,
/// so it can be stale or partly written; only a well-formed name is shown.
fn recorded_clone(path: &Path) -> Option<String> {
    use std::io::Read;
    let mut record = String::new();
    open_lock(path)
        .ok()?
        .take(64)
        .read_to_string(&mut record)
        .ok()?;
    let id = record.strip_prefix("bp-job-")?;
    (id.len() == 32 && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))).then_some(record)
}

pub(super) async fn ready(host: &Host, worker: &Worker) -> Result<()> {
    ensure!(cfg!(target_os = "macos"), "Tart requires a macOS host");
    let status = host
        .driver()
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
    host: &Host,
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
            host.driver()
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
            crate::log_line!("buildpool: could not persist macOS job logs");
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

    /// Runs `script` after loading the supervisor as a module, with
    /// `TART_HOME` at `home`. The script reads its arguments as `sys.argv[2:]`.
    fn supervisor(home: &Path, script: &str, args: &[&str]) -> Result<String> {
        let output = std::process::Command::new("python3")
            .args(["-I", "-c"])
            .arg(format!(
                "import json, os, sys\nfrom pathlib import Path\n\
                 tart = {{'__name__': 'tart'}}\nexec(sys.argv[1], tart)\n{script}"
            ))
            .arg(include_str!("tart.py"))
            .args(args)
            .env_clear()
            .env("TART_HOME", home)
            .output()?;
        ensure!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        Ok(String::from_utf8(output.stdout)?)
    }

    /// A stand-in for the `tart` binary that only logs its arguments.
    fn fake_tart(dir: &Path) -> Result<(PathBuf, PathBuf)> {
        use std::os::unix::fs::PermissionsExt;
        let (bin, log) = (dir.join("tart"), dir.join("tart.log"));
        std::fs::write(
            &bin,
            format!("#!/bin/sh\necho \"$*\" >> '{}'\n", log.display()),
        )?;
        std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o700))?;
        Ok((bin, log))
    }

    fn worker() -> Worker {
        Config::parse(POOL).unwrap().workers.remove(0)
    }

    #[test]
    fn an_unreadable_slot_lock_is_logged_once_not_every_pass() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let locks = tmp.path().join("buildpool-slots");
        std::fs::create_dir_all(&locks)?;
        // A directory where the lock file belongs cannot be locked for reading.
        let path = locks.join("buildpool-golden-gate-1.lock");
        std::os::unix::fs::symlink(&path, &path)?;
        let host = Host::new(tmp.path().to_owned(), "tart".into());
        let now = std::time::Instant::now();
        let (free, line) = host.check_slot(&worker(), 1, now);
        assert!(!free);
        let line = line.context("the first failure is logged")?;
        assert!(
            line.contains("lock unreadable, treating it as held"),
            "{line}"
        );
        let later = now + std::time::Duration::from_secs(1);
        assert_eq!(host.check_slot(&worker(), 1, later), (false, None));
        // Another slot's success does not end this slot's outage.
        assert_eq!(host.check_slot(&worker(), 2, later), (true, None));
        assert_eq!(host.check_slot(&worker(), 1, later), (false, None));
        std::fs::remove_file(&path)?;
        let (free, line) = host.check_slot(&worker(), 1, later);
        assert!(free);
        assert!(line.is_some_and(|line| line.contains("recovered")));
        Ok(())
    }

    #[test]
    fn caches_follow_the_worktree_not_a_pull_snapshot() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let mut keys = Vec::new();
        for (worktree, tree, scoped) in [
            ("/repo", "one", false),
            ("/repo", "two", false),
            ("/other", "one", false),
            ("/repo", "one", true),
            ("/repo", "two", true),
        ] {
            // Each private snapshot of the same worktree has its own path.
            let source = tmp.path().join(format!("{tree}-{}", keys.len()));
            std::fs::create_dir(&source)?;
            std::fs::write(source.join("file"), tree)?;
            let job = Job {
                source: source.clone(),
                container: ContainerSource::Image("buildpool-golden-gate".into()),
                argv: vec!["true".into()],
                env: Default::default(),
                exclude: vec![],
                caches: [("target".into(), "/workspace/target".into())].into(),
                output: None,
                fresh: false,
                network: Networks {
                    run: Network::None {},
                    build: Network::None {},
                },
            };
            let scoped = if scoped {
                HashSet::from(["target".to_owned()])
            } else {
                HashSet::new()
            };
            let request = request(&job, 1, Path::new(worktree), &scoped, &[]);
            keys.push(supervisor(
                tmp.path(),
                "print(tart['mounts']('buildpool-golden-gate', \
                 json.loads(sys.argv[2]), Path(sys.argv[3]))[0])",
                &[&request.to_string(), source.to_str().unwrap()],
            )?);
        }
        assert_eq!(keys[0], keys[1], "a new snapshot keeps the worktree cache");
        assert_ne!(keys[0], keys[2], "another worktree gets its own cache");
        assert_ne!(keys[0], keys[3], "a source-scoped cache is separate");
        assert_ne!(
            keys[3], keys[4],
            "a source-scoped cache follows the content"
        );
        Ok(())
    }

    #[test]
    fn a_held_slot_blocks_a_second_run() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let (bin, log) = fake_tart(tmp.path())?;
        let worker = worker();
        let host = Host::new(tmp.path().into(), bin.clone());
        assert_eq!(host.slot_hold(&worker, 1)?, Hold::Free, "no lock file yet");
        let slots = tmp.path().join("buildpool-slots");
        std::fs::create_dir(&slots)?;
        let path = slots.join("buildpool-golden-gate-1.lock");
        let lock = std::fs::File::create(&path)?;
        lock.lock()?;
        assert_eq!(host.slot_hold(&worker, 1)?, Hold::Held { clone: None });
        let clone = format!("bp-job-{}", "c".repeat(32));
        for (record, shown) in [
            (clone.as_str(), Some(clone.clone())),
            ("bp-job-../../etc", None),
            ("golden-gate", None),
        ] {
            std::fs::write(&path, record)?;
            assert_eq!(host.slot_hold(&worker, 1)?, Hold::Held { clone: shown });
        }
        assert_eq!(host.slot_hold(&worker, 2)?, Hold::Free);
        let work = tmp.path().join("work");
        std::fs::create_dir(&work)?;
        std::fs::write(
            work.join("request"),
            r#"{"job":{"caches":{}},"slot":1,"rules":[]}"#,
        )?;
        let refused = supervisor(
            tmp.path(),
            "tart['TART'] = sys.argv[2]\n\
             try:\n    tart['run']('buildpool-golden-gate', Path(sys.argv[3]))\n\
             except RuntimeError as error:\n    print(error)",
            &[bin.to_str().unwrap(), work.to_str().unwrap()],
        )?;
        assert_eq!(
            refused.trim(),
            "Tart slot 1 is still held by another supervisor"
        );
        assert!(!log.exists(), "no clone was created");
        lock.unlock()?;
        assert_eq!(host.slot_hold(&worker, 1)?, Hold::Free);
        Ok(())
    }

    #[test]
    fn a_slot_lock_that_is_not_a_regular_file_never_reads_as_free() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let host = Host::new(tmp.path().into(), "tart".into());
        let slots = tmp.path().join("buildpool-slots");
        std::fs::create_dir(&slots)?;
        let path = slots.join("buildpool-golden-gate-1.lock");

        let target = tmp.path().join("elsewhere");
        std::fs::File::create(&target)?;
        std::os::unix::fs::symlink(&target, &path)?;
        assert!(host.slot_hold(&worker(), 1).is_err(), "a symlink");

        std::fs::remove_file(&path)?;
        std::fs::create_dir(&path)?;
        assert!(host.slot_hold(&worker(), 1).is_err(), "a directory");

        // Opening a pipe that nobody writes to would block the scheduler.
        std::fs::remove_dir(&path)?;
        let made = std::process::Command::new("mkfifo").arg(&path).status()?;
        assert!(made.success());
        assert!(host.slot_hold(&worker(), 1).is_err(), "a pipe");
        Ok(())
    }

    #[test]
    fn a_probe_leaves_a_free_slot_free_while_a_child_shares_its_descriptor() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("slot.lock");
        std::fs::File::create(&path)?;
        let opened = std::fs::File::open(&path)?;
        // The descriptor a child forked during the probe holds until exec.
        let _inherited = opened.try_clone()?;
        assert_eq!(probe(opened, &path)?, Hold::Free);
        assert!(crate::slots::lock(&path, false)?.is_some());
        Ok(())
    }

    #[test]
    fn a_slot_holder_deletes_only_the_clone_recorded_by_its_last_holder() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let (bin, log) = fake_tart(tmp.path())?;
        let clone = format!("bp-job-{}", "a".repeat(32));
        let sweep = |recorded: &str| {
            supervisor(
                tmp.path(),
                "tart['TART'] = sys.argv[2]\n\
                 lock = tart['claim']('buildpool-golden-gate', 1)\n\
                 tart['record'](lock, sys.argv[3])\n\
                 tart['sweep'](lock)\n\
                 print(repr(os.pread(lock, 64, 0)))",
                &[bin.to_str().unwrap(), recorded],
            )
            .map(|left| left.trim().to_owned())
        };
        // The record is cleared only once the clone's directory is gone, so this
        // stand-in also removes it.
        std::fs::write(
            &bin,
            format!(
                "#!/bin/sh\necho \"$*\" >> '{}'\n/bin/rm -r \"$TART_HOME/vms/$2\"\n",
                log.display()
            ),
        )?;
        let directory = tmp.path().join("vms").join(&clone);
        std::fs::create_dir_all(&directory)?;
        assert_eq!(sweep(&clone)?, "b''", "the record is cleared");
        assert_eq!(std::fs::read_to_string(&log)?, format!("delete {clone}\n"));
        assert!(!directory.exists());
        std::fs::remove_file(&log)?;
        for foreign in ["", "golden-gate", "bp-job-../../etc"] {
            assert_eq!(sweep(foreign)?, "b''");
        }
        assert!(!log.exists(), "no unrecorded clone is touched");
        Ok(())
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
