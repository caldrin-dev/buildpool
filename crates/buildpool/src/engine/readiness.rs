//! Controller-only readiness for a pinned, local Linux VM. The verifier is
//! provisioned by the operator, never by a submission or a config API call.
use super::*;
use crate::log::Failures;
use serde::Deserialize;
use std::{
    os::unix::fs::{FileTypeExt, MetadataExt},
    process::Stdio,
    sync::{Arc, OnceLock},
    time::SystemTime,
};
use tokio::{io::AsyncReadExt, process::Command, sync::Mutex, task::JoinHandle};

const REFRESH: Duration = Duration::from_secs(45);
const MAX_AGE: Duration = Duration::from_secs(60);
const CHECK_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Enrollment {
    worker: String,
    engine: String,
    command: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Generation {
    socket: (u64, u64),
    guest: [u8; 64],
}

#[derive(Default)]
struct Status {
    generation: Option<Generation>,
    verified: Option<(Instant, SystemTime)>,
    revision: u64,
}

impl Status {
    fn observe(&mut self, current: Option<Generation>) {
        if current.is_none() || self.generation != current {
            self.generation = current;
            self.verified = None;
            self.revision += 1;
        }
    }

    fn fresh(&self, age: Duration) -> bool {
        self.verified.is_some_and(|(mono, wall)| {
            mono.elapsed() < age && wall.elapsed().is_ok_and(|elapsed| elapsed < age)
        })
    }

    fn publish(&mut self, revision: u64) -> Result<()> {
        ensure!(
            self.generation.is_some() && self.revision == revision,
            "worker changed during isolation probe"
        );
        self.verified = Some((Instant::now(), SystemTime::now()));
        Ok(())
    }
}

struct Monitor {
    worker: Worker,
    socket: PathBuf,
    command: Vec<String>,
    status: Mutex<Status>,
}

pub(super) struct Readiness {
    monitor: Arc<Monitor>,
    task: OnceLock<JoinHandle<()>>,
}

impl Drop for Readiness {
    fn drop(&mut self) {
        if let Some(task) = self.task.get() {
            task.abort();
        }
    }
}

impl Readiness {
    pub(super) fn load(config: &Config, root: &Path) -> Result<Option<Self>> {
        let Some(raw) = std::env::var_os("BUILDPOOL_READINESS") else {
            return Ok(None);
        };
        let enrollment: Enrollment =
            serde_json::from_str(raw.to_str().context("invalid readiness enrollment")?)
                .context("parsing BUILDPOOL_READINESS")?;
        Self::enroll(config, root, enrollment).map(Some)
    }

    fn enroll(config: &Config, root: &Path, enrollment: Enrollment) -> Result<Self> {
        let worker = config
            .workers
            .iter()
            .find(|w| w.name == enrollment.worker)
            .context("enrolled readiness worker missing")?;
        ensure!(
            worker.provider == crate::Provider::Mac
                && worker.platform.starts_with("linux/")
                && worker.engine.as_ref() == Some(&enrollment.engine),
            "readiness worker endpoint mismatch"
        );
        let socket = PathBuf::from(
            enrollment
                .engine
                .strip_prefix("unix://")
                .context("readiness requires a Unix engine")?,
        );
        let executable = Path::new(
            enrollment
                .command
                .first()
                .context("missing readiness checker")?,
        );
        ensure!(
            socket.is_absolute()
                && executable.is_absolute()
                && !executable.canonicalize()?.starts_with(root)
                && !socket
                    .parent()
                    .context("invalid engine path")?
                    .canonicalize()?
                    .starts_with(root),
            "readiness checker and engine must be absolute and outside the workspace"
        );
        Ok(Self {
            monitor: Arc::new(Monitor {
                worker: worker.clone(),
                socket,
                command: enrollment.command,
                status: Mutex::default(),
            }),
            task: OnceLock::new(),
        })
    }

    pub(super) fn matches(&self, worker: &Worker) -> bool {
        self.monitor.worker.name == worker.name
    }

    pub(super) fn socket_id(&self) -> Result<(u64, u64)> {
        self.monitor.socket_id()
    }

    pub(super) async fn admit(&self, socket: (u64, u64)) -> Result<()> {
        let status = self.monitor.inspect().await?;
        ensure!(
            self.task.get().is_some_and(|task| !task.is_finished())
                && status.fresh(MAX_AGE)
                && status
                    .generation
                    .as_ref()
                    .is_some_and(|g| g.socket == socket),
            "worker isolation verification pending or stale"
        );
        Ok(())
    }
}

impl Pool {
    /// Takes the controller's own handle, so that its shutdown waits for these reads too.
    pub(crate) fn start_readiness(&self, db: &controller::AsyncDatabase) {
        let Some(ready) = &self.readiness else {
            return;
        };
        ready.task.get_or_init(|| {
            let monitor = ready.monitor.clone();
            let dagger = self.dagger.clone();
            let db = db.clone();
            tokio::spawn(async move {
                let mut failures = Failures::new(
                    format!("buildpool: {} readiness", monitor.worker.name),
                    "unavailable",
                );
                loop {
                    let result = monitor.refresh(&dagger, &db).await;
                    if result.is_err() {
                        monitor.status.lock().await.observe(None);
                    }
                    let now = std::time::Instant::now();
                    if let Some(line) = next_line(&mut failures, &result, now) {
                        crate::log_line!("{line}");
                    }
                    sleep(CHECK_INTERVAL).await;
                }
            })
        });
    }
}

/// The line a refresh adds to the log. A paused worker is not probed: that
/// ends an outage without a line, so that the pause does not count into it.
fn next_line(
    failures: &mut Failures,
    result: &Result<bool>,
    now: std::time::Instant,
) -> Option<String> {
    if matches!(result, Ok(false)) {
        failures.forget();
        return None;
    }
    failures.next_line(result, now)
}

impl Monitor {
    fn socket_id(&self) -> Result<(u64, u64)> {
        let meta = std::fs::metadata(&self.socket)?;
        ensure!(meta.file_type().is_socket(), "invalid worker socket");
        Ok((meta.dev(), meta.ino()))
    }

    async fn generation(&self) -> Result<Generation> {
        let socket = self.socket_id()?;
        let mut child = Command::new(&self.command[0])
            .args(&self.command[1..])
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .current_dir("/")
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .context("starting readiness checker")?;
        let mut output = Vec::new();
        child
            .stdout
            .take()
            .context("missing checker stdout")?
            .take(66)
            .read_to_end(&mut output)
            .await?;
        ensure!(
            output.len() == 65
                && output[64] == b'\n'
                && output[..64].iter().all(u8::is_ascii_hexdigit)
                && child.wait().await?.success(),
            "worker readiness checker refused the worker"
        );
        ensure!(
            socket == self.socket_id()?,
            "worker socket changed during inspection"
        );
        Ok(Generation {
            socket,
            guest: output[..64].try_into()?,
        })
    }

    async fn inspect(&self) -> Result<tokio::sync::MutexGuard<'_, Status>> {
        let mut status = self.status.lock().await;
        let result = timeout(Duration::from_secs(3), self.generation())
            .await
            .context("readiness checker timed out")
            .and_then(|r| r);
        status.observe(result.as_ref().ok().cloned());
        result?;
        Ok(status)
    }

    async fn paused(&self, db: &controller::AsyncDatabase) -> Result<bool> {
        let worker = self.worker.name.clone();
        db.run(move |db| {
            Ok(db.maintenance()?.paused_since_ms.is_some()
                || db.worker_maintenance_paused(&worker)?)
        })
        .await
    }

    /// Whether the worker was checked: `false` while maintenance pauses it.
    async fn refresh(&self, dagger: &Path, db: &controller::AsyncDatabase) -> Result<bool> {
        if self.paused(db).await? {
            self.status.lock().await.observe(None);
            return Ok(false);
        }
        let revision = {
            let status = self.inspect().await?;
            if status.fresh(REFRESH) {
                return Ok(true);
            }
            status.revision
        };
        // No workspace, cache, job credentials or user command in this session.
        let dir = tempfile::tempdir()?;
        timeout(Duration::from_secs(35), async {
            let session = Session::open(
                dagger,
                (&self.worker, None),
                dir.path(),
                "readiness",
                1,
                Default::default(),
                None,
            )
            .await?;
            session.probe_isolation(&self.worker, None).await?;
            session.shutdown().await
        })
        .await
        .context("background isolation probe timed out")??;
        let mut status = self.inspect().await?;
        if self.paused(db).await? {
            status.observe(None);
            return Ok(false);
        }
        status.publish(revision)?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIVE: Generation = Generation {
        socket: (3, 5),
        guest: [b'a'; 64],
    };

    #[test]
    fn proof_is_bound_to_both_socket_and_guest() {
        for change in [
            None,
            Some(Generation {
                socket: (3, 6),
                ..LIVE
            }),
            Some(Generation {
                guest: [b'b'; 64],
                ..LIVE
            }),
        ] {
            let mut status = Status::default();
            status.observe(Some(LIVE));
            let revision = status.revision;
            assert!(!status.fresh(MAX_AGE));
            status.publish(revision).unwrap();
            status.observe(Some(LIVE));
            assert!(status.fresh(MAX_AGE));
            status.observe(change);
            assert!(!status.fresh(MAX_AGE));
            // Returning to the previous identity cannot revive an old probe.
            status.observe(Some(LIVE));
            assert!(status.publish(revision).is_err());
            assert!(!status.fresh(MAX_AGE));
        }
    }

    #[test]
    fn a_pause_ends_an_outage_without_counting_as_one() {
        let mut failures = Failures::new("readiness", "unavailable");
        let now = std::time::Instant::now();
        let failed = Err(anyhow::anyhow!("refused"));
        assert!(next_line(&mut failures, &failed, now).is_some());
        assert_eq!(next_line(&mut failures, &Ok(false), now), None);
        let later = now + Duration::from_secs(36_000);
        assert_eq!(next_line(&mut failures, &Ok(true), later), None);
    }

    #[test]
    fn real_time_and_monotonic_expiry_both_close_admission() {
        let mut status = Status::default();
        status.observe(Some(LIVE));
        let now = Instant::now();
        let wall = SystemTime::now();
        for time in [
            (now - MAX_AGE, wall),
            (now, wall - MAX_AGE),
            (now, wall + MAX_AGE),
        ] {
            status.verified = Some(time);
            assert!(!status.fresh(MAX_AGE));
        }
    }

    #[test]
    fn rejects_changed_endpoints_and_workspace_checkers() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let checker = root.join("checker");
        std::fs::write(&checker, "").unwrap();
        let config = Config::parse(
            r#"
            default_platform = "linux/arm64"
            [[workers]]
            name = "studio"
            platform = "linux/arm64"
            provider = "mac"
            slots = 3
            engine = "unix:///tmp/studio.sock"
        "#,
        )
        .unwrap();
        let enrollment = |path: &str, engine: &str| Enrollment {
            worker: "studio".into(),
            engine: engine.into(),
            command: vec![path.into()],
        };
        let engine = "unix:///tmp/studio.sock";
        assert!(Readiness::enroll(&config, &root, enrollment("/bin/sh", engine)).is_ok());
        assert!(
            Readiness::enroll(
                &config,
                &root,
                enrollment("/bin/sh", "unix:///tmp/other.sock")
            )
            .is_err()
        );
        assert!(
            Readiness::enroll(
                &config,
                &root,
                enrollment(checker.to_str().unwrap(), engine)
            )
            .is_err()
        );
    }

    #[tokio::test]
    async fn a_paused_worker_is_not_reported_as_checked() {
        let root = tempfile::tempdir().unwrap();
        let contents = "default_platform = 'linux/arm64'\n[[workers]]\nname = 'studio'\n\
                        platform = 'linux/arm64'\nprovider = 'mac'\nslots = 1\n\
                        engine = 'unix:///tmp/studio.sock'\n";
        let path = root.path().join("controller.sqlite");
        let direct = controller::Database::open(&path, contents).unwrap();
        let config = Config::parse(contents).unwrap();
        let enrollment = Enrollment {
            worker: "studio".into(),
            engine: "unix:///tmp/studio.sock".into(),
            command: vec!["/usr/bin/false".into()],
        };
        let ready = Readiness::enroll(&config, root.path(), enrollment).unwrap();
        direct
            .change_maintenance(std::num::NonZeroU32::MIN, true, 0)
            .unwrap();
        let database = controller::AsyncDatabase::new(direct);
        let checked = ready
            .monitor
            .refresh(Path::new("/usr/bin/false"), &database)
            .await;
        assert!(!checked.unwrap());
    }

    #[tokio::test]
    async fn readiness_reads_count_as_the_controllers_database_work() {
        let root = tempfile::tempdir().unwrap();
        let contents = "default_platform = 'linux/arm64'\n[[workers]]\nname = 'studio'\n\
                        platform = 'linux/arm64'\nprovider = 'mac'\nslots = 1\n\
                        engine = 'unix:///tmp/studio.sock'\n";
        let path = root.path().join("controller.sqlite");
        let direct = controller::Database::open(&path, contents).unwrap();
        let mut pool =
            Pool::managed(contents, direct.clone(), "dagger".into(), root.path()).unwrap();
        let enrollment = Enrollment {
            worker: "studio".into(),
            engine: "unix:///tmp/studio.sock".into(),
            command: vec!["/usr/bin/false".into()],
        };
        pool.readiness = Some(Readiness::enroll(&pool.config, root.path(), enrollment).unwrap());
        let database = controller::AsyncDatabase::new(direct.clone());
        let (held, holding) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let holder = std::thread::spawn(move || {
            direct.read(|_| {
                held.send(())?;
                Ok(released.recv_timeout(Duration::from_secs(10))?)
            })
        });
        holding.recv().unwrap();

        pool.start_readiness(&database);
        let counted = timeout(Duration::from_secs(5), async {
            while database.in_flight() == 0 {
                sleep(Duration::from_millis(1)).await;
            }
        })
        .await;
        release.send(()).unwrap();
        holder.join().unwrap().unwrap();
        counted.expect("shutdown would not wait for the readiness read");
    }
}
