//! Keeps a pull slot from leasing work its own engine cannot run.
//!
//! A local Linux worker reaches its Dagger engine through a Unix socket, often
//! one that an SSH tunnel forwards. While the engine does not answer, a leased
//! job can only fail with an infrastructure error, and a locally placed job is
//! never retried. The slot therefore stops polling until the engine answers
//! again.
//!
//! A successful connect proves little, so the gate waits for the engine's
//! HTTP/2 answer (see [`crate::engine_probe`]).
//!
//! A successful probe holds for a few seconds, so idle slots, which poll every
//! second, do not open an engine connection each time. A failed probe is
//! always repeated. The engine can still fail between the probe and the job;
//! such a job fails as it did before this gate.
//!
//! Only an engine the agent connects to itself is probed. A Tart base
//! (`tart://`) is a guest the agent boots per job, and a leased AWS worker
//! (`tailscale://`) names engines that the controller provisions per lease, so
//! neither has an endpoint to probe before the lease exists. The pool waits
//! for a leased engine once the lease names it. Configuration admits no other
//! local Linux engine than `unix:///`.
use crate::{Worker, engine_probe::probe};
use std::{path::PathBuf, time::Duration};
// Tokio's clock, so that tests can pause it and step across the fresh window.
use tokio::{net::UnixStream, time::Instant};

/// How long a slot waits before probing an unreachable engine again.
pub(super) const BACKOFF: Duration = if cfg!(test) {
    Duration::from_millis(50)
} else {
    Duration::from_secs(5)
};

pub(super) type Sink = Box<dyn FnMut(&str) + Send>;

pub(super) struct EngineGate {
    socket: Option<PathBuf>,
    down: bool,
    answered: Option<Instant>,
    probe: Duration,
    fresh: Duration,
    log: Sink,
}

impl EngineGate {
    pub(super) fn new(worker: &Worker) -> Self {
        Self::with_sink(worker, Box::new(|line| crate::log_line!("{line}")))
    }

    pub(super) fn with_sink(worker: &Worker, log: Sink) -> Self {
        let socket = worker
            .engine
            .as_deref()
            .and_then(|engine| engine.strip_prefix("unix://"))
            .map(PathBuf::from);
        Self {
            socket,
            down: false,
            answered: None,
            probe: Duration::from_secs(2),
            fresh: Duration::from_secs(5),
            log,
        }
    }

    /// Whether the slot may poll now. Logs once when an outage begins and once
    /// when the engine is back.
    pub(super) async fn ready(&mut self) -> bool {
        let Some(socket) = &self.socket else {
            return true;
        };
        if self.answered.is_some_and(|at| at.elapsed() < self.fresh) {
            return true;
        }
        let reached = probe(UnixStream::connect(socket), self.probe).await;
        let path = socket.display();
        match (&reached, self.down) {
            (Err(error), false) => (self.log)(&format!(
                "buildpool: engine {path} is unreachable ({error}); not leasing jobs. \
                 Check the VM or forward that serves it (on the Mac Studio, the \
                 dev.buildpool.pull-linux-engine LaunchAgent)"
            )),
            (Ok(()), true) => (self.log)(&format!(
                "buildpool: engine {path} is reachable again; leasing"
            )),
            _ => {}
        }
        self.down = reached.is_err();
        self.answered = reached.is_ok().then(Instant::now);
        reached.is_ok()
    }
}

/// An engine stand-in that answers every connection with a SETTINGS frame.
#[cfg(test)]
pub(super) fn answering_engine(
    path: &std::path::Path,
) -> std::io::Result<tokio::task::JoinHandle<()>> {
    let listener = tokio::net::UnixListener::bind(path)?;
    Ok(tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(crate::engine_probe::answer(stream));
        }
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Provider;
    use std::sync::{Arc, Mutex};
    use tokio::io::AsyncWriteExt;

    fn worker(engine: &str) -> Worker {
        Worker {
            name: "studio".into(),
            provider: Provider::Mac,
            platform: "linux/arm64".into(),
            slots: std::num::NonZeroU16::MIN,
            engine: Some(engine.into()),
        }
    }

    /// A gate on `path` that re-probes every time and records what it logs.
    fn recorded(path: &std::path::Path) -> (EngineGate, Arc<Mutex<Vec<String>>>) {
        let lines = Arc::new(Mutex::new(Vec::new()));
        let sink = lines.clone();
        let mut gate = EngineGate::with_sink(
            &worker(&format!("unix://{}", path.display())),
            Box::new(move |line| sink.lock().unwrap().push(line.to_owned())),
        );
        // Long enough that a loaded machine never fails a probe that should pass.
        gate.probe = Duration::from_secs(60);
        gate.fresh = Duration::ZERO;
        (gate, lines)
    }

    #[tokio::test]
    async fn absent_and_stale_sockets_are_down() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.sock");
        let (mut gate, _) = recorded(&path);
        assert!(!gate.ready().await);
        drop(std::os::unix::net::UnixListener::bind(&path).unwrap());
        assert!(path.exists());
        assert!(!gate.ready().await);
    }

    #[tokio::test]
    async fn a_forward_that_accepts_and_closes_is_down() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.sock");
        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                drop(stream);
            }
        });
        let (mut gate, lines) = recorded(&path);
        assert!(!gate.ready().await);
        assert_eq!(lines.lock().unwrap().len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_silent_listener_is_down_within_the_probe_timeout() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.sock");
        // Bound but never accepted: connect and write succeed, nothing answers.
        let _listener = tokio::net::UnixListener::bind(&path).unwrap();
        let (mut gate, lines) = recorded(&path);
        gate.probe = Duration::from_millis(200);
        let started = Instant::now();
        // A probe that never gives up leaves only this timer to jump to.
        let ready = tokio::time::timeout(Duration::from_secs(60), gate.ready()).await;
        assert!(!ready.expect("the probe never gave up"));
        // The paused clock moves only to the timer that ends the probe, to the
        // millisecond Tokio's timers round up to.
        let waited = started.elapsed();
        assert!(
            (gate.probe..=gate.probe + Duration::from_millis(1)).contains(&waited),
            "{waited:?}"
        );
        assert!(lines.lock().unwrap()[0].contains("no answer within"));
    }

    #[tokio::test]
    async fn a_listener_that_answers_with_something_else_is_down() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.sock");
        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let _ = stream.write_all(b"HTTP/1.1 400 Bad Request\r\n\r\n").await;
            }
        });
        let (mut gate, lines) = recorded(&path);
        assert!(!gate.ready().await);
        assert!(lines.lock().unwrap()[0].contains("not as an HTTP/2 server"));
    }

    #[tokio::test]
    async fn each_transition_logs_exactly_once() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.sock");
        let (mut gate, lines) = recorded(&path);
        let up = answering_engine(&path).unwrap();
        assert!(gate.ready().await);
        assert!(gate.ready().await);
        assert!(lines.lock().unwrap().is_empty());
        // The engine goes away: one outage line, however often the slot asks.
        up.abort();
        let _ = up.await;
        std::fs::remove_file(&path).unwrap();
        for _ in 0..3 {
            assert!(!gate.ready().await);
        }
        assert_eq!(lines.lock().unwrap().len(), 1);
        assert!(lines.lock().unwrap()[0].contains("dev.buildpool.pull-linux-engine"));
        // It returns: one recovery line.
        let _up = answering_engine(&path).unwrap();
        for _ in 0..3 {
            assert!(gate.ready().await);
        }
        let lines = lines.lock().unwrap();
        assert_eq!(lines.len(), 2);
        assert!(lines[1].contains("reachable again"));
    }

    #[tokio::test]
    async fn an_answer_holds_until_it_goes_stale() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.sock");
        let (mut gate, _) = recorded(&path);
        let window = Duration::from_secs(5);
        gate.fresh = window;
        let up = answering_engine(&path).unwrap();
        // The clock stands still except where the test advances it. The first
        // probe runs on the real one, so that its timeout cannot jump ahead.
        assert!(gate.ready().await);
        tokio::time::pause();
        up.abort();
        let _ = up.await;
        std::fs::remove_file(&path).unwrap();
        // Within the window the slot trusts the last answer. The steps leave
        // room for the real time that passed between the answer and the pause.
        tokio::time::advance(window / 2).await;
        assert!(gate.ready().await);
        tokio::time::advance(window).await;
        assert!(!gate.ready().await);
        tokio::time::resume();
        // A failure is never cached.
        let _up = answering_engine(&path).unwrap();
        assert!(gate.ready().await);
    }

    #[tokio::test]
    async fn engines_the_agent_does_not_own_are_never_probed() {
        for engine in ["tart://buildpool-base", "tailscale://example.ts.net:1235"] {
            let mut gate = EngineGate::new(&worker(engine));
            assert!(gate.socket.is_none());
            assert!(gate.ready().await);
            assert!(!gate.down);
        }
    }
}
