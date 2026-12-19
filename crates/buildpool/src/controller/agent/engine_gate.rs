//! Keeps a pull slot from leasing work its own engine cannot run.
//!
//! A local Linux worker reaches its Dagger engine through a Unix socket, often
//! one that an SSH tunnel forwards. While that socket refuses connections, a
//! leased job can only fail with an infrastructure error, and a locally placed
//! job is never retried. The slot therefore stops polling until the engine
//! answers again.
//!
//! Only an engine the agent connects to itself is probed. A Tart base
//! (`tart://`) is a guest the agent boots per job, and a leased AWS worker
//! (`tailscale://`) names engines that the controller provisions per lease, so
//! neither has an endpoint to probe before the lease exists.
use crate::Worker;
use std::{path::PathBuf, time::Duration};
use tokio::{net::UnixStream, time::timeout};

/// How long a slot waits before probing a refused engine again.
pub(super) const BACKOFF: Duration = if cfg!(test) {
    Duration::from_millis(50)
} else {
    Duration::from_secs(5)
};
const PROBE: Duration = Duration::from_secs(2);

pub(super) struct EngineGate {
    socket: Option<PathBuf>,
    down: bool,
}

impl EngineGate {
    pub(super) fn new(worker: &Worker) -> Self {
        let socket = worker
            .engine
            .as_deref()
            .and_then(|engine| engine.strip_prefix("unix://"))
            .map(PathBuf::from);
        Self {
            socket,
            down: false,
        }
    }

    /// Whether the slot may poll now. Logs once when an outage begins and once
    /// when the engine is back.
    pub(super) async fn ready(&mut self) -> bool {
        let Some(socket) = &self.socket else {
            return true;
        };
        let reached = match timeout(PROBE, UnixStream::connect(socket)).await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(error)) => Err(error.to_string()),
            Err(_) => Err("timed out".into()),
        };
        let path = socket.display();
        match (&reached, self.down) {
            (Err(error), false) => {
                eprintln!("buildpool: engine {path} is unreachable ({error}); not leasing jobs");
            }
            (Ok(()), true) => eprintln!("buildpool: engine {path} is reachable again; leasing"),
            _ => {}
        }
        self.down = reached.is_err();
        reached.is_ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Provider;

    fn gate(engine: &str) -> EngineGate {
        EngineGate::new(&Worker {
            name: "studio".into(),
            provider: Provider::Mac,
            platform: "linux/arm64".into(),
            slots: std::num::NonZeroU16::MIN,
            engine: Some(engine.into()),
        })
    }

    #[tokio::test]
    async fn a_unix_engine_gates_on_connectability_and_recovers() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.sock");
        let mut gate = gate(&format!("unix://{}", path.display()));
        // Absent socket, then a stale file with nothing listening.
        assert!(!gate.ready().await);
        drop(std::os::unix::net::UnixListener::bind(&path).unwrap());
        assert!(path.exists());
        assert!(!gate.ready().await);
        assert!(gate.down);
        // The tunnel returns: unlink the stale file and listen again.
        std::fs::remove_file(&path).unwrap();
        let _listener = tokio::net::UnixListener::bind(&path).unwrap();
        assert!(gate.ready().await);
        assert!(!gate.down);
    }

    #[tokio::test]
    async fn engines_the_agent_does_not_own_are_never_probed() {
        for engine in ["tart://buildpool-base", "tailscale://example.ts.net:1235"] {
            let mut gate = gate(engine);
            assert!(gate.socket.is_none());
            assert!(gate.ready().await);
            assert!(!gate.down);
        }
    }
}
