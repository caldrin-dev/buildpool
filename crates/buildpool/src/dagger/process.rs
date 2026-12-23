//! The `dagger session` process behind a session, and how it ends.
use crate::{aws::Tunnel, engine::SESSION_STOP};
use anyhow::{Context, Result, ensure};
use tokio::{process::Child, runtime::Handle, time::timeout};

/// A `dagger session` process, with the tunnel that it reaches its engine
/// through, if any.
///
/// An engine lists the session of a killed client for about 10 seconds more,
/// and the next job on a slot waits for that. If this is dropped, because
/// connecting failed or was given up, the session is therefore still closed in
/// order. That happens in the background: whoever dropped it, perhaps to stop
/// at once, neither waits for it nor keeps the slot for it.
pub(super) struct Process {
    /// None once it is closing.
    running: Option<Running>,
}

struct Running {
    // Dropped first, so the process never outlives its tunnel.
    child: Child,
    _tunnel: Option<Tunnel>,
}

impl Process {
    /// `child` must be killed when it is dropped.
    pub(super) fn new(child: Child) -> Self {
        Self {
            running: Some(Running {
                child,
                _tunnel: None,
            }),
        }
    }

    /// Keeps `tunnel` open until the process has ended.
    pub(super) fn keep(&mut self, tunnel: Option<Tunnel>) {
        if let Some(running) = &mut self.running {
            running._tunnel = tunnel;
        }
    }

    /// Closes the session. Dropping this kills the process.
    pub(super) async fn close(mut self) -> Result<()> {
        let running = self.running.take();
        running.context("the session is closing")?.close().await
    }
}

impl Running {
    async fn close(mut self) -> Result<()> {
        // EOF asks Dagger to close its session.
        self.child.stdin.take();
        let status = self.child.wait().await?;
        ensure!(status.success(), "Dagger session ended with {status}");
        Ok(())
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        // Without a runtime, as when Buildpool exits, the process is killed.
        if let Some(running) = self.running.take()
            && let Ok(runtime) = Handle::try_current()
        {
            runtime.spawn(timeout(SESSION_STOP, running.close()));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Stdio;
    use tokio::{io::AsyncReadExt, process::Command, time::Instant};

    #[tokio::test(start_paused = true)]
    async fn a_dropped_session_that_does_not_close_is_killed_after_the_limit() {
        let mut child = Command::new("sleep")
            .arg("600")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut stdout = child.stdout.take().unwrap();
        let started = Instant::now();
        drop(Process::new(child));
        assert_eq!(started.elapsed(), std::time::Duration::ZERO);
        // Its end closes the pipe. The clock moves on while nothing else does.
        stdout.read_to_end(&mut Vec::new()).await.unwrap();
        assert_eq!(started.elapsed(), SESSION_STOP);
    }
}
