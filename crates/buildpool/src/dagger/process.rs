//! The `dagger session` process behind a session, and how it ends.
use crate::{aws::Tunnel, engine::SESSION_STOP};
use anyhow::{Context, Result, bail, ensure};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Child,
    runtime::Handle,
    time::timeout,
};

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
    /// The job that the session is for.
    job: String,
}

struct Running {
    // Dropped first, so the process never outlives its tunnel.
    child: Child,
    _tunnel: Option<Tunnel>,
}

impl Process {
    /// `child` must be killed when it is dropped. An engine may list its
    /// session before it says so, so it belongs in here once it runs.
    pub(super) fn new(child: Child, tunnel: Option<Tunnel>, job: &str) -> Self {
        Self {
            running: Some(Running {
                child,
                _tunnel: tunnel,
            }),
            job: job.into(),
        }
    }

    /// The line with the connection parameters. Dagger writes it once and then
    /// keeps the session until its standard input closes. Its standard output
    /// stays open for all that time: writing to a closed one would kill it.
    pub(super) async fn connection(&mut self) -> Result<String> {
        let running = self.running.as_mut().context("the session is closing")?;
        let stdout = running
            .child
            .stdout
            .as_mut()
            .context("opening Dagger session stdout")?;
        let mut line = String::new();
        if BufReader::new(stdout).read_line(&mut line).await? == 0 {
            let status = running.child.wait().await?;
            bail!("Dagger stopped before opening a session ({status})");
        }
        Ok(line)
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

    /// Closes the session within the limit, or kills the process. There is
    /// nothing to close, and no error, if the process had already ended.
    async fn abandon(mut self) -> Result<()> {
        if self.child.try_wait()?.is_some() {
            return Ok(());
        }
        let Ok(closed) = timeout(SESSION_STOP, self.close()).await else {
            bail!("still running after {SESSION_STOP:?}, so it was killed");
        };
        closed
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        // Without a runtime, as when Buildpool exits, the process is killed.
        if let Some(running) = self.running.take()
            && let Ok(runtime) = Handle::try_current()
        {
            let job = std::mem::take(&mut self.job);
            runtime.spawn(async move {
                if let Err(error) = running.abandon().await {
                    crate::log_line!(
                        "buildpool: the abandoned Dagger session of job {job} did not close in \
                         order: {error:#}"
                    );
                }
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Stdio;
    use tokio::{io::AsyncReadExt, process::Command, time::Instant};

    fn shell(script: &str) -> Child {
        Command::new("sh")
            .args(["-c", script])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap()
    }

    async fn abandon(mut process: Process) -> Result<()> {
        process.running.take().unwrap().abandon().await
    }

    #[tokio::test(start_paused = true)]
    async fn a_dropped_session_that_does_not_close_is_killed_after_the_limit() {
        let mut child = shell("exec sleep 600");
        let mut stdout = child.stdout.take().unwrap();
        let started = Instant::now();
        drop(Process::new(child, None, "7"));
        // Its end closes the pipe. The clock moves on while nothing else does.
        stdout.read_to_end(&mut Vec::new()).await.unwrap();
        assert_eq!(started.elapsed(), SESSION_STOP);
    }

    #[tokio::test(start_paused = true)]
    async fn a_session_that_reaches_the_limit_is_reported() {
        let process = Process::new(shell("exec sleep 600"), None, "7");
        assert_eq!(
            abandon(process).await.unwrap_err().to_string(),
            "still running after 5s, so it was killed"
        );
    }

    #[tokio::test]
    async fn a_session_that_fails_to_close_is_reported_and_a_normal_end_is_not() {
        let process = Process::new(shell("read -r _; exit 0"), None, "7");
        abandon(process).await.unwrap();
        let process = Process::new(shell("read -r _; exit 3"), None, "7");
        assert_eq!(
            abandon(process).await.unwrap_err().to_string(),
            "Dagger session ended with exit status: 3"
        );
    }

    #[tokio::test]
    async fn a_session_that_had_already_ended_is_not_reported_again() {
        let mut process = Process::new(shell("exit 3"), None, "7");
        assert_eq!(
            process.connection().await.unwrap_err().to_string(),
            "Dagger stopped before opening a session (exit status: 3)"
        );
        abandon(process).await.unwrap();
    }
}
