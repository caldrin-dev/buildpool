use anyhow::{Context, Result};
use buildpool::controller::pull::PullClient;
use tokio::signal::unix::{SignalKind, signal};

pub(super) fn client(url: Option<&str>, name: &str) -> Result<PullClient> {
    let server = url.context("pass --server or set BUILDPOOL_SERVER")?;
    let token = std::env::var(name).with_context(|| format!("set {name}"))?;
    PullClient::new(server, &token)
}

pub(super) fn shutdown() -> Result<impl Future<Output = ()>> {
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    Ok(async move {
        tokio::select! {
            _ = interrupt.recv() => (),
            _ = terminate.recv() => (),
        }
    })
}
