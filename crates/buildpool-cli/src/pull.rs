use super::output::{print_json, print_result};
use anyhow::{Context, Result, bail};
use buildpool::{
    Pool,
    controller::{
        Submission,
        agent::{self, Link, PullJob, PullOutcome, PullReport},
        pull::PullClient,
    },
};
use std::{future::poll_fn, path::Path, pin::pin, sync::OnceLock, task::Poll, time::Duration};
use tokio::{
    signal::unix::{Signal, SignalKind, signal},
    time::timeout,
};

pub(super) fn client(url: Option<&str>, name: &str) -> Result<PullClient> {
    let server = url.context("pass --server or set BUILDPOOL_SERVER")?;
    let token = std::env::var(name).with_context(|| format!("set {name}"))?;
    PullClient::new(server, &token)
}

pub(super) fn submitter(url: Option<&str>) -> Result<PullClient> {
    client(url, "BUILDPOOL_SUBMIT_TOKEN")
}

/// The signals that end a command which must clean up first.
const SHUTDOWN: &[SignalKind] = &[SignalKind::interrupt(), SignalKind::terminate()];

struct Signals(Vec<Signal>);

impl Signals {
    fn new(kinds: &[SignalKind]) -> Result<Self> {
        let signals: Result<_, _> = kinds.iter().map(|kind| signal(*kind)).collect();
        Ok(Self(signals?))
    }

    /// Waits for the next one of any kind.
    async fn next(&mut self) {
        poll_fn(|cx| {
            if self.0.iter_mut().any(|one| one.poll_recv(cx).is_ready()) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }
}

pub(super) fn shutdown() -> Result<impl Future<Output = ()>> {
    let mut signals = Signals::new(SHUTDOWN)?;
    Ok(async move { signals.next().await })
}

/// How long a cancellation may take before the user learns how to skip it.
const CANCEL_NOTICE: Duration = Duration::from_secs(2);

/// The first interruption, which cancels the job, and one after the notice, for
/// a user who does not wait until the controller has answered the cancellation.
pub(super) fn interruptions(
    kinds: &[SignalKind],
) -> Result<(
    impl Future<Output = ()> + use<>,
    impl Future<Output = ()> + use<>,
)> {
    let mut stop = Signals::new(kinds)?;
    let first = async move { stop.next().await };
    let mut signals = Signals::new(kinds)?;
    let second = async move {
        signals.next().await;
        // One interruption may arrive twice, from the terminal and from a
        // parent process. That must not cut the cancellation short.
        let repeated = async {
            loop {
                signals.next().await;
            }
        };
        let _: Result<(), _> = timeout(CANCEL_NOTICE, repeated).await;
        // The job may also have ended by itself, and its result be on its way.
        eprintln!("buildpool: still waiting for the job to end; interrupt again to leave at once");
        signals.next().await;
    };
    Ok((first, second))
}

/// How `run --pull` hands the job over, matching the controller's `run`.
pub(super) struct Run<'a> {
    pub(super) detach: bool,
    pub(super) key: Option<String>,
    pub(super) timings: bool,
    pub(super) state: &'a Path,
}

pub(super) async fn run(
    client: &PullClient,
    pool: &Pool,
    submission: Submission,
    how: Run<'_>,
) -> Result<u8> {
    if how.detach {
        let key = how.key.as_deref();
        let job = agent::submit_durable(client, pool, how.state, submission, key, true).await?;
        println!("{}", job.id());
        return Ok(0);
    }
    // Listen before submitting, so an interrupt during submission still
    // cancels the job this process owns.
    let (stop, leave) = interruptions(SHUTDOWN)?;
    let number = OnceLock::new();
    let ended = async {
        match &how.key {
            // The process owns the job: it ends when this process ends.
            None => agent::submit(client, pool, how.state, submission, stop)
                .await?
                .map_or(Ok(130), |result| print_result(result, how.timings)),
            Some(key) => keyed(client, pool, submission, (key, &number), &how, stop).await,
        }
    };
    tokio::select! {
        biased;
        () = leave => {
            // Only a job with a key may go on without this process.
            let job = match (number.get(), &how.key) {
                (Some(id), _) => format!("; job {id} may still run"),
                (None, Some(key)) => format!("; the job with key {key} may still run"),
                (None, None) => String::new(),
            };
            eprintln!("buildpool: left before the end of the job was confirmed{job}");
            Ok(130)
        }
        code = ended => code,
    }
}

/// Submit under a key and wait for the job, which outlives this process. Its
/// number is set once it is known.
async fn keyed(
    client: &PullClient,
    pool: &Pool,
    submission: Submission,
    (key, number): (&str, &OnceLock<i64>),
    how: &Run<'_>,
    stop: impl Future<Output = ()>,
) -> Result<u8> {
    let mut stop = pin!(stop);
    let submitted =
        agent::submit_keyed(client, pool, how.state, submission, key, stop.as_mut()).await?;
    let Some(job) = submitted else {
        return Ok(130);
    };
    number.get_or_init(|| job.id());
    // One link, so that the wait and the cancellation share an outage.
    let link = Link::new(client);
    tokio::select! {
        biased;
        () = stop => {
            // A replay of a key first submitted detached only watches it.
            if !job.detached() {
                job.cancel(&link).await?;
            }
            Ok(130)
        }
        code = finish(&link, &job, how.timings) => code,
    }
}

/// Attach to a detached job and collect its result; never cancels it.
pub(super) async fn watch(client: &PullClient, state: &Path, id: i64, timings: bool) -> Result<u8> {
    let job = PullJob::open(client, state, id)?;
    let stop = shutdown()?;
    let link = Link::new(client);
    tokio::select! {
        code = finish(&link, &job, timings) => code,
        () = stop => Ok(130),
    }
}

/// Attach like [`watch`], but print one JSON object for the job's end and
/// leave its output to `logs --pull`. The exit code is the one `watch` gives.
pub(super) async fn watch_json(client: &PullClient, state: &Path, id: i64) -> Result<u8> {
    let job = PullJob::open(client, state, id)?;
    let stop = shutdown()?;
    let report = tokio::select! {
        report = job.report(client) => report,
        () = stop => return Ok(130),
    };
    // One line, so a caller may read it as a single JSON record.
    println!("{}", serde_json::to_string(&report)?);
    exit_code(&report)
}

fn exit_code(report: &PullReport) -> Result<u8> {
    match (report.outcome, report.exit_code) {
        (_, Some(code)) => Ok(code),
        (PullOutcome::Cancelled, None) => Ok(130),
        _ => bail!(
            "job {}: {}",
            report.id,
            report.error.as_deref().unwrap_or("ended without a result")
        ),
    }
}

pub(super) async fn cancel(client: &PullClient, state: &Path, id: i64) -> Result<()> {
    let job = PullJob::open(client, state, id)?;
    let accepted = job.cancel(&Link::new(client)).await?;
    let status = job.status(client).await.with_context(|| {
        if accepted {
            format!(
                "the controller accepted the cancellation of job {id}, but its state is unknown"
            )
        } else {
            format!("the controller did not cancel job {id}, and its state is unknown")
        }
    })?;
    print_json(&serde_json::json!({
        "id": id,
        "accepted": accepted,
        "status": status,
    }))
}

async fn finish(link: &Link<'_>, job: &PullJob, timings: bool) -> Result<u8> {
    match job.wait(link).await {
        Ok(Some(result)) => print_result(result, timings),
        Ok(None) => Ok(130),
        Err(error) => Err(error.context(format!("job {}", job.id()))),
    }
}

#[cfg(test)]
mod tests;
