//! Jobs that the controller runs itself: `run` and `jobs watch` with a server.
use super::{output::print_result, pull::interruptions};
use anyhow::{Context, Result, bail};
use buildpool::controller::{Client, Submission, agent::Link};
use std::{io::Read, time::Duration};
use tokio::signal::unix::SignalKind;

fn new_submission_key() -> Result<String> {
    let mut random = [0_u8; 16];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut random)?;
    Ok(random.iter().map(|byte| format!("{byte:02x}")).collect())
}

/// Submit a job and, unless it is detached, wait for it. An interruption then
/// cancels it.
pub(super) async fn run(
    client: &Client,
    submission: &Submission,
    key: Option<String>,
    detach: bool,
    timings: bool,
) -> Result<u8> {
    let link = Link::new(client);
    let submitted = if let Some(key) = key {
        link.submit_with_key(submission, &key).await?
    } else if link.supports_submission_replay().await? {
        let key = new_submission_key()?;
        link.submit_with_key(submission, &key).await?
    } else {
        client.submit(submission).await?
    };
    let id = submitted.id;
    if detach {
        println!("{id}");
        return Ok(0);
    }
    // Only Ctrl-C cancels the job. It outlives a submitter that is terminated.
    let (stop, leave) = interruptions(&[SignalKind::interrupt()])?;
    let ended = async {
        tokio::select! {
            biased;
            () = stop => {
                let cancelled = link.cancel(id).await;
                cancelled.with_context(|| {
                    format!("job {id} was not cancelled and may still run")
                })?;
                Ok(130)
            }
            code = finish(&link, id, timings) => code,
        }
    };
    tokio::select! {
        biased;
        () = leave => {
            eprintln!(
                "buildpool: left before the end of the job was confirmed; job {id} may still run"
            );
            Ok(130)
        }
        code = ended => code,
    }
}

/// Wait for a job and print its result; never cancels it.
pub(super) async fn watch(client: &Client, id: i64, timings: bool) -> Result<u8> {
    let link = Link::new(client);
    tokio::select! {
        code = finish(&link, id, timings) => code,
        signal = tokio::signal::ctrl_c() => {
            signal.context("waiting for interrupt")?;
            Ok(130)
        }
    }
}

async fn finish(link: &Link<'_, Client>, id: i64, timings: bool) -> Result<u8> {
    let mut previous = String::new();
    loop {
        let view = link.job(id).await?;
        if previous != view.status {
            eprintln!("buildpool: job {id} {}", view.status);
            previous.clone_from(&view.status);
        }
        if view.is_terminal() {
            return match view.status.as_str() {
                "cancelled" => Ok(130),
                "interrupted" => bail!("job {id} was interrupted"),
                "failed" if view.error.is_some() => {
                    bail!("job {id}: {}", view.error.unwrap_or_default())
                }
                _ => print_result(link.result(id).await?, timings),
            };
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}
