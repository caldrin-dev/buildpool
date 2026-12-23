//! Jobs that the controller runs itself: `run` and `jobs watch` with a server.
use super::{output::print_result, pull::interruptions};
use anyhow::{Context, Result, bail};
use buildpool::controller::{Client, Submission, agent::Link, pull::rejected};
use std::{
    cell::RefCell,
    io::Read,
    pin::{Pin, pin},
    time::Duration,
};
use tokio::signal::unix::SignalKind;

fn new_submission_key() -> Result<String> {
    let mut random = [0_u8; 16];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut random)?;
    Ok(random.iter().map(|byte| format!("{byte:02x}")).collect())
}

/// Submit a job and, unless it is detached, wait for it. An interruption then
/// cancels it, also one before its number has arrived.
pub(super) async fn run(
    client: &Client,
    submission: &Submission,
    key: Option<String>,
    detach: bool,
    timings: bool,
) -> Result<u8> {
    // Only Ctrl-C cancels the job. It outlives a submitter that is terminated.
    // Listen before submitting: the controller may start the job before its
    // answer arrives.
    let (stop, leave) = interruptions(&[SignalKind::interrupt()])?;
    // What to call the job, once the controller may have it.
    let job = RefCell::new(None);
    let ended = async {
        let link = Link::new(client);
        let mut stop = pin!(stop);
        let submitted = submit(&link, client, submission, key, detach, &job, stop.as_mut());
        let Some(id) = submitted.await? else {
            return Ok(130);
        };
        if detach {
            println!("{id}");
            return Ok(0);
        }
        job.replace(Some(format!("job {id}")));
        tokio::select! {
            biased;
            () = stop => {
                link.cancel(id).await?;
                Ok(130)
            }
            code = finish(&link, id, timings) => code,
        }
    };
    tokio::select! {
        biased;
        () = leave => {
            let job = job.take().map(|job| format!("; {job} may still run"));
            eprintln!(
                "buildpool: left before the end of the job was confirmed{}",
                job.unwrap_or_default()
            );
            Ok(130)
        }
        code = ended => code,
    }
}

/// Submit the job and return its number, or `None` once `stop` ended the
/// submission and the job is cancelled.
async fn submit(
    link: &Link<'_, Client>,
    client: &Client,
    submission: &Submission,
    chosen: Option<String>,
    detach: bool,
    job: &RefCell<Option<String>>,
    mut stop: Pin<&mut impl Future<Output = ()>>,
) -> Result<Option<i64>> {
    let named = chosen.is_some();
    let key = if let Some(key) = chosen {
        key
    } else {
        let replays = tokio::select! {
            biased;
            () = stop.as_mut() => return Ok(None),
            replays = link.supports_submission_replay() => replays?,
        };
        if !replays {
            // Such a controller finds the job by its number only, so an
            // interruption has to wait for that.
            job.replace(Some("the job".into()));
            let mut submitted = pin!(client.submit(submission));
            tokio::select! {
                biased;
                () = stop => {}
                submitted = submitted.as_mut() => return Ok(Some(submitted?.id)),
            }
            let id = match submitted.await {
                Ok(submitted) => submitted.id,
                Err(error) if rejected(&error) => return Err(error),
                Err(error) => return Err(error.context("the job may still run")),
            };
            job.replace(Some(format!("job {id}")));
            link.cancel(id).await?;
            return Ok(None);
        }
        new_submission_key()?
    };
    job.replace(Some(format!("the job with key {key}")));
    tokio::select! {
        biased;
        () = stop => {
            if !named {
                link.withdraw(&key).await?;
            } else if detach {
                // The key may name a job that was handed over before, and its
                // user can find the job with it.
                eprintln!("buildpool: the job with key {key} may still run");
            } else {
                link.withdraw_replay(submission, &key).await?;
            }
            Ok(None)
        }
        submitted = link.submit_with_key(submission, &key) => Ok(Some(submitted?.id)),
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
