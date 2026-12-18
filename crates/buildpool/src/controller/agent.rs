//! Outbound Studio worker and paired foreground submitter.
use super::{
    Submission,
    pull::{Completion, LEASE_MS, Lease, LocalTicket, Poll, PullClient},
};
use crate::{JobResult, Pool, Provider, Worker, engine::Placement, queue::Ticket, slots::Slot};
use anyhow::{Context, Result, bail, ensure};
use std::{
    fs::File,
    io::Read,
    path::Path,
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};
use tokio::{
    task::spawn_blocking,
    time::{sleep, timeout},
};
use tokio_util::sync::CancellationToken;

mod remote;
mod spool;
#[cfg(test)]
mod tests;

fn random_id() -> Result<String> {
    let mut bytes = [0_u8; 32];
    File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

/// The agent's one worker: a local Linux VM, or `tailscale://<suffix>` for
/// AWS slots that the controller leases.
fn local(pool: &Pool) -> Result<&Worker> {
    let [worker] = pool.workers() else {
        bail!("configure one dedicated local Linux worker");
    };
    let local_vm = worker.provider == Provider::Mac
        && worker
            .engine
            .as_deref()
            .is_some_and(|engine| engine.starts_with("unix:///"));
    ensure!(
        matches!(worker.platform.as_str(), "linux/arm64" | "linux/amd64")
            && (local_vm || worker.leased_engine().is_ok()),
        "pull execution requires a local Linux VM with a Unix socket or leased AWS engines"
    );
    Ok(worker)
}

/// Queue one locally authorized job. The caller owns the only copy of the
/// output destination and publishes it only after accepted completion.
pub async fn submit(
    client: &PullClient,
    pool: &Pool,
    state: &Path,
    mut submission: Submission,
    shutdown: impl Future<Output = ()>,
) -> Result<Option<JobResult>> {
    let worker = local(pool)?;
    let options = &mut submission.options;
    let platform = options
        .platform
        .get_or_insert_with(|| worker.platform.clone());
    ensure!(
        *platform == worker.platform
            && options
                .provider
                .is_none_or(|provider| provider == worker.provider)
            && options.spot_retries.is_none(),
        "pull submission must match the local worker"
    );
    let platform = platform.clone();
    options.provider = Some(worker.provider);
    let wait_ms = u64::try_from(options.wait_for_slot.as_millis())?;
    ensure!(
        (1..=86_400_000).contains(&wait_ms),
        "invalid queue deadline"
    );
    ensure!(
        options.timeout <= Duration::from_secs(86_400),
        "local timeout exceeds one day"
    );
    if worker.leases_aws() {
        remote::egress_free(&submission.job.network)?;
    }
    let budget = options.wait_for_slot + options.timeout + Duration::from_secs(60);
    pool.prepare(&mut submission.job, options)?;
    let root = spool::root(state)?;
    let stage = spawn_blocking(move || spool::Pending::stage(&root, submission, platform, wait_ms));
    tokio::pin!(shutdown);
    let pending = tokio::select! {
        biased;
        () = &mut shutdown => return Ok(None),
        pending = stage => pending??,
    };
    let ticket = &pending.ticket;
    let wait = async {
        let id = match client.submit(ticket).await {
            Ok(id) => id,
            Err(_) => client.submit(ticket).await?,
        };
        pending.bind(id)?;
        loop {
            let status = match client.status(ticket).await {
                Ok(status) => status,
                Err(_) => client.status(ticket).await?,
            };
            match status.as_str() {
                "queued" | "scheduling" | "running" | "cancelling" => {
                    sleep(Duration::from_millis(250)).await
                }
                "cancelled" => return Ok(None),
                "succeeded" | "failed" => {
                    // The status transaction commits before the worker receives
                    // its response. A status alone never authorizes an export.
                    timeout(Duration::from_secs(12), async {
                        while !pending.acknowledged() {
                            sleep(Duration::from_millis(25)).await;
                        }
                    })
                    .await
                    .context("no local completion receipt")?;
                    return Ok(Some(status == "succeeded"));
                }
                "interrupted" => bail!("local job interrupted"),
                _ => bail!("unknown job status"),
            }
        }
    };
    let outcome = tokio::select! {
        biased;
        () = &mut shutdown => {
            client.cancel(ticket).await?;
            return Ok(None);
        }
        outcome = timeout(budget, wait) => outcome.context("local controller deadline elapsed").and_then(|result| result),
    };
    match outcome {
        Ok(Some(succeeded)) => spawn_blocking(move || pending.finish(succeeded))
            .await?
            .map(Some),
        Ok(None) => Ok(None),
        Err(error) => {
            let _ = client.cancel(ticket).await;
            Err(error)
        }
    }
}

/// Poll only while this physical slot is locked and available. One process
/// owns one slot, allowing independent drain and restart.
pub async fn serve(
    client: &PullClient,
    pool: &Pool,
    state: &Path,
    number: u16,
    shutdown: impl Future<Output = ()>,
) -> Result<()> {
    let worker = local(pool)?;
    let root = spool::root(state)?;
    let stopping = CancellationToken::new();
    let mut cleanup = Instant::now();
    tokio::pin!(shutdown);
    loop {
        if Instant::now() >= cleanup {
            let path = root.clone();
            spawn_blocking(move || spool::reap(&path)).await??;
            cleanup = Instant::now() + Duration::from_secs(60);
        }
        let next = async {
            if stopping.is_cancelled() {
                return Ok(());
            }
            if let Some(slot) = pool.reserve_local(worker, number)? {
                let poll = Poll {
                    session: random_id()?,
                    nonce: random_id()?,
                    slot: number,
                    platform: worker.platform.clone(),
                    remote: worker.leases_aws(),
                };
                let lease = match client.poll(&poll).await {
                    Ok(lease) => lease,
                    Err(_) => client.poll(&poll).await?,
                };
                if let Some(lease) = lease {
                    assigned(client, pool, worker, &root, slot, lease, &stopping).await?;
                    return Ok::<_, anyhow::Error>(());
                }
            }
            sleep(Duration::from_secs(1)).await;
            Ok(())
        };
        tokio::pin!(next);
        tokio::select! {
            biased;
            () = &mut shutdown => {
                stopping.cancel();
                return next.await;
            }
            done = &mut next => done?,
        }
    }
}

async fn assigned(
    client: &PullClient,
    pool: &Pool,
    worker: &Worker,
    root: &Path,
    slot: Slot,
    lease: Lease,
    stopping: &CancellationToken,
) -> Result<()> {
    let dir = root.join(&lease.ticket.handle);
    let _hold = slot.hold_until_receipt()?;
    let last = AtomicU64::new(crate::queue::now_ms());
    let fresh = |start: u64| {
        crate::queue::now_ms()
            .checked_sub(start)
            .is_some_and(|ms| ms < LEASE_MS / 2)
    };
    let cancellation = stopping.child_token();
    let run = async {
        let active = File::open(dir.join("executing"))?;
        let _active = spool::SpoolLock::acquire(active)?;
        ensure!(client.renew(&lease).await?, "lease withdrawn");
        // Submission and poll may race. Never trust a controller-supplied job
        // number until the originating process has bound its local ticket.
        timeout(Duration::from_secs(12), async {
            while !dir.join("job").is_file() && spool::alive(&dir) {
                sleep(Duration::from_millis(25)).await;
            }
        })
        .await?;
        let local = dir.clone();
        let ticket = lease.ticket.clone();
        let id = lease.job_id;
        let manifest = spawn_blocking(move || spool::consume(&local, &ticket, id)).await??;
        let Submission { mut job, options } = manifest.submission;
        pool.prepare(&mut job, &options)?;
        ensure!(
            !cancellation.is_cancelled() && spool::alive(&dir) && client.renew(&lease).await?,
            "lease no longer valid"
        );
        let ticket = Ticket::reserved(id, pool.request(&options));
        // The local slot lock stays held while a leased AWS slot executes.
        let mut held = None;
        let placement = match (&lease.remote, worker.leases_aws()) {
            (None, false) => Placement::Local {
                slot,
                worktree: manifest.worktree,
            },
            (Some(remote), true) => {
                remote::egress_free(&job.network)?;
                let (leased, target) =
                    remote::placement(worker.leased_engine()?, &worker.platform, remote)?;
                held = Some(slot);
                Placement::Remote {
                    slot: leased,
                    worktree: manifest.worktree,
                    target,
                }
            }
            _ => bail!("lease placement does not match this agent"),
        };
        let result = pool
            .execute_ticket(job, options, &ticket, &cancellation, placement)
            .await
            .map(|result| result.command);
        drop(held);
        let local = dir.clone();
        spawn_blocking(move || {
            spool::result(&local, &result)?;
            Ok::<_, anyhow::Error>(result)
        })
        .await?
    };
    let monitor = async {
        loop {
            sleep(Duration::from_millis(LEASE_MS / 6)).await;
            let start = crate::queue::now_ms();
            let previous = last.load(Ordering::Relaxed);
            if !fresh(previous)
                || !spool::alive(&dir)
                || !matches!(client.renew(&lease).await, Ok(true))
                || !fresh(start)
                || !fresh(previous)
            {
                return;
            }
            last.store(start, Ordering::Relaxed);
        }
    };
    let result = {
        tokio::pin!(run);
        // macOS monotonic timers may pause during sleep. Fence execution
        // on the first poll after a wall-clock jump in either direction.
        let guarded = std::future::poll_fn(|cx| {
            if !fresh(last.load(Ordering::Relaxed)) {
                cancellation.cancel();
            }
            run.as_mut().poll(cx)
        });
        tokio::select! {
            biased;
            () = monitor => {
                cancellation.cancel();
                let _ = run.await;
                None
            }
            result = guarded => result.ok().filter(|_| !cancellation.is_cancelled()),
        }
    };
    let staged = result.is_some();
    let result = result.and_then(Result::ok);
    let completion = Completion {
        lease,
        exit_code: result.as_ref().map(|result| result.exit_code),
        timing: result.map(|result| result.timing).unwrap_or_default(),
    };
    let accepted = match client.complete(&completion).await {
        Ok(accepted) => accepted,
        Err(_) => client.complete(&completion).await?,
    };
    if accepted && staged && spool::alive(&dir) {
        spool::acknowledge(&dir, completion.exit_code)?;
    }
    Ok(())
}
