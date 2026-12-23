//! Outbound Studio worker and paired foreground submitter.
use super::{
    Submission,
    pull::{Completion, Cut, Lease, LocalTicket, Poll, PullClient, REQUEST_LIMIT, unanswered},
};
use crate::{
    ContainerSource, JobResult, Outcome, Pool, Provider, Worker,
    egress::LEASED_SETUP,
    ended::{Unclosed, engine_fault_of, outcome_of, timing_of},
    engine::Placement,
    log::Failures,
    queue::Ticket,
    slots::{FileLock, Slot},
};
use anyhow::{Context, Result, bail, ensure};
use std::{
    fs::File,
    io::Read,
    path::{Path, PathBuf},
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant},
};
use tokio::{
    task::spawn_blocking,
    time::{sleep, timeout},
};
use tokio_util::sync::CancellationToken;

mod durable;
mod engine_gate;
mod hold;
mod link;
mod logs;
mod outage;
mod remote;
mod report;
mod spool;
#[cfg(test)]
mod tests;

pub use durable::{KeyConflict, PullJob, RETENTION, submit_durable, submit_keyed};
#[cfg(test)]
pub(super) use hold::Terms;
pub use link::Link;
pub(crate) use logs::append_log;
pub use report::{PullOutcome, PullReport, PullStatus};

/// The timing of this agent's leases.
const TERMS: hold::Terms = if cfg!(test) {
    hold::Terms {
        renewal: Duration::from_millis(50),
        retry: Duration::from_millis(50),
        lease: Duration::from_secs(6),
        margin: Duration::from_secs(2),
        binding: hold::TERMS.binding,
    }
} else {
    hold::TERMS
};

fn random_id() -> Result<String> {
    let mut bytes = [0_u8; 32];
    File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

/// The agent's one worker: a local Linux VM, a local Tart base for macOS, or
/// `tailscale://<suffix>` for AWS slots that the controller leases.
fn local(pool: &Pool) -> Result<&Worker> {
    let [worker] = pool.workers() else {
        bail!("configure one dedicated local worker");
    };
    let engine = worker.engine.as_deref().unwrap_or_default();
    let mac = worker.provider == Provider::Mac;
    // Configuration validation already binds darwin/arm64 to a local
    // `tart://buildpool-…` base and caps it at two slots.
    let accepted = match worker.platform.as_str() {
        "linux/arm64" | "linux/amd64" => {
            (mac && engine.starts_with("unix:///")) || worker.leased_engine().is_ok()
        }
        "darwin/arm64" => mac && engine.starts_with("tart://"),
        _ => false,
    };
    ensure!(
        accepted,
        "pull execution requires a local Linux VM with a Unix socket, a local Tart base, or leased AWS engines"
    );
    Ok(worker)
}

/// Resolve every path against this process and fill in the local worker's
/// defaults, so a submission means the same thing to any later reader, in any
/// working directory. Idempotent.
fn normalize(pool: &Pool, mut submission: Submission) -> Result<Submission> {
    let worker = local(pool)?;
    let options = &mut submission.options;
    options
        .platform
        .get_or_insert_with(|| worker.platform.clone());
    options.provider.get_or_insert(worker.provider);
    let job = &mut submission.job;
    job.source = job
        .source
        .canonicalize()
        .context("resolving source directory")?;
    if let ContainerSource::DockerContext(path) = &mut job.container {
        *path = path
            .canonicalize()
            .context("resolving Docker build context")?;
    }
    if let Some(output) = &mut job.output {
        output.destination = std::path::absolute(&output.destination)?;
    }
    Ok(submission)
}

/// Validate a submission against the local worker. Returns the prepared
/// submission, its platform, queue deadline and overall budget.
fn admit(pool: &Pool, submission: Submission) -> Result<(Submission, String, u64, Duration)> {
    let worker = local(pool)?;
    let mut submission = normalize(pool, submission)?;
    let options = &mut submission.options;
    ensure!(
        options.platform.as_ref() == Some(&worker.platform)
            && options.provider == Some(worker.provider)
            && options.spot_retries.is_none(),
        "pull submission must match the local worker"
    );
    let platform = worker.platform.clone();
    let wait_ms = u64::try_from(options.wait_for_slot.as_millis())?;
    ensure!(
        (1..=86_400_000).contains(&wait_ms),
        "invalid queue deadline"
    );
    ensure!(
        options.timeout <= Duration::from_secs(86_400),
        "local timeout exceeds one day"
    );
    // A job may get its AWS slot at its queue deadline and then wait for the
    // engine to start, before its own timeout begins.
    let setup = if worker.leases_aws() {
        LEASED_SETUP
    } else {
        Duration::ZERO
    };
    let budget = options.wait_for_slot + setup + options.timeout + Duration::from_secs(60);
    pool.prepare_for(&mut submission.job, options, worker.leases_aws())?;
    Ok((submission, platform, wait_ms, budget))
}

/// Queue one locally authorized job. The caller owns the only copy of the
/// output destination and publishes it only after accepted completion.
///
/// `shutdown` ends the wait at once and cancels the job. While the controller
/// is away this goes on trying to deliver that, for as long as it would have
/// waited for the job. Dropping the future stops that too, and the job ends
/// without its submitter.
pub async fn submit(
    client: &PullClient,
    pool: &Pool,
    state: &Path,
    submission: Submission,
    shutdown: impl Future<Output = ()>,
) -> Result<Option<JobResult>> {
    let (submission, platform, wait_ms, budget) = admit(pool, submission)?;
    let root = spool::root(state)?;
    let leased = local(pool)?.leases_aws();
    let staging = CancellationToken::new();
    let _abandoned = staging.clone().drop_guard();
    let stage = spawn_blocking(move || {
        spool::Pending::stage(&root, submission, platform, wait_ms, leased, &staging)
    });
    tokio::pin!(shutdown);
    let pending = tokio::select! {
        biased;
        () = &mut shutdown => return Ok(None),
        pending = stage => pending??,
    };
    let ticket = &pending.ticket;
    let link = Link::new(client);
    // Set once the controller reported a terminal state: nothing is left to cancel.
    let ended = AtomicBool::new(false);
    let wait = async {
        let id = link.submit(ticket).await?;
        pending.bind(id)?;
        use durable::{JobInterrupted, Settled};
        Ok(match durable::settle(&link, ticket, pending.dir()).await? {
            Settled::Cancelled => None,
            Settled::Finished(succeeded) => Some(succeeded),
            Settled::Interrupted(reason) => {
                ended.store(true, Ordering::Relaxed);
                return Err(JobInterrupted(reason).into());
            }
            Settled::Unfinished(unfinished) => {
                ended.store(true, Ordering::Relaxed);
                return Err(unfinished.error);
            }
        })
    };
    let outcome = tokio::select! {
        biased;
        () = &mut shutdown => {
            link.withdraw(ticket, || Ok(None)).await?;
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
            if !ended.load(Ordering::Relaxed) {
                // The error says why the job ends. An interruption leaves the
                // cancellation to the agent, which stops a job on its own once
                // the submitter is gone.
                tokio::select! {
                    biased;
                    () = &mut shutdown => {}
                    _ = link.cancel(ticket) => {}
                }
            }
            Err(error)
        }
    }
}

/// Sleeps for `period`, or less once the agent is stopping.
async fn pause(period: Duration, stopping: &CancellationToken) {
    tokio::select! {
        () = sleep(period) => {}
        () = stopping.cancelled() => {}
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
    serve_on(client, pool, state, number, TERMS, shutdown).await
}

/// [`serve`] with leases on other terms.
pub(super) async fn serve_on(
    client: &PullClient,
    pool: &Pool,
    state: &Path,
    number: u16,
    terms: hold::Terms,
    shutdown: impl Future<Output = ()>,
) -> Result<()> {
    let worker = local(pool)?;
    let agent = Agent {
        client,
        pool,
        worker,
        terms,
        outage: outage::Outage::new(),
    };
    let root = spool::root(state)?;
    let durable = spool::durable_root(state)?;
    spool::advertise_durable(&root)?;
    let stopping = CancellationToken::new();
    let mut gate = engine_gate::EngineGate::new(worker);
    let mut cleanup = Instant::now();
    let mut reaping = Failures::new("buildpool: removing old local jobs", "failed");
    // A poll that got no answer may have leased a job. Repeating that same
    // poll recovers the lease, and a new one could not.
    let mut open: Option<Poll> = None;
    tokio::pin!(shutdown);
    loop {
        if Instant::now() >= cleanup {
            let (root, durable) = (root.clone(), durable.clone());
            let reaped =
                spawn_blocking(move || spool::reap(&root).and(durable::reap(&durable))).await?;
            reaping.report(&reaped);
            cleanup = Instant::now() + Duration::from_secs(60);
        }
        let next = async {
            if stopping.is_cancelled() {
                return Ok(());
            }
            // Probe before reserving or polling, so a dead engine leases
            // nothing. Jobs already running keep renewing in `assigned`.
            let ready = tokio::select! {
                ready = gate.ready() => ready,
                () = stopping.cancelled() => return Ok(()),
            };
            if !ready {
                pause(engine_gate::BACKOFF, &stopping).await;
                return Ok(());
            }
            if let Some(slot) = pool.reserve_local(worker, number)? {
                let poll = match open.take() {
                    Some(poll) => poll,
                    None => Poll {
                        session: random_id()?,
                        nonce: random_id()?,
                        slot: number,
                        platform: worker.platform.clone(),
                        remote: worker.leases_aws(),
                    },
                };
                let claimed = hold::claim(client, &poll, hold::Moment::read).await;
                agent.outage.note("polling for work", &claimed);
                let claimed = match claimed {
                    // Keep serving through an outage.
                    Err(error) if unanswered(&error) => {
                        open = Some(poll);
                        None
                    }
                    claimed => claimed?,
                };
                if let Some((lease, claimed)) = claimed {
                    let dir = spool::locate(&root, &durable, &lease.ticket.handle);
                    assigned(&agent, dir, slot, (lease, claimed), &stopping).await?;
                    return Ok::<_, anyhow::Error>(());
                }
            }
            pause(Duration::from_secs(1), &stopping).await;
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

struct Agent<'a> {
    client: &'a PullClient,
    pool: &'a Pool,
    worker: &'a Worker,
    terms: hold::Terms,
    /// One for all requests, so that any answer ends the outage.
    outage: outage::Outage,
}

async fn assigned(
    agent: &Agent<'_>,
    dir: PathBuf,
    slot: Slot,
    (lease, claimed): (Lease, hold::Moment),
    stopping: &CancellationToken,
) -> Result<()> {
    let Agent {
        client,
        pool,
        worker,
        terms,
        ref outage,
    } = *agent;
    let _locks = slot.hold_until_receipt()?;
    // An entry that this agent never saw says nothing about the submitter,
    // which may wait with another state directory or on another Mac.
    let attended = spool::attended(&dir);
    let leased = hold::Leased {
        client,
        lease: &lease,
        dir: &dir,
    };
    let hold = hold::Hold::new(leased, terms, claimed, outage);
    let cancellation = stopping.child_token();
    // Set if the job's work may still run on a leased engine.
    let unclosed = AtomicBool::new(false);
    // A stopping agent does not wait for a controller that is out of reach. A
    // job whose lease is lost before it starts had to stop, as one that runs.
    let confirmed = async || {
        let renewed = cancellation.run_until_cancelled(hold.renew()).await;
        let held = renewed == Some(true);
        if !held {
            cancellation.cancel();
        }
        held
    };
    let run = async {
        let active = File::open(dir.join("executing"))?;
        let _active = FileLock::acquire(active)?;
        ensure!(confirmed().await, "lease withdrawn");
        // Submission and poll may race. Never trust a controller-supplied job
        // number until the originating process has bound its local ticket.
        let bound = timeout(terms.binding, async {
            while !dir.join("job").is_file() && spool::alive(&dir) {
                sleep(Duration::from_millis(25)).await;
            }
        });
        // The number may take long, and a job that must stop does not need it.
        cancellation
            .run_until_cancelled(bound)
            .await
            .context("stopped before the job had its number")??;
        let local = dir.clone();
        let ticket = lease.ticket.clone();
        let id = lease.job_id;
        let manifest = spawn_blocking(move || spool::consume(&local, &ticket, id)).await??;
        let Submission { mut job, options } = manifest.submission;
        pool.prepare_for(&mut job, &options, worker.leases_aws())?;
        ensure!(confirmed().await, "lease no longer valid");
        let ticket = Ticket::reserved(id, pool.request(&options), dir.join("logs"));
        // The local slot lock stays held while a leased AWS slot executes.
        let mut held = None;
        let placement = match remote::matching(lease.remote.as_ref(), worker.leases_aws())? {
            None => Placement::Local {
                slot,
                worktree: manifest.worktree,
            },
            Some(remote) => {
                let egress = remote::grant(&lease, &job.network, options.timeout)?;
                let (leased, target) =
                    remote::placement(worker.leased_engine()?, &worker.platform, remote)?;
                held = Some(slot);
                Placement::Remote {
                    slot: leased,
                    worktree: manifest.worktree,
                    target,
                    egress: egress.map(Box::new),
                }
            }
        };
        let result = pool
            .execute_ticket(job, options, &ticket, &cancellation, placement)
            .await
            .map(|result| result.command);
        if result.as_ref().is_err_and(|error| error.is::<Unclosed>()) {
            unclosed.store(true, Ordering::Relaxed);
        }
        drop(held);
        let local = dir.clone();
        spawn_blocking(move || {
            spool::result(&local, &result)?;
            // A consumed ticket never executes again; its snapshot is spent.
            // The result is already recorded, so a failed cleanup must not
            // turn a finished job into a failure. The reaper removes the
            // whole entry later.
            if let Err(error) = spool::release_snapshot(&local) {
                crate::log_line!(
                    "buildpool: releasing the snapshot in {} failed: {error:#}",
                    local.display()
                );
            }
            Ok::<_, anyhow::Error>(result)
        })
        .await?
    };
    // Boxed, because the compiler limits how deeply futures may nest.
    let ended = hold.guard(&cancellation, Box::pin(run)).await.ok();
    if unclosed.load(Ordering::Relaxed) {
        // A completion would free the leased slot at once. The controller
        // frees it when the lease expires, which nothing renews any more.
        crate::log_line!(
            "buildpool: job {}: its engine session did not close, leaving its slot to the lease",
            lease.job_id
        );
        return Ok(());
    }
    // An attempt without a result still reports what it spent, such as the
    // wait for a leased engine that never started.
    let timing = match &ended {
        Some(Ok(result)) => Some(&result.timing),
        Some(Err(error)) => timing_of(error),
        None => None,
    }
    .cloned()
    .unwrap_or_default();
    // An execution that failed by itself carries its outcome, also if the agent
    // had to stop just after that. Any other error may only follow from the
    // submitter's private files being gone.
    let settled = ended.as_ref().is_some_and(|ended| match ended {
        Ok(_) => true,
        Err(error) => outcome_of(error).is_some_and(|outcome| outcome != Outcome::Cancelled),
    });
    // A command that finished before the job had to stop keeps its result. The
    // controller refuses it if the lease is gone.
    let stopped = cancellation.is_cancelled();
    let result = ended.filter(|ended| ended.is_ok() || !stopped);
    let staged = result.is_some();
    // A job that had to stop says nothing about its engine, and is gone here.
    let engine = result
        .as_ref()
        .and_then(|result| engine_fault_of(result.as_ref().err()?));
    // A detached or keyed job outlives its submitter. One that expired before
    // it had its number failed, and a cancelled job would keep its key.
    let cut = if settled {
        None
    } else if spool::alive(&dir) {
        stopped.then_some(Cut::Stopped)
    } else {
        (attended && spool::abandoned(&dir)).then_some(Cut::Abandoned)
    };
    let result = result.and_then(Result::ok);
    let completion = Completion {
        lease: lease.clone(),
        exit_code: result.as_ref().map(|result| result.exit_code),
        timing,
        engine,
        cut,
    };
    if hold.complete(&completion, stopping).await? && staged {
        receipt(&dir, completion.exit_code)?;
    }
    Ok(())
}

/// Record the receipt for a submitter that is still waiting for it. A
/// foreground submitter that saw the job end by itself has removed its spool;
/// the job is terminal and nobody is left to read the receipt, so a spool that
/// vanished is not this slot's failure.
fn receipt(dir: &Path, exit: Option<u8>) -> Result<()> {
    if !spool::alive(dir) {
        return Ok(());
    }
    match spool::acknowledge(dir, exit) {
        Err(error) if spool::alive(dir) => Err(error),
        _ => Ok(()),
    }
}
