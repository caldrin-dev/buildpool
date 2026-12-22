use crate::aws::{Aws, InstanceState, Tunnel};
use crate::dagger::{self, Session, SourceSettings};
use crate::egress::{self, Egress};
use crate::ended::ended;
use crate::fleet::{self, Inventory, Target};
use crate::queue::{Request, Ticket, milliseconds, now_ms};
use crate::slots::{Slot, Slots};
use crate::source_files::SourceFiles;
use crate::storage::{self, Storage, Transfer};
use crate::{
    Attempt, AwsConfig, Config, ContainerSource, Job, JobResult, Market, Network, Outcome,
    RunOptions, Stats, Timing, Worker, controller, history,
};
use anyhow::{Context, Result, bail, ensure};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{
    sync::OnceCell,
    time::{Instant, sleep, timeout},
};
use tokio_util::sync::CancellationToken;

mod admission;
mod readiness;
mod remote;
mod start;
mod tart;

pub struct Pool {
    readiness: Option<readiness::Readiness>,
    config: Config,
    egress: Option<Egress>,
    /// A pull agent's pinned trust for the egress of leased AWS slots.
    leased_egress: Option<egress::Pinned>,
    slots: Slots,
    source_files: Option<SourceFiles>,
    storage: Option<Storage>,
    dagger: PathBuf,
    aws: OnceCell<Aws>,
    tart: tart::Host,
    /// How long a leased engine may take to start.
    start: start::Start,
}

/// One controller observation of managed AWS capacity.
pub struct Reconciliation {
    /// Managed workers ready to probe.
    pub workers: Vec<Worker>,
    /// Why some configured capacity was held back, such as an unreadable
    /// interruption queue. The rest of the inventory was still reconciled.
    pub problems: Vec<String>,
}

struct Connected {
    session: Option<Session>,
    _tunnel: Option<Tunnel>,
    slot: Slot,
    target: Option<Target>,
    connection_ms: u64,
    dagger_session_ms: Option<u64>,
    network_checks_ms: Option<u64>,
}

pub(crate) enum Placement<'a> {
    Scheduled(Option<Transfer<'a>>),
    Local {
        slot: Slot,
        worktree: PathBuf,
    },
    /// An AWS slot the controller leased to this pull agent. The slot's
    /// worker carries the validated engine endpoint.
    Remote {
        slot: Slot,
        worktree: PathBuf,
        target: Target,
        /// The controller's egress authorization, checked against the job
        /// before the session opens. Boxed to keep the common variants small.
        egress: Option<Box<crate::controller::pull::EgressGrant>>,
    },
}

impl Pool {
    pub fn new(config: Config, state: &Path, dagger: PathBuf) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            config,
            readiness: None,
            egress: None,
            leased_egress: None,
            slots: Slots::open(state)?,
            source_files: None,
            storage: None,
            dagger,
            aws: OnceCell::new(),
            tart: tart::Host::default(),
            start: start::Start::default(),
        })
    }

    /// Point Tart work at a test home and binary instead of the host's.
    /// Dial `address` wherever a lease names an engine.
    #[cfg(test)]
    pub(crate) fn dial_leased_engines(&mut self, address: String) {
        self.start.dial = Some(address);
    }

    #[cfg(test)]
    pub(crate) fn with_tart(mut self, home: PathBuf, binary: PathBuf) -> Self {
        self.tart = tart::Host::new(home, binary);
        self
    }

    /// Load worker settings and the optional egress signer from a config file.
    pub fn from_config_file(path: &Path, state: &Path, dagger: PathBuf) -> Result<Self> {
        let contents =
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        let config = Config::parse_file(&contents)
            .with_context(|| format!("validating {}", path.display()))?;
        let mut pool = Self::new(config.pool, state, dagger)?;
        pool.egress = config.egress.map(Egress::load).transpose()?;
        pool.leased_egress = config
            .leased_egress
            .as_ref()
            .map(egress::Pinned::load)
            .transpose()?;
        Ok(pool)
    }

    pub(crate) fn managed(
        contents: &str,
        database: controller::Database,
        dagger: PathBuf,
        workspace_root: &Path,
    ) -> Result<Self> {
        let config = Config::parse_file(contents)?;
        ensure!(
            !config.pool.workers.iter().any(Worker::leases_aws),
            "tailscale:// workers belong in a pull agent config, not a controller config"
        );
        let egress = config.egress.map(Egress::load).transpose()?;
        let storage = config.storage.map(Storage::new).transpose()?;
        ensure!(
            storage.is_none() || egress.is_some(),
            "controller storage requires an egress signing key"
        );
        if let Some(signer) = &egress {
            signer.ensure_key_outside(workspace_root)?;
        }
        let source_files = if config.source_file_cache {
            match SourceFiles::new(workspace_root) {
                Ok(cache) => Some(cache),
                Err(error) => {
                    eprintln!("buildpool: source file cache unavailable: {error:#}");
                    None
                }
            }
        } else {
            None
        };
        Ok(Self {
            readiness: readiness::Readiness::load(&config.pool, workspace_root)?,
            config: config.pool,
            egress,
            leased_egress: None,
            slots: Slots::Sqlite(database),
            source_files,
            storage,
            dagger,
            aws: OnceCell::new(),
            tart: tart::Host::default(),
            start: start::Start::default(),
        })
    }

    pub(crate) fn aws_config(&self) -> Option<&AwsConfig> {
        self.config.aws.as_ref()
    }

    pub fn workers(&self) -> &[Worker] {
        &self.config.workers
    }

    /// The controller's egress signer, when one is configured.
    pub(crate) fn egress(&self) -> Option<&Egress> {
        self.egress.as_ref()
    }

    pub(crate) fn fleet_group_name(&self, fleet: &str) -> Option<&str> {
        self.config
            .aws
            .as_ref()?
            .fleets
            .iter()
            .find(|entry| entry.name == fleet)
            .map(|entry| entry.group.as_str())
    }

    pub(crate) fn fleet_capacity_limit(&self, fleet: &str) -> Option<u32> {
        self.config
            .aws
            .as_ref()?
            .fleets
            .iter()
            .find(|entry| entry.name == fleet)
            .map(|entry| u32::from(entry.max_instances.get()))
    }

    pub(crate) async fn fleet_group(
        &self,
        fleet: &str,
    ) -> Result<Option<(String, crate::aws::Group)>> {
        let (Some(config), Some(group)) = (&self.config.aws, self.fleet_group_name(fleet)) else {
            return Ok(None);
        };
        Ok(Some((
            group.to_owned(),
            self.aws(config).await.group(group).await?,
        )))
    }

    pub(crate) async fn knows_worker(&self, name: &str) -> Result<bool> {
        if self.workers().iter().any(|worker| worker.name == name) {
            return Ok(true);
        }
        let (Some(config), Some(instance_id)) = (&self.config.aws, name.strip_prefix("ec2-"))
        else {
            return Ok(false);
        };
        if config
            .instances
            .iter()
            .any(|instance| instance.instance_id == instance_id)
        {
            return Ok(true);
        }
        if config.fleets.is_empty() {
            return Ok(false);
        }
        fleet::contains_member(config, self.aws(config).await, instance_id).await
    }

    async fn aws(&self, config: &AwsConfig) -> &Aws {
        self.aws.get_or_init(|| Aws::connect(config)).await
    }

    /// Take one controller observation and apply any needed capacity changes.
    /// Run periodically for idle release even when no jobs are being submitted.
    pub async fn reconcile(&self) -> Result<Reconciliation> {
        let inventory = self.cloud_candidates().await?;
        self.fence_departed()?;
        Ok(Reconciliation {
            workers: inventory
                .candidates
                .into_iter()
                .map(|candidate| candidate.worker)
                .collect(),
            problems: inventory.problems,
        })
    }

    async fn cloud_candidates(&self) -> Result<Inventory> {
        let Some(config) = &self.config.aws else {
            return Ok(Inventory::default());
        };
        fleet::refresh(config, self.aws(config).await, &self.slots).await
    }

    pub fn history(&self, since: Duration) -> Result<Vec<Attempt>> {
        let since_ms = now_ms().saturating_sub(milliseconds(since));
        match &self.slots {
            Slots::Files(dir) => history::attempts(dir, since_ms),
            Slots::Sqlite(database) => database.history(since_ms),
        }
    }

    pub fn stats(&self, since: Duration) -> Result<Stats> {
        Ok(Stats::from_attempts(&self.history(since)?))
    }

    pub(crate) fn prepare(&self, job: &mut Job, options: &RunOptions) -> Result<()> {
        self.prepare_for(job, options, false)
    }

    /// `leased`: a pull agent will run the job on an AWS slot its controller
    /// leases, with egress credentials that controller signs.
    pub(crate) fn prepare_for(
        &self,
        job: &mut Job,
        options: &RunOptions,
        leased: bool,
    ) -> Result<()> {
        ensure!(
            !job.argv.is_empty() && !job.argv[0].is_empty(),
            "a command is required"
        );
        match &mut job.container {
            ContainerSource::Image(image) => {
                ensure!(!image.is_empty(), "a container image is required")
            }
            ContainerSource::DockerContext(path) => {
                *path = path
                    .canonicalize()
                    .context("resolving Docker build context")?;
                ensure!(
                    path.join("Dockerfile").is_file(),
                    "no Dockerfile in {}",
                    path.display()
                );
            }
        }
        ensure!(
            !options.timeout.is_zero(),
            "the job timeout must be positive"
        );
        job.network.validate()?;
        if self.request(options).platform == "darwin/arm64" {
            tart::validate(job, &self.config)?;
        }
        ensure!(
            matches!(job.container, ContainerSource::DockerContext(_))
                || job.network.build == Network::None {},
            "a job with an image has no build step, so its build network must be none"
        );
        let allows_hosts =
            job.network.run != Network::None {} || job.network.build != Network::None {};
        // A pull agent leasing AWS slots receives each job's credentials from
        // its controller and checks them against its pinned public key.
        if leased {
            ensure!(
                self.leased_egress.is_some() || !allows_hosts,
                "a pull agent leasing AWS slots needs [leased_egress] public_key, \
                 the controller's egress public key, for jobs that allow hosts"
            );
        } else {
            ensure!(
                self.egress.is_some() || !allows_hosts,
                "Buildpool requires an egress signing key for jobs that allow hosts"
            );
        }
        ensure!(
            !job.env
                .keys()
                .any(|name| name.to_ascii_lowercase().ends_with("_proxy")),
            "proxy environment variables are managed by Buildpool"
        );
        ensure!(
            !job.env.contains_key("BUILDPOOL_CACHE_BUST"),
            "BUILDPOOL_CACHE_BUST is reserved"
        );
        job.source = job
            .source
            .canonicalize()
            .context("resolving source directory")?;
        ensure!(job.source.is_dir(), "source must be a directory");
        if let Some(signer) = &self.egress {
            signer.ensure_key_outside(&job.source)?;
            if let ContainerSource::DockerContext(path) = &job.container {
                signer.ensure_key_outside(path)?;
            }
        }
        dagger::validate_paths(job)
    }

    pub(crate) fn request(&self, options: &RunOptions) -> Request {
        Request {
            platform: options
                .platform
                .clone()
                .unwrap_or_else(|| self.config.default_platform.clone()),
            provider: options.provider,
            spot: options.spot_retries.is_some(),
            submitted_ms: now_ms(),
            pull: false,
        }
    }

    pub(crate) fn apply_queue_policy(&self, options: &mut RunOptions) {
        if options.spot_retries.is_some()
            && let Some(seconds) = self
                .config
                .aws
                .as_ref()
                .and_then(|aws| aws.spot_queue_seconds)
        {
            options.wait_for_slot = Duration::from_secs(u64::from(seconds.get()));
        }
    }

    pub(crate) fn storage_transfer<'a>(
        &'a self,
        source: &'a controller::StorageSource,
        output: Option<&'a controller::StorageOutput>,
        options: &RunOptions,
    ) -> Result<Transfer<'a>> {
        let storage = self
            .storage
            .as_ref()
            .context("controller storage is not configured")?;
        ensure!(
            options.timeout <= storage::MAX_TIMEOUT,
            "storage jobs can run for at most one hour"
        );
        let attempt_scoped_output = options.spot_retries.is_some();
        if attempt_scoped_output && let Some(output) = output {
            const MAX_SUFFIX: usize = ".job-9223372036854775807.attempt-256".len();
            ensure!(
                output.key.len() <= 1024 - MAX_SUFFIX,
                "storage output key is too long for a Spot attempt suffix"
            );
        }
        let platform = options
            .platform
            .as_deref()
            .unwrap_or(&self.config.default_platform);
        ensure!(
            matches!(platform, "linux/amd64" | "linux/arm64"),
            "storage jobs require a Linux AMD64 or ARM64 worker"
        );
        storage.validate(source, output)?;
        Ok(Transfer {
            storage,
            source,
            output,
            attempt_scoped_output,
        })
    }

    pub async fn run(&self, mut job: Job, mut options: RunOptions) -> Result<JobResult> {
        self.apply_queue_policy(&mut options);
        self.prepare(&mut job, &options)?;
        let Slots::Files(dir) = &self.slots else {
            bail!("use the controller to submit a managed job")
        };
        let ticket = Ticket::new(dir, self.request(&options))?;
        self.run_ticket(job, options, &ticket, &CancellationToken::new(), None)
            .await
            .map(|result| result.command)
    }

    pub(crate) async fn run_ticket(
        &self,
        job: Job,
        options: RunOptions,
        ticket: &Ticket,
        cancel: &CancellationToken,
        transfer: Option<Transfer<'_>>,
    ) -> Result<controller::StorageResult> {
        self.execute_ticket(job, options, ticket, cancel, Placement::Scheduled(transfer))
            .await
    }

    pub(crate) fn reserve_local(&self, worker: &Worker, number: u16) -> Result<Option<Slot>> {
        ensure!(
            matches!(&self.slots, Slots::Files(_)),
            "a pull worker needs file slots"
        );
        let slot = self.slots.try_acquire_number(worker, number)?;
        // A supervisor left by a previous agent may still be stopping its
        // guest. Lease nothing until it releases the Tart slot. A lock that
        // cannot be read counts as held, so the agent keeps serving.
        if slot.is_some() && worker.platform == "darwin/arm64" {
            match self.tart.slot_hold(worker, number) {
                Ok(tart::Hold::Free) => {}
                Ok(tart::Hold::Held { .. }) => return Ok(None),
                Err(error) => {
                    eprintln!("buildpool: treating Tart slot {number} as held: {error:#}");
                    return Ok(None);
                }
            }
        }
        Ok(slot)
    }

    pub(crate) async fn execute_ticket(
        &self,
        job: Job,
        options: RunOptions,
        ticket: &Ticket,
        cancel: &CancellationToken,
        placement: Placement<'_>,
    ) -> Result<controller::StorageResult> {
        let (transfer, mut reserved, worktree, mut leased_target, granted) = match placement {
            Placement::Scheduled(transfer) => (transfer, None, None, None, None),
            Placement::Local { slot, worktree } => {
                ensure!(options.spot_retries.is_none(), "reserved work cannot retry");
                (None, Some(slot), Some(worktree), None, None)
            }
            Placement::Remote {
                slot,
                worktree,
                target,
                egress,
            } => {
                ensure!(options.spot_retries.is_none(), "reserved work cannot retry");
                (
                    None,
                    Some(slot),
                    Some(worktree),
                    Some(target),
                    egress.map(|grant| *grant),
                )
            }
        };
        // Only a local VM keeps state across sessions. A leased AWS engine gets
        // a fresh Dagger session, as controller-run AWS jobs do.
        let local_engine = worktree.is_some() && leased_target.is_none();
        let internal_paths = match &self.slots {
            Slots::Files(_) => Vec::new(),
            Slots::Sqlite(database) => database.internal_paths(),
        };

        let submitted = Instant::now();
        let limit = u16::from(options.spot_retries.unwrap_or_default()) + 1;
        for number in 1..=limit {
            let started = Instant::now();
            let prior_queue_ms = if number == 1 && ticket.is_managed() {
                now_ms().saturating_sub(ticket.request.submitted_ms)
            } else {
                0
            };
            let span = (started, prior_queue_ms);
            let mut report = Attempt {
                job: ticket.id.clone(),
                attempt: number,
                submitted_ms: ticket.request.submitted_ms,
                finished_ms: 0,
                platform: ticket.request.platform.clone(),
                worker: None,
                provider: None,
                market: None,
                outcome: Outcome::InfrastructureError,
                timing: Timing {
                    forced_execution: job.fresh,
                    ..Timing::default()
                },
            };
            if let Err(error) = ticket.waiting() {
                report.outcome = if cancel.is_cancelled() {
                    Outcome::Cancelled
                } else {
                    Outcome::InfrastructureError
                };
                report.timing.queue_ms = prior_queue_ms;
                return Err(self.fail(ticket, report, span, error));
            }
            let wait = options.wait_for_slot.saturating_sub(Duration::from_millis(
                prior_queue_ms.saturating_sub(ticket.paused_queue_ms),
            ));
            let expired = wait.is_zero() && !options.wait_for_slot.is_zero();
            // A reserved slot is already held: failing to reach its engine is
            // a broken worker, not a wait for capacity.
            let held = reserved.is_some() && !expired;
            let connection = if expired {
                Err(anyhow::anyhow!("job exceeded its queue deadline"))
            } else {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => Err(anyhow::anyhow!("job cancelled while waiting for a slot")),
                    outcome = async {
                        if let Some(slot) = reserved.take() {
                            self.connect(slot, leased_target.take(), &job, &ticket.id, number, (options.timeout, false, granted.as_ref())).await
                        } else {
                            self.acquire(&job, ticket, number, wait, options.timeout, transfer.is_some()).await
                        }
                    } => outcome,
                }
            };
            report.timing.queue_ms = prior_queue_ms.saturating_add(milliseconds(started.elapsed()));
            let Connected {
                session,
                _tunnel,
                slot,
                target,
                connection_ms,
                dagger_session_ms,
                network_checks_ms,
            } = match connection {
                Ok(connection) => connection,
                Err(error) => {
                    report.outcome = if cancel.is_cancelled() {
                        Outcome::Cancelled
                    } else if held {
                        Outcome::InfrastructureError
                    } else {
                        Outcome::QueueDeadline
                    };
                    // Connecting is all a held slot did until now.
                    if held {
                        report.timing.connection_ms = Some(milliseconds(started.elapsed()));
                    }
                    return Err(self.fail(ticket, report, span, error));
                }
            };
            report.worker = Some(slot.worker.name.clone());
            report.provider = Some(slot.worker.provider);
            report.market = target.as_ref().map(|target| target.market);
            report.timing.connection_ms = Some(connection_ms);
            report.timing.dagger_session_ms = dagger_session_ms;
            report.timing.network_checks_ms = network_checks_ms;
            report.timing.aws_start_to_ready_ms = target
                .as_ref()
                .and_then(|target| target.capacity_requested_ms)
                .filter(|time| *time >= ticket.request.submitted_ms)
                .map(|time| now_ms().saturating_sub(time));
            let mirror_worker = target
                .as_ref()
                .and_then(|target| target.slot_resources)
                .map(|_| format!("{}-slot-{}", slot.worker.name, slot.number));

            // On a worker crash or unconfirmed shutdown, the next poll must
            // fail closed until local cleanup has been verified. A macOS slot
            // needs no marker: its Tart slot lock stays held until the guest
            // stops, and the slot's next supervisor deletes a leftover clone.
            let quarantine = if local_engine && session.is_some() {
                let path = self.slots.quarantine_path(&slot.worker, slot.number)?;
                std::fs::File::create_new(&path)?.sync_all()?;
                Some(path)
            } else {
                None
            };
            let execution = match (ticket.leased(&slot.worker.name, slot.number), &session) {
                (Ok(()), None) => {
                    let settings = SourceSettings {
                        logs: ticket.log_target(number),
                        worktree: worktree.as_deref().unwrap_or(&job.source),
                        internal_paths: &internal_paths,
                        scoped_caches: &self.config.source_scoped_caches,
                        files: None,
                        mirror_worker: &slot.worker.name,
                        transfer: None,
                    };
                    let run = tart::execute(
                        &self.tart,
                        &job,
                        &slot,
                        &settings,
                        &mut report.timing,
                        cancel,
                        options.timeout,
                    )
                    .await;
                    Some(run)
                }
                (Ok(()), Some(session)) => tokio::select! {
                    biased;
                    _ = cancel.cancelled() => None,
                    outcome = timeout(
                        options.timeout,
                        async {
                            let access = if let Some(transfer) = &transfer {
                                let signer = self.egress.as_ref().context("storage egress signer missing")?;
                                Some(transfer.authorize(signer, &ticket.id, number, options.timeout)?)
                            } else {
                                None
                            };
                            session.execute(
                                &job,
                                &slot.worker,
                                slot.number,
                                &mut report.timing,
                                SourceSettings {
                                    logs: ticket.log_target(number),
                                    worktree: worktree.as_deref().unwrap_or(&job.source),
                                    internal_paths: &internal_paths,
                                    scoped_caches: &self.config.source_scoped_caches,
                                    files: self.source_files.as_ref(),
                                    mirror_worker: mirror_worker.as_deref().unwrap_or(&slot.worker.name),
                                    transfer: access.as_ref(),
                                },
                            ).await
                        },
                    ) => Some(outcome),
                },
                (Err(error), _) => Some(Ok(Err(error))),
            };
            if let Some(session) = session {
                let stopped = timeout(Duration::from_secs(5), session.shutdown()).await;
                if let Some(path) = quarantine {
                    stopped.context("worker cleanup timed out")??;
                    std::fs::remove_file(path)?;
                }
            }
            drop(_tunnel);
            // A command result remains authoritative even if the worker
            // disappears just after returning it. Only a missing result can retry.
            if cancel.is_cancelled() || execution.is_none() {
                report.outcome = Outcome::Cancelled;
                let error = anyhow::anyhow!("job cancelled");
                return Err(self.fail(ticket, report, span, error));
            }
            match execution.expect("no execution result is only possible on cancellation") {
                Ok(Ok(mut result)) => {
                    report.outcome = if result.exit_code == 0 {
                        Outcome::Passed
                    } else {
                        Outcome::ExitNonzero
                    };
                    report.timing.total_ms =
                        prior_queue_ms.saturating_add(milliseconds(started.elapsed()));
                    result.wall_ms = if ticket.is_managed() {
                        now_ms().saturating_sub(ticket.request.submitted_ms)
                    } else {
                        milliseconds(submitted.elapsed())
                    };
                    result.attempts = number;
                    result.timing = report.timing.clone();
                    self.record(ticket, report, span);
                    let storage_output_key = transfer
                        .as_ref()
                        .filter(|_| result.exit_code == 0)
                        .and_then(|transfer| transfer.output_key(&ticket.id, number));
                    return Ok(controller::StorageResult {
                        command: result,
                        storage_output_key,
                    });
                }
                Err(error) => {
                    report.outcome = Outcome::Timeout;
                    return Err(self.fail(ticket, report, span, error.into()))
                        .context("job exceeded its execution deadline");
                }
                Ok(Err(error)) => {
                    let lost = if let Some(target) = &target
                        && target.market == Market::Spot
                        && !error.is::<dagger::OutputExportFailed>()
                    {
                        tokio::select! {
                            biased;
                            _ = cancel.cancelled() => {
                                report.outcome = Outcome::Cancelled;
                                let error = anyhow::anyhow!("job cancelled");
                                return Err(self.fail(ticket, report, span, error));
                            }
                            lost = self.confirm_worker_loss(target, &slot.worker.name) => lost,
                        }
                    } else {
                        false
                    };
                    if lost {
                        report.outcome = Outcome::Interrupted;
                    }
                    let error = self.fail(ticket, report, span, error);
                    if lost {
                        // A stale inventory can still list a reclaimed instance.
                        self.slots.mark_draining(&slot.worker.name)?;
                        if number < limit {
                            continue;
                        }
                    }
                    return Err(error);
                }
            }
        }
        unreachable!("every attempt either returns or has another attempt available")
    }

    async fn confirm_worker_loss(&self, target: &Target, worker: &str) -> bool {
        let Some(config) = &self.config.aws else {
            return false;
        };
        let aws = self.aws(config).await;
        // Dagger can disconnect before the new EC2 state is visible.
        timeout(Duration::from_secs(15), async {
            loop {
                match aws.state(&target.id).await {
                    Ok(InstanceState::Gone | InstanceState::Stopped) => return true,
                    Ok(state)
                        if state == InstanceState::Stopping
                            || self.slots.worker_flags(worker).is_ok_and(|flags| flags.0) =>
                    {
                        sleep(Duration::from_secs(1)).await;
                    }
                    _ => return false,
                }
            }
        })
        .await
        .unwrap_or(false)
    }

    /// Record a failed attempt and tag its error with how the attempt ended.
    fn fail(
        &self,
        ticket: &Ticket,
        attempt: Attempt,
        (start, queued_ms): (Instant, u64),
        error: anyhow::Error,
    ) -> anyhow::Error {
        let outcome = attempt.outcome;
        let timing = self.record(ticket, attempt, (start, queued_ms));
        ended(error, outcome, timing)
    }

    fn record(
        &self,
        ticket: &Ticket,
        mut attempt: Attempt,
        (start, queued_ms): (Instant, u64),
    ) -> Timing {
        attempt.finished_ms = now_ms();
        attempt.timing.total_ms = queued_ms.saturating_add(milliseconds(start.elapsed()));
        if let Err(error) = ticket.record(&attempt) {
            eprintln!("buildpool: could not record job timing: {error:#}");
        }
        attempt.timing
    }
}

#[cfg(test)]
mod tests;
