use anyhow::{Context, Result, bail, ensure};
use buildpool::{
    Config, ContainerSource, Job, Network, Networks, Output, Pool, Provider, RunOptions,
    controller::{self, Client, ControllerCapacity, ControllerConfig, ServeOptions, Submission},
};
use clap::{Args, Parser, Subcommand, ValueEnum};
use std::{
    collections::BTreeMap,
    io::{self, Read},
    net::SocketAddr,
    num::{NonZeroU32, NonZeroUsize},
    path::{PathBuf, absolute},
    process::ExitCode,
    time::Duration,
};

mod ci;
mod logs;
mod output;
use output::{print_job_timings, print_json, print_result};
mod pull;
mod upgrade;

#[derive(Parser)]
#[command(
    name = "buildpool",
    version = env!("BUILDPOOL_VERSION"),
    about = "Run commands on the first available compatible worker"
)]
struct Cli {
    #[arg(
        long,
        global = true,
        env = "BUILDPOOL_CONFIG",
        default_value = "buildpool.toml"
    )]
    config: PathBuf,
    #[arg(long, global = true, env = "BUILDPOOL_STATE_DIR")]
    state_dir: Option<PathBuf>,
    #[arg(
        long,
        global = true,
        env = "BUILDPOOL_DAGGER",
        default_value = "dagger"
    )]
    dagger: PathBuf,
    #[arg(long, global = true, env = "BUILDPOOL_SERVER")]
    server: Option<String>,
    #[command(subcommand)]
    command: Action,
}

#[derive(Subcommand)]
enum Action {
    /// Inspect or control a CI run through the private CI endpoint.
    #[command(subcommand)]
    Ci(ci::Command),
    /// Read persisted output or follow a running job.
    Logs(logs::Local),
    /// Poll the private controller from one dedicated local VM slot.
    Worker {
        /// One-based physical slot number.
        #[arg(long)]
        slot: u16,
    },
    /// Run the persistent HTTP controller.
    Serve {
        #[arg(long, default_value = "127.0.0.1:7347")]
        listen: SocketAddr,
        #[arg(long)]
        database: Option<PathBuf>,
        #[arg(long)]
        workspace_root: PathBuf,
        #[arg(long, default_value = "64")]
        max_in_flight: NonZeroUsize,
        /// If the file exists, require its persisted pause before serving.
        #[arg(long)]
        startup_pause_file: Option<PathBuf>,
        /// JSON policy for the separate loopback pull listener (credential hashes only).
        #[arg(long)]
        pull_policy: Option<PathBuf>,
    },
    /// Inspect or control jobs on the HTTP controller.
    Jobs {
        #[command(subcommand)]
        action: Jobs,
    },
    /// Inspect or update the controller configuration.
    Config {
        #[command(subcommand)]
        action: ConfigAction,
    },
    /// Control the admission pause used during controller upgrades.
    Maintenance {
        #[command(subcommand)]
        action: MaintenanceAction,
    },
    /// Discover, approve, and track a verified Buildpool upgrade.
    Upgrade(upgrade::Options),
    /// List configured worker capacity.
    Workers,
    /// Maintain configured AWS capacity and release idle workers.
    Manage {
        #[arg(long)]
        once: bool,
        #[arg(long, default_value_t = 5)]
        interval_seconds: u64,
    },
    /// Read timing and interruption history from the submitting machine.
    Stats {
        #[arg(long, default_value_t = 86400)]
        since_seconds: u64,
        /// Emit the individual attempt records as JSON.
        #[arg(long)]
        attempts: bool,
    },
    /// Run a command in a container with the source tree mounted at /workspace.
    Run(Box<RunArgs>),
}

#[derive(Subcommand)]
enum MaintenanceAction {
    /// Show the deployed version, pause and outstanding work.
    Status,
    /// Block new job claims under this deployment generation.
    Pause { generation: NonZeroU32 },
    /// Reopen admission after a deployment or a deferred upgrade.
    Resume { generation: NonZeroU32 },
    /// Show an individual worker's leases, pause and provider activity.
    WorkerStatus { worker: String },
    /// Block new leases and idle lifecycle actions for a worker.
    WorkerPause {
        worker: String,
        generation: NonZeroU32,
    },
    /// Reopen an individual worker after verifying its readiness.
    WorkerResume {
        worker: String,
        generation: NonZeroU32,
    },
}

#[derive(Args)]
struct RunArgs {
    /// Queue through a private controller with source and results kept locally.
    #[arg(long, conflicts_with = "spot_retries")]
    pull: bool,
    #[arg(long, default_value = ".")]
    source: PathBuf,
    #[arg(
        long,
        required_unless_present = "docker_context",
        conflicts_with = "docker_context"
    )]
    image: Option<String>,
    /// Build the base environment from a Dockerfile on the worker.
    #[arg(long)]
    docker_context: Option<PathBuf>,
    #[arg(long)]
    platform: Option<String>,
    #[arg(long, value_enum)]
    provider: Option<ProviderArg>,
    #[arg(long, value_name = "NAME=VALUE")]
    env: Vec<String>,
    /// Allow this HTTPS host when running the command. Repeat for each host.
    #[arg(long, value_name = "HOST")]
    allow_host: Vec<String>,
    /// Allow this HTTPS host while building the Dockerfile.
    #[arg(long, value_name = "HOST", requires = "docker_context")]
    build_allow_host: Vec<String>,
    #[arg(long)]
    exclude: Vec<String>,
    /// Mount a writable cache scoped to this worktree and platform.
    #[arg(long, value_name = "NAME=/CONTAINER/PATH")]
    cache: Vec<String>,
    /// Export a regular file relative to the source directory on success.
    #[arg(long, requires = "out")]
    output: Option<PathBuf>,
    /// New local path for the exported file.
    #[arg(long, requires = "output")]
    out: Option<PathBuf>,
    /// Bypass the cached result for this command.
    #[arg(long)]
    fresh: bool,
    /// Allow a restartable command on Spot and limit its interruption retries.
    #[arg(long)]
    spot_retries: Option<u8>,
    /// Print a timing summary to stderr after the result.
    #[arg(long)]
    timings: bool,
    /// Submit via the controller and return the job ID immediately.
    #[arg(long)]
    detach: bool,
    #[arg(long, default_value_t = 180)]
    wait_seconds: u64,
    #[arg(long, default_value_t = 1800)]
    timeout_seconds: u64,
    /// Recover a previous identical submission using this controller request key.
    #[arg(long)]
    idempotency_key: Option<String>,
    #[arg(last = true, required = true, num_args = 1..)]
    argv: Vec<String>,
}

#[derive(Subcommand)]
enum Jobs {
    List {
        #[arg(long)]
        before: Option<i64>,
        #[arg(long, default_value_t = 100)]
        limit: u32,
    },
    Show {
        id: i64,
    },
    Watch {
        id: i64,
        #[arg(long)]
        timings: bool,
        /// Attach to a detached pull job submitted from this machine.
        #[arg(long)]
        pull: bool,
        /// Print one JSON object describing how the pull job ended, instead
        /// of its output. Only for `--pull`.
        #[arg(long, requires = "pull", conflicts_with = "timings")]
        json: bool,
    },
    Cancel {
        id: i64,
        /// Cancel a detached pull job submitted from this machine.
        #[arg(long)]
        pull: bool,
    },
    Attempts {
        id: i64,
    },
    /// Show where a job spent its time, including a job still in progress.
    Timings {
        id: i64,
        #[arg(long)]
        json: bool,
    },
}

#[derive(Subcommand)]
enum ConfigAction {
    Show,
    /// Show or set how many jobs the controller may schedule concurrently.
    MaxInFlight {
        limit: Option<NonZeroUsize>,
    },
    Apply {
        file: PathBuf,
        #[arg(long)]
        expect_version: Option<i64>,
    },
}

#[derive(Clone, Copy, ValueEnum)]
enum ProviderArg {
    Mac,
    Aws,
}

impl From<ProviderArg> for Provider {
    fn from(value: ProviderArg) -> Self {
        match value {
            ProviderArg::Mac => Self::Mac,
            ProviderArg::Aws => Self::Aws,
        }
    }
}

fn environment(values: Vec<String>) -> Result<BTreeMap<String, String>> {
    let mut env = BTreeMap::new();
    for pair in values {
        let (name, value) = pair.split_once('=').context("--env needs NAME=VALUE")?;
        let mut chars = name.bytes();
        ensure!(
            chars
                .next()
                .is_some_and(|byte| byte.is_ascii_alphabetic() || byte == b'_')
                && chars.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_'),
            "invalid environment variable name: {name:?}"
        );
        ensure!(
            env.insert(name.into(), value.into()).is_none(),
            "duplicate environment variable {name}"
        );
    }
    Ok(env)
}

fn cache_mounts(values: Vec<String>) -> Result<BTreeMap<String, PathBuf>> {
    let mut mounts = BTreeMap::new();
    for pair in values {
        let (name, path) = pair
            .split_once('=')
            .context("--cache needs NAME=/CONTAINER/PATH")?;
        ensure!(!name.is_empty(), "cache name is empty");
        ensure!(
            mounts.insert(name.into(), path.into()).is_none(),
            "duplicate cache {name}"
        );
    }
    Ok(mounts)
}

fn network(hosts: Vec<String>) -> Network {
    if hosts.is_empty() {
        Network::None {}
    } else {
        Network::Allow { hosts }
    }
}

fn startup_pause(path: &std::path::Path) -> Result<Option<controller::StartupPause>> {
    let metadata = match path.symlink_metadata() {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            let directory = path
                .parent()
                .filter(|parent| !parent.as_os_str().is_empty())
                .unwrap_or_else(|| std::path::Path::new("."));
            ensure!(directory.is_dir(), "startup pause directory is unavailable");
            return Ok(None);
        }
        Err(error) => return Err(error).context("inspecting startup pause file"),
    };
    ensure!(metadata.is_file(), "startup pause must be a regular file");
    let file = std::fs::File::open(path).context("opening startup pause file")?;
    let mut input = Vec::new();
    file.take(1025).read_to_end(&mut input)?;
    ensure!(input.len() <= 1024, "startup pause file is too large");
    Ok(Some(
        serde_json::from_slice(&input).context("reading startup pause file")?,
    ))
}

#[expect(
    clippy::disallowed_methods,
    reason = "the only way to a pool or controller, closed to unit tests"
)]
async fn run(cli: Cli) -> Result<u8> {
    if cfg!(test) {
        panic!(
            "unit tests cannot run a command: it could act on the developer's AWS account. Start \
             the binary with common::buildpool() in an integration test"
        );
    }
    let state = cli
        .state_dir
        .unwrap_or_else(|| cli.config.with_file_name(".buildpool-state"));
    let local = || Pool::from_config_file(&cli.config, &state, cli.dagger.clone());
    let remote = || {
        Client::new(
            cli.server
                .as_deref()
                .context("pass --server or set BUILDPOOL_SERVER")?,
            token()?,
        )
    };
    match cli.command {
        Action::Ci(command) => ci::run(command).await,
        Action::Logs(logs::Local {
            options,
            pull: true,
        }) => {
            let client = pull::submitter(cli.server.as_deref())?;
            let job = controller::agent::PullJob::open(&client, &state, options.id)?;
            return logs::run(&logs::Source::Pull(&client, job), options).await;
        }
        Action::Logs(logs::Local { options, .. }) => {
            return logs::run(&logs::Source::Controller(&remote()?), options).await;
        }
        Action::Worker { slot } => {
            controller::agent::serve(
                &pull::client(cli.server.as_deref(), "BUILDPOOL_WORKER_TOKEN")?,
                &local()?,
                &state,
                slot,
                pull::shutdown()?,
            )
            .await?;
            Ok(0)
        }
        Action::Serve {
            listen,
            database,
            workspace_root,
            max_in_flight,
            startup_pause_file,
            pull_policy,
        } => {
            let initial_config = match std::fs::read_to_string(&cli.config) {
                Ok(config) => config,
                Err(error) if error.kind() == io::ErrorKind::NotFound => String::new(),
                Err(error) => return Err(error).context("reading controller's initial config"),
            };
            let maintenance_token = match std::env::var("BUILDPOOL_MAINTENANCE_TOKEN") {
                Ok(token) => Some(token),
                Err(std::env::VarError::NotPresent) => None,
                Err(error) => return Err(error).context("reading BUILDPOOL_MAINTENANCE_TOKEN"),
            };
            let observer_token = match std::env::var("BUILDPOOL_OBSERVER_TOKEN") {
                Ok(token) => Some(token),
                Err(std::env::VarError::NotPresent) => None,
                Err(error) => return Err(error).context("reading BUILDPOOL_OBSERVER_TOKEN"),
            };
            let options = ServeOptions {
                address: listen,
                database: database.unwrap_or_else(|| state.join("controller.sqlite")),
                workspace_root,
                initial_config,
                dagger: cli.dagger,
                token: token()?,
                max_in_flight,
            };
            let pause = startup_pause_file
                .as_deref()
                .map(startup_pause)
                .transpose()?
                .flatten();
            let pull = pull_policy
                .map(|path| -> Result<controller::PullListener> {
                    serde_json::from_reader(std::fs::File::open(path)?)
                        .map_err(|_| anyhow::anyhow!("invalid pull policy"))
                })
                .transpose()?;
            controller::serve_with_pull(options, maintenance_token, pause, observer_token, pull)
                .await?;
            Ok(0)
        }
        Action::Jobs {
            action:
                Jobs::Watch {
                    id,
                    timings,
                    pull: true,
                    json,
                },
        } => {
            let client = pull::submitter(cli.server.as_deref())?;
            if json {
                pull::watch_json(&client, &state, id).await
            } else {
                pull::watch(&client, &state, id, timings).await
            }
        }
        Action::Jobs {
            action: Jobs::Cancel { id, pull: true },
        } => {
            pull::cancel(&pull::submitter(cli.server.as_deref())?, &state, id).await?;
            Ok(0)
        }
        Action::Jobs { action } => {
            let client = remote()?;
            match action {
                Jobs::List { before, limit } => print_json(&client.list(before, limit).await?)?,
                Jobs::Show { id } => print_json(&client.job(id).await?)?,
                Jobs::Cancel { id, .. } => print_json(&client.cancel(id).await?)?,
                Jobs::Attempts { id } => print_json(&client.attempts(id).await?)?,
                Jobs::Timings { id, json } => {
                    let report = client.timings(id).await?;
                    if json {
                        print_json(&report)?;
                    } else {
                        print_job_timings(&report);
                    }
                }
                Jobs::Watch { id, timings, .. } => {
                    return wait_for_job(&client, id, timings, false).await;
                }
            }
            Ok(0)
        }
        Action::Config { action } => {
            let client = remote()?;
            match action {
                ConfigAction::Show => print_json(&client.config().await?)?,
                ConfigAction::MaxInFlight { limit } => {
                    let capacity = match limit {
                        Some(max_in_flight) => {
                            client
                                .replace_capacity(&ControllerCapacity { max_in_flight })
                                .await?
                        }
                        None => client.capacity().await?,
                    };
                    print_json(&capacity)?;
                }
                ConfigAction::Apply {
                    file,
                    expect_version,
                } => {
                    let version = match expect_version {
                        Some(version) => version,
                        None => client.config().await?.version,
                    };
                    let toml = std::fs::read_to_string(&file)
                        .with_context(|| format!("reading {}", file.display()))?;
                    print_json(
                        &client
                            .replace_config(&ControllerConfig { version, toml })
                            .await?,
                    )?;
                }
            }
            Ok(0)
        }
        Action::Maintenance { action } => {
            let client = Client::new(
                cli.server
                    .as_deref()
                    .context("pass --server or set BUILDPOOL_SERVER")?,
                std::env::var("BUILDPOOL_MAINTENANCE_TOKEN")
                    .context("set BUILDPOOL_MAINTENANCE_TOKEN for controller maintenance")?,
            )?;
            match action {
                MaintenanceAction::Status => print_json(&client.maintenance().await?)?,
                MaintenanceAction::Pause { generation } => {
                    print_json(&client.pause(generation).await?)?
                }
                MaintenanceAction::Resume { generation } => {
                    print_json(&client.resume(generation).await?)?
                }
                MaintenanceAction::WorkerStatus { worker } => {
                    print_json(&client.worker_maintenance(&worker).await?)?
                }
                MaintenanceAction::WorkerPause { worker, generation } => {
                    print_json(&client.pause_worker(&worker, generation).await?)?
                }
                MaintenanceAction::WorkerResume { worker, generation } => {
                    print_json(&client.resume_worker(&worker, generation).await?)?
                }
            }
            Ok(0)
        }
        Action::Upgrade(options) => {
            upgrade::run(options).await?;
            Ok(0)
        }
        Action::Workers => {
            let config = if cli.server.is_some() {
                Config::parse(&remote()?.config().await?.toml)?
            } else {
                Config::load(&cli.config)?
            };
            for worker in &config.workers {
                println!(
                    "{}\t{}\t{}\t{}",
                    worker.name, worker.provider, worker.platform, worker.slots
                );
            }
            Ok(0)
        }
        Action::Manage {
            once,
            interval_seconds,
        } => {
            ensure!(
                cli.server.is_none(),
                "the controller manages AWS capacity when --server is set"
            );
            let pool = local()?;
            ensure!(
                interval_seconds > 0,
                "the reconciliation interval must be positive"
            );
            if once {
                let reconciliation = pool.reconcile().await?;
                println!(
                    "{} managed workers ready to probe",
                    reconciliation.workers.len()
                );
                ensure!(
                    reconciliation.problems.is_empty(),
                    "AWS reconciliation held back capacity: {}",
                    reconciliation.problems.join("; ")
                );
                return Ok(0);
            }
            let mut interval = tokio::time::interval(Duration::from_secs(interval_seconds));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let interrupt = tokio::signal::ctrl_c();
            tokio::pin!(interrupt);
            loop {
                tokio::select! {
                    signal = &mut interrupt => { signal?; return Ok(0); }
                    _ = interval.tick() => {
                        if let Err(error) = pool.reconcile().await {
                            eprintln!("buildpool: AWS reconciliation failed: {error:#}");
                        }
                    }
                }
            }
        }
        Action::Stats {
            since_seconds,
            attempts,
        } => {
            if cli.server.is_some() {
                ensure!(
                    !attempts,
                    "use jobs attempts JOB to read individual controller attempts"
                );
                print_json(&remote()?.stats(since_seconds).await?)?;
                return Ok(0);
            }
            let pool = local()?;
            let since = Duration::from_secs(since_seconds);
            if attempts {
                serde_json::to_writer_pretty(io::stdout().lock(), &pool.history(since)?)?;
            } else {
                serde_json::to_writer_pretty(io::stdout().lock(), &pool.stats(since)?)?;
            }
            println!();
            Ok(0)
        }
        Action::Run(args) => {
            let RunArgs {
                pull,
                source,
                image,
                docker_context,
                platform,
                provider,
                env,
                allow_host,
                build_allow_host,
                exclude,
                cache,
                output,
                out,
                fresh,
                spot_retries,
                timings,
                detach,
                wait_seconds,
                timeout_seconds,
                idempotency_key,
                argv,
            } = *args;
            let output = output
                .zip(out)
                .map(|(path, destination)| Output { path, destination });
            let mut job = Job {
                source,
                container: match (image, docker_context) {
                    (Some(image), None) => ContainerSource::Image(image),
                    (None, Some(path)) => ContainerSource::DockerContext(path),
                    _ => unreachable!("clap enforces exactly one container source"),
                },
                argv,
                env: environment(env)?,
                exclude,
                caches: cache_mounts(cache)?,
                output,
                fresh,
                network: Networks {
                    run: network(allow_host),
                    build: network(build_allow_host),
                },
            };
            let options = RunOptions {
                platform,
                provider: provider.map(Into::into),
                wait_for_slot: Duration::from_secs(wait_seconds),
                timeout: Duration::from_secs(timeout_seconds),
                spot_retries,
            };
            if pull {
                let how = pull::Run {
                    detach,
                    key: idempotency_key,
                    timings,
                    state: &state,
                };
                let client = pull::submitter(cli.server.as_deref())?;
                return pull::run(&client, &local()?, Submission { job, options }, how).await;
            }
            if cli.server.is_some() {
                job.source = absolute(&job.source)?;
                if let ContainerSource::DockerContext(path) = &mut job.container {
                    *path = absolute(&*path)?;
                }
                if let Some(output) = &mut job.output {
                    output.destination = absolute(&output.destination)?;
                }
                let client = remote()?;
                let submission = Submission { job, options };
                let submitted = if let Some(key) = idempotency_key {
                    reconnect(|| client.submit_with_key(&submission, &key)).await?
                } else if reconnect(|| client.supports_submission_replay()).await? {
                    let key = new_submission_key()?;
                    reconnect(|| client.submit_with_key(&submission, &key)).await?
                } else {
                    client.submit(&submission).await?
                };
                if detach {
                    println!("{}", submitted.id);
                    return Ok(0);
                }
                return wait_for_job(&client, submitted.id, timings, true).await;
            }
            ensure!(!detach, "--detach requires a controller URL");
            ensure!(
                idempotency_key.is_none(),
                "--idempotency-key requires a controller URL"
            );
            let pool = local()?;
            let result = tokio::select! {
                result = pool.run(job, options) => result?,
                signal = tokio::signal::ctrl_c() => {
                    signal.context("waiting for interrupt")?;
                    return Ok(130);
                }
            };
            print_result(result, timings)
        }
    }
}

fn token() -> Result<String> {
    std::env::var("BUILDPOOL_API_TOKEN").context("set BUILDPOOL_API_TOKEN for the HTTP controller")
}

fn new_submission_key() -> Result<String> {
    let mut random = [0_u8; 16];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut random)?;
    Ok(random.iter().map(|byte| format!("{byte:02x}")).collect())
}

async fn reconnect<T, F, Fut>(mut request: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let delay = Duration::from_millis(250);
    loop {
        match tokio::time::timeout_at(deadline, request()).await {
            Ok(Err(error))
                if Client::reconnectable(&error)
                    && tokio::time::Instant::now() + delay < deadline =>
            {
                tokio::time::sleep(delay).await
            }
            Ok(result) => return result,
            Err(error) => return Err(error).context("waiting for Buildpool controller"),
        }
    }
}

async fn wait_for_job(
    client: &Client,
    id: i64,
    timings: bool,
    cancel_on_interrupt: bool,
) -> Result<u8> {
    let result = async {
        let mut previous = String::new();
        loop {
            let view = reconnect(|| client.job(id)).await?;
            if previous != view.status {
                eprintln!("buildpool: job {id} {}", view.status);
                previous = view.status.clone();
            }
            if view.is_terminal() {
                return match view.status.as_str() {
                    "cancelled" => Ok(130),
                    "interrupted" => bail!("job {id} was interrupted"),
                    "failed" if view.error.is_some() => {
                        bail!("job {id}: {}", view.error.unwrap_or_default())
                    }
                    _ => print_result(reconnect(|| client.result(id)).await?, timings),
                };
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    };
    tokio::select! {
        result = result => result,
        signal = tokio::signal::ctrl_c() => {
            signal.context("waiting for interrupt")?;
            if cancel_on_interrupt { reconnect(|| client.cancel(id)).await?; }
            Ok(130)
        }
    }
}

fn main() -> ExitCode {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        // The controller drives engine and AWS futures on a blocking thread, which gets 2 MiB by
        // default; this matches the main thread that drives them everywhere else.
        .thread_stack_size(8 * 1024 * 1024)
        .build()
        .context("starting the async runtime");
    match runtime.and_then(|runtime| runtime.block_on(run(Cli::parse()))) {
        Ok(code) => ExitCode::from(code),
        Err(error) => {
            eprintln!("buildpool: {error:#}");
            ExitCode::from(125)
        }
    }
}

#[cfg(test)]
mod tests;
