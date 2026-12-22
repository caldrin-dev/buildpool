mod cloud;
mod cost;
mod mac;
mod metrics;
#[cfg(test)]
mod tests;

use self::{
    cloud::Cloud,
    cost::Usage,
    mac::Mac,
    metrics::{MetricView, Samples, Series},
};
use crate::{Config, Market, Provider, controller::Database, queue::now_ms};
use anyhow::{Context, Result, ensure};
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    process::Stdio,
    sync::RwLock,
    time::Duration,
};
use tokio::{
    io::AsyncReadExt,
    process::Command,
    time::{self, MissedTickBehavior},
};
use tokio_util::sync::CancellationToken;

const POLL: Duration = Duration::from_secs(30);
const MAX_GAP_MS: i64 = 120_000;
const SAMPLE_HISTORY_MS: i64 = 24 * 60 * 60 * 1_000;
const COST_KEY: &str = "observer.cost.v1";

#[derive(Clone, Serialize)]
pub(crate) struct ProviderWorker {
    pub(crate) worker: String,
    pub(crate) physical_id: Option<String>,
    pub(crate) provider: Provider,
    pub(crate) platform: String,
    pub(crate) instance_type: Option<String>,
    pub(crate) region: Option<String>,
    pub(crate) availability_zone: Option<String>,
    pub(crate) market: Option<Market>,
    pub(crate) lifecycle: String,
    /// Provider-reported health, which can precede Dagger admission.
    pub(crate) provider_ready: Option<bool>,
    pub(crate) observed_ms: i64,
    pub(crate) slots: u16,
    pub(crate) vcpu_per_slot: Option<u16>,
    pub(crate) memory_mib_per_slot: Option<u32>,
    #[serde(skip)]
    rate: Option<Rate>,
}

#[derive(Clone, Copy)]
struct Rate {
    micro_usd: u64,
    observed_ms: i64,
}

struct Observation {
    worker: ProviderWorker,
    cpu: Option<Series>,
    memory: Option<Series>,
}

#[derive(Clone, Copy, Default, Serialize)]
struct AwsInventory {
    configured: Option<bool>,
    observed_ms: Option<i64>,
    complete: bool,
}

struct AwsPoll {
    inventory: AwsInventory,
    observations: Vec<Observation>,
    unconfirmed: BTreeSet<String>,
}

#[derive(Default)]
pub(crate) struct ObserverTelemetry {
    cache: RwLock<Cache>,
}

#[derive(Default)]
struct Cache {
    observed_ms: Option<i64>,
    aws_inventory: AwsInventory,
    workers: BTreeMap<String, ProviderWorker>,
    samples: BTreeMap<String, (Samples, Samples)>,
    usage: BTreeMap<String, Usage>,
}

#[derive(Serialize)]
pub(crate) struct TelemetryView {
    observed_ms: Option<i64>,
    aws_inventory: AwsInventory,
    from_ms: i64,
    to_ms: i64,
    workers: Vec<WorkerTelemetry>,
}

#[derive(Serialize)]
struct WorkerTelemetry {
    worker: String,
    physical_id: Option<String>,
    provider: Provider,
    instance_type: Option<String>,
    region: Option<String>,
    availability_zone: Option<String>,
    market: Option<Market>,
    lifecycle: Option<String>,
    vcpu_per_slot: Option<u16>,
    memory_mib_per_slot: Option<u32>,
    cpu: MetricView,
    memory: MetricView,
    cost: Option<cost::CostView>,
}

impl ObserverTelemetry {
    pub(crate) fn workers(&self) -> Vec<ProviderWorker> {
        self.cache.read().map_or_else(
            |_| Vec::new(),
            |cache| cache.workers.values().cloned().collect(),
        )
    }

    pub(crate) fn view(&self, from_ms: i64, to_ms: i64) -> TelemetryView {
        let mut result = TelemetryView {
            observed_ms: None,
            aws_inventory: AwsInventory::default(),
            from_ms,
            to_ms,
            workers: Vec::new(),
        };
        let Ok(cache) = self.cache.read() else {
            return result;
        };
        result.observed_ms = cache.observed_ms;
        let now_ms = now();
        result.aws_inventory = cache.aws_inventory;
        result.aws_inventory.complete &= result
            .aws_inventory
            .observed_ms
            .is_some_and(|at| !stale(at, now_ms));
        let empty = Samples::default();
        let mut included = BTreeMap::new();
        for worker in cache.workers.values() {
            let id = worker.physical_id.as_deref().unwrap_or(&worker.worker);
            let (cpu, memory) = cache
                .samples
                .get(id)
                .map_or((&empty, &empty), |(cpu, memory)| (cpu, memory));
            let history = cache.usage.get(id);
            let active = worker.lifecycle == "running" && !stale(worker.observed_ms, now_ms);
            result.workers.push(WorkerTelemetry {
                worker: worker.worker.clone(),
                physical_id: worker.physical_id.clone(),
                provider: worker.provider,
                instance_type: worker.instance_type.clone(),
                region: worker.region.clone(),
                availability_zone: worker.availability_zone.clone(),
                market: worker.market,
                lifecycle: Some(worker.lifecycle.clone()),
                vcpu_per_slot: worker.vcpu_per_slot,
                memory_mib_per_slot: worker.memory_mib_per_slot,
                cpu: cpu.view(from_ms, to_ms, now_ms, active),
                memory: memory.view(from_ms, to_ms, now_ms, active),
                cost: (worker.provider == Provider::Aws)
                    .then(|| cost::view(history, Some(worker), from_ms, to_ms)),
            });
            included.insert(id, ());
        }
        for (id, history) in &cache.usage {
            if included.contains_key(id.as_str()) || !history.intersects(from_ms, to_ms) {
                continue;
            }
            let (cpu, memory) = cache
                .samples
                .get(id)
                .map_or((&empty, &empty), |(cpu, memory)| (cpu, memory));
            result.workers.push(WorkerTelemetry {
                worker: history.worker.clone(),
                physical_id: Some(id.clone()),
                provider: Provider::Aws,
                instance_type: history.instance_type.clone(),
                region: history.region.clone(),
                availability_zone: history.availability_zone.clone(),
                market: history.market,
                lifecycle: None,
                vcpu_per_slot: None,
                memory_mib_per_slot: None,
                cpu: cpu.view(from_ms, to_ms, now_ms, false),
                memory: memory.view(from_ms, to_ms, now_ms, false),
                cost: Some(cost::view(Some(history), None, from_ms, to_ms)),
            });
        }
        result
    }

    pub(crate) async fn run(&self, db: &Database, shutdown: CancellationToken) {
        if let Ok(Some(saved)) = db.state(COST_KEY)
            && let Ok(usage) = serde_json::from_slice(&saved)
            && let Ok(mut cache) = self.cache.write()
        {
            cache.usage = usage;
        }
        let mut cloud = None;
        let mut mac = Mac::default();
        let mut poll = time::interval(POLL);
        poll.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                () = shutdown.cancelled() => return,
                _ = poll.tick() => {}
            }
            tokio::select! {
                () = shutdown.cancelled() => return,
                () = self.update(db, &mut cloud, &mut mac) => {}
            }
        }
    }

    async fn update(&self, db: &Database, cloud: &mut Option<Cloud>, mac: &mut Mac) {
        let Ok(config) = db.config().and_then(|stored| Config::parse(&stored.toml)) else {
            return;
        };
        if cloud.as_ref().map(Cloud::config) != config.aws.as_ref() {
            *cloud = match config.aws {
                Some(aws) => Some(Cloud::new(aws).await),
                None => None,
            };
        }
        let aws = async {
            match cloud {
                Some(cloud) => cloud.poll().await,
                None => AwsPoll {
                    inventory: AwsInventory {
                        configured: Some(false),
                        ..AwsInventory::default()
                    },
                    observations: Vec::new(),
                    unconfirmed: BTreeSet::new(),
                },
            }
        };
        let (aws, mac) = tokio::join!(aws, mac.poll(&config.workers));
        if let Some(ledger) = self.publish(aws, mac) {
            // Serialization completes before the database's short write.
            let _ = db.save_state(COST_KEY, &ledger);
        }
    }

    fn publish(&self, aws: AwsPoll, mac: Option<Vec<Observation>>) -> Option<Vec<u8>> {
        let mut cache = self.cache.write().ok()?;
        let at_ms = now();
        let cost_cutoff = at_ms.saturating_sub(cost::HISTORY_MS);
        let sample_cutoff = at_ms.saturating_sub(SAMPLE_HISTORY_MS);
        let mut persist = false;
        let previous_aws_observation = cache.aws_inventory.observed_ms;
        cache.aws_inventory = aws.inventory;
        if cache.aws_inventory.configured == Some(true) {
            cache.aws_inventory.observed_ms =
                cache.aws_inventory.observed_ms.or(previous_aws_observation);
        }
        for (provider, observations) in [
            (Provider::Aws, Some(aws.observations)),
            (Provider::Mac, mac),
        ] {
            let Some(observations) = observations else {
                continue;
            };
            let mut updated = BTreeMap::new();
            for observation in observations {
                let worker = observation.worker;
                let key = worker.physical_id.as_deref().unwrap_or(&worker.worker);
                if worker.provider == Provider::Aws
                    && let Some(previous) = cache.workers.get(&worker.worker).cloned()
                {
                    cost::record(&mut cache.usage, &previous, &worker);
                    persist = true;
                }
                if observation.cpu.is_some() || observation.memory.is_some() {
                    let (cpu, memory) = cache.samples.entry(key.to_owned()).or_default();
                    if let Some(series) = observation.cpu {
                        cpu.insert(series);
                    }
                    if let Some(series) = observation.memory {
                        memory.insert(series);
                    }
                }
                updated.insert(worker.worker.clone(), worker);
            }
            cache.workers.retain(|id, worker| {
                if worker.provider != provider {
                    return true;
                }
                if provider == Provider::Aws
                    && aws.unconfirmed.contains(id)
                    && worker.observed_ms >= sample_cutoff
                {
                    // Historical values remain visible. A failed poll proves neither current
                    // state nor a continuous billable interval through the gap.
                    worker.lifecycle = "unknown".into();
                    worker.provider_ready = None;
                    worker.rate = None;
                    return true;
                }
                false
            });
            cache.workers.append(&mut updated);
            if provider == Provider::Mac || aws.inventory.observed_ms.is_some() {
                cache.observed_ms = Some(at_ms);
            }
        }
        cache.usage.retain(|_, history| history.prune(cost_cutoff));
        cache
            .samples
            .retain(|_, (cpu, memory)| cpu.prune(sample_cutoff) | memory.prune(sample_cutoff));
        if persist {
            serde_json::to_vec(&cache.usage).ok()
        } else {
            None
        }
    }
}

fn now() -> i64 {
    i64::try_from(now_ms()).unwrap_or(i64::MAX)
}

fn stale(observed_ms: i64, compare_ms: i64) -> bool {
    compare_ms.saturating_sub(observed_ms) > MAX_GAP_MS
}

async fn capture(command: &mut Command, limit: usize) -> Result<Vec<u8>> {
    time::timeout(Duration::from_secs(9), async {
        let mut child = command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()?;
        let stdout = child.stdout.take().context("missing observation output")?;
        let mut output = Vec::new();
        stdout
            .take(u64::try_from(limit.saturating_add(1))?)
            .read_to_end(&mut output)
            .await?;
        ensure!(output.len() <= limit, "observation output exceeds limit");
        ensure!(child.wait().await?.success(), "observation command failed");
        Ok(output)
    })
    .await
    .context("observation command timed out")?
}
