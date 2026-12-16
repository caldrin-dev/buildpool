use super::{
    Observation, ProviderWorker, capture,
    metrics::{Point, Series},
    now,
};
use crate::{Provider, Worker};
use futures::{StreamExt, stream};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    env,
    path::Path,
};
use tokio::process::Command;

#[derive(Default)]
pub(super) struct Mac {
    previous: BTreeMap<String, Cpu>,
    identities: BTreeMap<String, String>,
}

#[derive(Deserialize)]
struct Profile {
    name: String,
    status: String,
    arch: String,
}

#[derive(Clone, Copy)]
struct Cpu {
    boot: u64,
    ticks: u64,
    idle: u64,
    at_ms: i64,
}

struct Guest {
    cpu: Option<Cpu>,
    memory: Option<f64>,
    identity: Option<String>,
}

impl Mac {
    pub(super) async fn poll(&mut self, workers: &[Worker]) -> Option<Vec<Observation>> {
        if !cfg!(target_os = "macos")
            || !workers
                .iter()
                .any(|worker| worker.provider == Provider::Mac)
        {
            return Some(Vec::new());
        }
        let selected = selected_socket().await;
        let workers: Vec<_> = workers
            .iter()
            .filter(|worker| worker.provider == Provider::Mac)
            .filter_map(|worker| {
                let address = worker.engine.as_deref().or(selected.as_deref())?;
                Some((worker, profile_from_socket(address)?))
            })
            .collect();
        if workers.is_empty() {
            return Some(Vec::new());
        }
        let profiles = profiles().await?;
        let names: BTreeSet<_> = workers
            .iter()
            .map(|(_, profile)| profile.as_str())
            .collect();
        let guests: BTreeMap<_, _> = stream::iter(names)
            .map(|name| {
                let running = profiles
                    .get(name)
                    .is_some_and(|profile| profile.status == "Running");
                let needs_identity = !self.identities.contains_key(name);
                async move {
                    if running {
                        Some((name, read_guest(name, needs_identity).await?))
                    } else {
                        None
                    }
                }
            })
            .buffer_unordered(4)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .flatten()
            .collect();
        self.identities
            .retain(|name, _| profiles.contains_key(name));
        self.identities.extend(
            guests
                .iter()
                .filter_map(|(&name, guest)| Some((name.to_owned(), guest.identity.clone()?))),
        );
        let at_ms = now();
        let rates: BTreeMap<_, _> = guests
            .iter()
            .filter_map(|(&name, guest)| {
                let cpu = guest.cpu?;
                let old = self.previous.insert(name.to_owned(), cpu)?;
                Some((name, cpu_percent(old, cpu)?))
            })
            .collect();
        self.previous
            .retain(|name, _| guests.contains_key(name.as_str()));
        Some(
            workers
                .iter()
                .filter_map(|(worker, name)| {
                    let profile = profiles.get(name)?;
                    let guest = guests.get(name.as_str());
                    let lifecycle = match profile.status.as_str() {
                        "Running" => "running",
                        "Stopped" => "stopped",
                        "Broken" => "unavailable",
                        _ => "unknown",
                    };
                    Some(Observation {
                        worker: ProviderWorker {
                            worker: worker.name.clone(),
                            physical_id: self.identities.get(name).cloned(),
                            provider: Provider::Mac,
                            platform: worker.platform.clone(),
                            instance_type: Some(format!("Colima {}", profile.arch)),
                            region: None,
                            availability_zone: None,
                            market: None,
                            lifecycle: lifecycle.into(),
                            provider_ready: None,
                            observed_ms: at_ms,
                            slots: worker.slots.get(),
                            vcpu_per_slot: None,
                            memory_mib_per_slot: None,
                            rate: None,
                        },
                        cpu: rates
                            .get(name.as_str())
                            .copied()
                            .map(|value| sample(at_ms, value)),
                        memory: guest
                            .and_then(|guest| guest.memory)
                            .map(|value| sample(at_ms, value)),
                    })
                })
                .collect(),
        )
    }
}

async fn selected_socket() -> Option<String> {
    // Docker honors an explicitly selected context ahead of DOCKER_HOST.
    if env::var_os("DOCKER_CONTEXT").is_none()
        && let Ok(host) = env::var("DOCKER_HOST")
        && !host.is_empty()
    {
        return Some(host);
    }
    let output = capture(
        Command::new("docker").args([
            "context",
            "inspect",
            "--format",
            "{{json .Endpoints.docker.Host}}",
        ]),
        8_192,
    )
    .await
    .ok()?;
    serde_json::from_slice(&output).ok()
}

fn profile_from_socket(address: &str) -> Option<String> {
    let root = env::var_os("COLIMA_HOME")
        .map(std::path::PathBuf::from)
        .or_else(|| env::var_os("HOME").map(|home| Path::new(&home).join(".colima")))?;
    let relative = Path::new(address.strip_prefix("unix://")?)
        .strip_prefix(root)
        .ok()?;
    let name = relative.parent()?.to_str()?;
    if relative.file_name()?.to_str()? != "docker.sock"
        || name.is_empty()
        || name.starts_with('-')
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
    {
        return None;
    }
    Some(name.to_owned())
}

async fn profiles() -> Option<BTreeMap<String, Profile>> {
    let output = capture(Command::new("colima").args(["list", "--json"]), 64 * 1024)
        .await
        .ok()?;
    serde_json::Deserializer::from_slice(&output)
        .into_iter::<Profile>()
        .map(|entry| {
            let entry = entry.ok()?;
            Some((entry.name.clone(), entry))
        })
        .collect()
}

async fn read_guest(profile: &str, needs_identity: bool) -> Option<Guest> {
    let mut metrics = Command::new("colima");
    metrics.args([
        "ssh",
        "--profile",
        profile,
        "--",
        "cat",
        "/proc/stat",
        "/proc/meminfo",
    ]);
    let identity = async {
        if !needs_identity {
            return None;
        }
        let output = capture(
            Command::new("colima").args([
                "ssh",
                "--profile",
                profile,
                "--",
                "cat",
                "/etc/machine-id",
            ]),
            1024,
        )
        .await
        .ok()?;
        let text = String::from_utf8(output).ok()?;
        let id = text.trim();
        (id.len() == 32 && id.bytes().all(|byte| byte.is_ascii_hexdigit())).then(|| {
            let digest = Sha256::digest(format!("{profile}:{id}"));
            format!("colima:{}", crate::digest_hex(&digest))
        })
    };
    let (metrics, identity) = tokio::join!(capture(&mut metrics, 256 * 1024), identity);
    let mut reading = guest(&String::from_utf8(metrics.ok()?).ok()?, now());
    reading.identity = identity;
    Some(reading)
}

fn guest(input: &str, at_ms: i64) -> Guest {
    let mut ticks = None;
    let mut boot = None;
    let mut total = None;
    let mut available = None;
    for line in input.lines() {
        if let Some(aggregate) = line.strip_prefix("cpu ") {
            let fields = aggregate
                .split_whitespace()
                .take(8)
                .map(str::parse::<u64>)
                .collect::<Result<Vec<_>, _>>();
            if let Ok(values) = fields
                && let [_, _, _, idle, iowait, ..] = values.as_slice()
            {
                ticks = values
                    .iter()
                    .try_fold(0_u64, |sum, value| sum.checked_add(*value))
                    .zip(idle.checked_add(*iowait));
            }
        } else if let Some(value) = line.strip_prefix("btime ") {
            boot = value.parse::<u64>().ok();
        } else if let Some(value) = line.strip_prefix("MemTotal:") {
            total = value
                .split_whitespace()
                .next()
                .and_then(|n| n.parse::<u32>().ok());
        } else if let Some(value) = line.strip_prefix("MemAvailable:") {
            available = value
                .split_whitespace()
                .next()
                .and_then(|n| n.parse::<u32>().ok());
        }
    }
    Guest {
        cpu: ticks.zip(boot).map(|((ticks, idle), boot)| Cpu {
            boot,
            ticks,
            idle,
            at_ms,
        }),
        memory: total.zip(available).and_then(|(total, available)| {
            let used = total.checked_sub(available)?;
            percent(u64::from(used), u64::from(total))
        }),
        identity: None,
    }
}

fn cpu_percent(before: Cpu, after: Cpu) -> Option<f64> {
    if before.boot != after.boot || after.at_ms.saturating_sub(before.at_ms) > super::MAX_GAP_MS {
        return None;
    }
    let delta = after.ticks.checked_sub(before.ticks)?;
    let idle = after.idle.checked_sub(before.idle)?;
    percent(delta.checked_sub(idle)?, delta)
}

fn percent(used: u64, total: u64) -> Option<f64> {
    let total = u32::try_from(total).ok()?;
    let used = u32::try_from(used).ok()?;
    (total > 0).then(|| f64::from(used) * 100.0 / f64::from(total))
}

fn sample(at_ms: i64, value: f64) -> Series {
    Series {
        period_ms: 30_000,
        points: vec![Point { at_ms, value }],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn computes_guest_load_and_does_not_join_samples_across_boots() {
        let first = guest(
            "cpu 100 0 100 800 0 0 0 0\nbtime 100\nMemTotal: 1024 kB\nMemAvailable: 256 kB\n",
            0,
        );
        let next = guest("cpu 125 0 125 850 0 0 0 0\nbtime 100\n", 30_000);
        let reboot = guest("cpu 225 0 325 950 0 0 0 0\nbtime 200\n", 60_000);
        assert_eq!(first.memory, Some(75.0));
        assert_eq!(
            cpu_percent(first.cpu.unwrap(), next.cpu.unwrap()),
            Some(50.0)
        );
        assert_eq!(cpu_percent(next.cpu.unwrap(), reboot.cpu.unwrap()), None);
    }
}
