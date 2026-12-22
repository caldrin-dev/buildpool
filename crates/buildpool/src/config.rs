use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use std::{
    collections::HashSet,
    fmt,
    num::{NonZeroU16, NonZeroU32},
    path::{Path, PathBuf},
};

#[derive(Clone, Copy, Debug, Deserialize, serde::Serialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum Provider {
    Mac,
    Aws,
}

impl fmt::Display for Provider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Mac => "mac",
            Self::Aws => "aws",
        })
    }
}

#[derive(Clone, Debug, Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Worker {
    pub name: String,
    pub provider: Provider,
    pub platform: String,
    pub slots: NonZeroU16,
    pub engine: Option<String>,
}

impl Worker {
    /// A pull agent's `tailscale://<suffix>:<port>` worker drives AWS engines
    /// that a controller leases under that MagicDNS suffix. The port is the
    /// engines' base port. Only an agent config may hold such a worker.
    pub(crate) fn leases_aws(&self) -> bool {
        self.engine
            .as_deref()
            .is_some_and(|engine| engine.starts_with("tailscale://"))
    }

    /// The MagicDNS suffix and base engine port of a leased AWS worker.
    pub(crate) fn leased_engine(&self) -> Result<(&str, u16)> {
        self.engine
            .as_deref()
            .and_then(|engine| engine.strip_prefix("tailscale://"))
            .and_then(|spec| spec.rsplit_once(':'))
            .and_then(|(suffix, port)| {
                let port = port.parse::<NonZeroU16>().ok()?;
                valid_tailscale_suffix(suffix).then_some((suffix, port.get()))
            })
            .with_context(|| {
                format!(
                    "{} must use tailscale://<MagicDNS suffix>:<engine port>",
                    self.name
                )
            })
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub default_platform: String,
    /// Cache names that must only be reused with the same imported source tree.
    #[serde(default)]
    pub source_scoped_caches: HashSet<String>,
    #[serde(default)]
    pub workers: Vec<Worker>,
    pub aws: Option<AwsConfig>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EgressSettings {
    #[cfg_attr(not(feature = "engine"), allow(dead_code))]
    pub(crate) signing_key: PathBuf,
    #[serde(default = "egress_proxy")]
    #[cfg_attr(not(feature = "engine"), allow(dead_code))]
    pub(crate) proxy: String,
}

/// A pull agent's trust for leased AWS slots: the controller's egress public
/// key (standard base64 Ed25519) and the workers' proxy. Public values only.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LeasedEgressSettings {
    #[cfg_attr(not(feature = "engine"), allow(dead_code))]
    pub(crate) public_key: String,
    #[serde(default = "egress_proxy")]
    #[cfg_attr(not(feature = "engine"), allow(dead_code))]
    pub(crate) proxy: String,
}

pub(crate) struct FileSettings {
    pub(crate) pool: Config,
    #[cfg_attr(not(feature = "engine"), allow(dead_code))]
    pub(crate) egress: Option<EgressSettings>,
    #[cfg_attr(not(feature = "engine"), allow(dead_code))]
    pub(crate) leased_egress: Option<LeasedEgressSettings>,
    #[cfg_attr(not(feature = "engine"), allow(dead_code))]
    pub(crate) source_file_cache: bool,
    #[cfg_attr(not(feature = "engine"), allow(dead_code))]
    pub(crate) storage: Option<StorageSettings>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StorageSettings {
    #[cfg_attr(not(feature = "engine"), allow(dead_code))]
    pub(crate) bucket: String,
    #[cfg_attr(not(feature = "engine"), allow(dead_code))]
    pub(crate) region: String,
    #[cfg_attr(not(feature = "engine"), allow(dead_code))]
    pub(crate) profile: Option<String>,
    #[cfg_attr(not(feature = "engine"), allow(dead_code))]
    pub(crate) input_prefix: String,
    #[cfg_attr(not(feature = "engine"), allow(dead_code))]
    pub(crate) output_prefix: String,
    #[cfg_attr(not(feature = "engine"), allow(dead_code))]
    pub(crate) object_cache: Option<ObjectCacheSettings>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ObjectCacheSettings {
    #[cfg_attr(not(feature = "engine"), allow(dead_code))]
    pub(crate) prefix: String,
    #[cfg_attr(not(feature = "engine"), allow(dead_code))]
    pub(crate) read_role: String,
}

fn egress_proxy() -> String {
    "http://10.87.0.1:3128".to_owned()
}

#[derive(Clone, Copy, Debug, Deserialize, serde::Serialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum Market {
    Spot,
    OnDemand,
}

#[derive(Clone, Debug, Deserialize, serde::Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AwsConfig {
    #[serde(default = "aws_command")]
    pub command: PathBuf,
    pub profile: Option<String>,
    pub region: String,
    /// MagicDNS domain of workers enrolled as `buildpool-<instance-id>`.
    /// The default transport of every instance and fleet that sets none.
    pub tailscale_dns_suffix: Option<String>,
    /// The default interruption queue of every Spot fleet that sets none.
    pub interruption_queue: Option<String>,
    /// Override the queue deadline of Spot-eligible submissions in seconds.
    pub spot_queue_seconds: Option<NonZeroU16>,
    #[serde(default)]
    pub instances: Vec<AwsInstance>,
    #[serde(default)]
    pub fleets: Vec<AwsFleet>,
}

#[derive(Clone, Debug, Deserialize, serde::Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AwsInstance {
    pub name: String,
    pub instance_id: String,
    pub platform: String,
    pub slots: NonZeroU16,
    #[serde(default = "engine_port")]
    pub port: NonZeroU16,
    pub slot_resources: Option<SlotResources>,
    pub idle_seconds: Option<u64>,
    // Unset overrides stay out of the serialized form: aws-inventory.json
    // embeds this config, and 0.11.0 rejects unknown fields after a rollback.
    /// Overrides the `[aws]` transport for this instance.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport: Option<TransportKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tailscale_dns_suffix: Option<String>,
    /// Serve pull leases only: controller-run jobs never use this instance.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub pull_leases_only: bool,
}

#[derive(Clone, Debug, Deserialize, serde::Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AwsFleet {
    pub name: String,
    pub group: String,
    pub market: Market,
    pub platform: String,
    pub slots_per_instance: NonZeroU16,
    #[serde(default = "engine_port")]
    pub port: NonZeroU16,
    pub slot_resources: Option<SlotResources>,
    pub max_instances: NonZeroU16,
    pub idle_seconds: Option<u64>,
    #[serde(default = "scale_after")]
    pub scale_after_seconds: u64,
    pub fallback_after_seconds: Option<u64>,
    // Unset overrides stay out of the serialized form, as on `AwsInstance`.
    /// Overrides the `[aws]` transport for this fleet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport: Option<TransportKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tailscale_dns_suffix: Option<String>,
    /// Overrides the `[aws]` interruption queue of this Spot fleet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interruption_queue: Option<String>,
    /// Serve pull leases only: controller-run jobs never use this fleet.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub pull_leases_only: bool,
}

/// How the controller reaches the engines of a managed worker.
#[derive(Clone, Copy, Debug, Deserialize, serde::Serialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum TransportKind {
    Ssm,
    Tailscale,
}

/// The transport of one instance or fleet once `[aws]` defaults apply.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Transport<'a> {
    Ssm,
    /// The MagicDNS domain of workers enrolled as `buildpool-<instance-id>`.
    Tailscale(&'a str),
}

impl AwsConfig {
    pub(crate) fn instance_transport<'a>(&'a self, instance: &'a AwsInstance) -> Transport<'a> {
        self.transport(instance.transport, instance.tailscale_dns_suffix.as_deref())
    }

    pub(crate) fn fleet_transport<'a>(&'a self, fleet: &'a AwsFleet) -> Transport<'a> {
        self.transport(fleet.transport, fleet.tailscale_dns_suffix.as_deref())
    }

    /// The queue that carries the Spot notices of `fleet`. On-Demand fleets
    /// and fixed instances get no Spot notices, so they rely on no queue.
    #[cfg(any(feature = "engine", test))]
    pub(crate) fn fleet_queue<'a>(&'a self, fleet: &'a AwsFleet) -> Option<&'a str> {
        if fleet.market != Market::Spot {
            return None;
        }
        fleet
            .interruption_queue
            .as_deref()
            .or(self.interruption_queue.as_deref())
    }

    /// Every distinct interruption queue to read.
    #[cfg(any(feature = "engine", test))]
    pub(crate) fn queues(&self) -> std::collections::BTreeSet<&str> {
        self.interruption_queue
            .as_deref()
            .into_iter()
            .chain(
                self.fleets
                    .iter()
                    .filter_map(|fleet| self.fleet_queue(fleet)),
            )
            .collect()
    }

    fn transport<'a>(
        &'a self,
        kind: Option<TransportKind>,
        suffix: Option<&'a str>,
    ) -> Transport<'a> {
        match (kind, suffix.or(self.tailscale_dns_suffix.as_deref())) {
            (Some(TransportKind::Ssm), _) | (_, None) => Transport::Ssm,
            (_, Some(suffix)) => Transport::Tailscale(suffix),
        }
    }

    /// Reject an entry's transport settings that contradict each other.
    fn validate_transport(
        &self,
        name: &str,
        kind: Option<TransportKind>,
        suffix: Option<&str>,
    ) -> Result<()> {
        if let Some(suffix) = suffix {
            ensure!(
                kind != Some(TransportKind::Ssm),
                "{name} sets both transport = \"ssm\" and tailscale_dns_suffix; remove one"
            );
            ensure!(
                valid_tailscale_suffix(suffix),
                "{name} has an invalid Tailscale MagicDNS suffix"
            );
        }
        ensure!(
            kind != Some(TransportKind::Tailscale)
                || suffix.is_some()
                || self.tailscale_dns_suffix.is_some(),
            "{name} uses transport = \"tailscale\" but neither it nor [aws] sets tailscale_dns_suffix"
        );
        Ok(())
    }

    /// A pull lease reaches its engine over Tailscale only, so an entry kept
    /// for pull leases must be on Tailscale or nothing could ever use it.
    fn validate_pull_leases_only(
        name: &str,
        pull_leases_only: bool,
        transport: Transport<'_>,
    ) -> Result<()> {
        ensure!(
            !pull_leases_only || matches!(transport, Transport::Tailscale(_)),
            "{name} sets pull_leases_only but is reached over SSM; a pull lease needs \
             Tailscale, so set transport = \"tailscale\" with a tailscale_dns_suffix"
        );
        Ok(())
    }
}

fn valid_tailscale_suffix(domain: &str) -> bool {
    domain.ends_with(".ts.net")
        && domain.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && label
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        })
}

fn validate_queue(owner: &str, queue: Option<&str>) -> Result<()> {
    if let Some(queue) = queue {
        ensure!(
            valid_queue_url(queue),
            "{owner} has an invalid interruption_queue: expected an SQS queue URL such as \
             https://sqs.us-east-2.amazonaws.com/123456789012/buildpool-interruptions"
        );
    }
    Ok(())
}

/// `https://<SQS endpoint>/<account id>/<queue name>`, as SQS prints it.
fn valid_queue_url(url: &str) -> bool {
    let Some(rest) = url.strip_prefix("https://") else {
        return false;
    };
    let mut parts = rest.split('/');
    let (Some(host), Some(account), Some(name), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return false;
    };
    let base = name.strip_suffix(".fifo").unwrap_or(name);
    (host.ends_with(".amazonaws.com") || host.ends_with(".amazonaws.com.cn"))
        && host.split('.').all(|label| {
            !label.is_empty()
                && label
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        })
        && account.len() == 12
        && account.bytes().all(|byte| byte.is_ascii_digit())
        && (1..=80).contains(&name.len())
        && !base.is_empty()
        && base
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
}

/// The CPU affinity and memory budget of each engine on a managed worker.
#[derive(Clone, Copy, Debug, Deserialize, serde::Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SlotResources {
    pub cpus: NonZeroU16,
    pub memory_mib: NonZeroU32,
}

const MAX_RESOURCE_SLOTS: u16 = 64;

fn validate_slot_ports(port: NonZeroU16, slots: NonZeroU16, tailscale: bool) -> Result<()> {
    let count = slots.get();
    ensure!(
        count <= MAX_RESOURCE_SLOTS,
        "resource-limited workers support at most {MAX_RESOURCE_SLOTS} slots"
    );
    let offset = count - 1 + if tailscale { MAX_RESOURCE_SLOTS } else { 0 };
    ensure!(
        port.get() >= 1024 && port.get().checked_add(offset).is_some(),
        "the slot engine port range must fit in ports 1024 through 65535"
    );
    Ok(())
}

/// The AWS CLI, which has its own way to the machine's credentials. In this
/// crate's unit tests the default is a path that does not exist.
fn aws_command() -> PathBuf {
    if cfg!(test) {
        return "/no-aws-cli-in-unit-tests".into();
    }
    "aws".into()
}
fn engine_port() -> NonZeroU16 {
    NonZeroU16::new(1234).unwrap()
}
fn scale_after() -> u64 {
    20
}

pub(crate) fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_".contains(&byte))
}

pub(crate) fn instance_id(id: &str) -> bool {
    id.strip_prefix("i-").is_some_and(|tail| {
        matches!(tail.len(), 8 | 17) && tail.bytes().all(|byte| byte.is_ascii_hexdigit())
    })
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let contents =
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        Self::parse(&contents).with_context(|| format!("validating {}", path.display()))
    }

    pub fn parse(contents: &str) -> Result<Self> {
        Self::parse_file(contents).map(|file| file.pool)
    }

    pub(crate) fn parse_file(contents: &str) -> Result<FileSettings> {
        let mut table: toml::Table =
            toml::from_str(contents).context("parsing Buildpool configuration")?;
        let egress = table
            .remove("egress")
            .map(toml::Value::try_into)
            .transpose()
            .context("parsing Buildpool egress settings")?;
        let leased_egress: Option<LeasedEgressSettings> = table
            .remove("leased_egress")
            .map(toml::Value::try_into)
            .transpose()
            .context("parsing Buildpool leased_egress settings")?;
        let source_file_cache = table
            .remove("source_file_cache")
            .map(toml::Value::try_into)
            .transpose()
            .context("parsing source_file_cache")?
            .unwrap_or_default();
        let storage = table
            .remove("storage")
            .map(toml::Value::try_into)
            .transpose()
            .context("parsing Buildpool storage settings")?;
        let config: Self = toml::Value::Table(table)
            .try_into()
            .context("parsing Buildpool configuration")?;
        config.validate()?;
        ensure!(
            leased_egress.is_none() || config.workers.iter().any(Worker::leases_aws),
            "[leased_egress] belongs in a pull agent config with a tailscale:// worker"
        );
        Ok(FileSettings {
            pool: config,
            egress,
            leased_egress,
            source_file_cache,
            storage,
        })
    }

    pub(crate) fn validate(&self) -> Result<()> {
        ensure!(
            !self.default_platform.is_empty(),
            "default_platform is empty"
        );
        ensure!(
            !self.source_scoped_caches.contains(""),
            "source_scoped_caches contains an empty cache name"
        );
        ensure!(
            !self.workers.is_empty()
                || self
                    .aws
                    .as_ref()
                    .is_some_and(|aws| !aws.instances.is_empty() || !aws.fleets.is_empty()),
            "configure at least one worker or AWS pool"
        );
        let mut names = HashSet::new();
        let mut engines = HashSet::new();
        let mut mac_slots = 0u32;
        for worker in &self.workers {
            ensure!(
                valid_name(&worker.name)
                    && !worker.name.strip_prefix("ec2-").is_some_and(instance_id),
                "invalid worker name: {:?}",
                worker.name
            );
            ensure!(
                names.insert(&worker.name),
                "duplicate worker: {}",
                worker.name
            );
            if worker.platform == "darwin/arm64" {
                mac_slots += u32::from(worker.slots.get());
                ensure!(mac_slots <= 2, "at most two macOS slots per controller");
                ensure!(
                    worker.provider == Provider::Mac
                        && worker
                            .engine
                            .as_deref()
                            .and_then(|e| e.strip_prefix("tart://"))
                            .is_some_and(|base| valid_name(base) && base.starts_with("buildpool-")),
                    "macOS workers require a local tart://buildpool-… base"
                );
            } else {
                ensure!(
                    worker.platform.starts_with("linux/")
                        && !worker
                            .engine
                            .as_deref()
                            .is_some_and(|e| e.starts_with("tart:")),
                    "{} must specify a Linux platform and Dagger engine",
                    worker.name
                );
            }
            if worker.leases_aws() {
                worker.leased_engine()?;
                ensure!(
                    worker.provider == Provider::Aws,
                    "{} must be an AWS worker",
                    worker.name
                );
            }
            if let Some(engine) = &worker.engine {
                ensure!(
                    !engine.is_empty(),
                    "{} has an empty engine address",
                    worker.name
                );
                ensure!(
                    engines.insert(engine),
                    "multiple workers use the same engine address"
                );
            }
            ensure!(
                worker.provider == Provider::Mac || worker.engine.is_some(),
                "AWS worker {} needs a Dagger engine address",
                worker.name
            );
        }
        ensure!(
            self.workers
                .iter()
                .filter(|worker| worker.engine.is_none())
                .count()
                <= 1,
            "only one worker can use the default local engine"
        );
        if let Some(aws) = &self.aws {
            ensure!(!aws.region.is_empty(), "AWS region is required");
            if let Some(domain) = &aws.tailscale_dns_suffix {
                ensure!(
                    valid_tailscale_suffix(domain),
                    "invalid Tailscale MagicDNS suffix"
                );
            }
            validate_queue("[aws]", aws.interruption_queue.as_deref())?;
            let mut instances = HashSet::new();
            for instance in &aws.instances {
                ensure!(
                    valid_name(&instance.name) && names.insert(&instance.name),
                    "invalid or duplicate AWS worker name: {}",
                    instance.name
                );
                ensure!(
                    instance_id(&instance.instance_id) && instances.insert(&instance.instance_id),
                    "invalid or duplicate instance ID: {}",
                    instance.instance_id
                );
                ensure!(
                    instance.platform.starts_with("linux/"),
                    "an AWS worker must use a Linux platform"
                );
                aws.validate_transport(
                    &instance.name,
                    instance.transport,
                    instance.tailscale_dns_suffix.as_deref(),
                )?;
                AwsConfig::validate_pull_leases_only(
                    &instance.name,
                    instance.pull_leases_only,
                    aws.instance_transport(instance),
                )?;
                if instance.slot_resources.is_some() {
                    validate_slot_ports(
                        instance.port,
                        instance.slots,
                        matches!(aws.instance_transport(instance), Transport::Tailscale(_)),
                    )
                    .with_context(|| format!("validating resource slots for {}", instance.name))?;
                }
            }
            let mut groups = HashSet::new();
            for fleet in &aws.fleets {
                ensure!(
                    valid_name(&fleet.name) && names.insert(&fleet.name),
                    "invalid or duplicate AWS fleet name: {}",
                    fleet.name
                );
                ensure!(
                    !fleet.group.is_empty() && groups.insert(&fleet.group),
                    "missing or duplicate Auto Scaling group: {}",
                    fleet.group
                );
                ensure!(
                    fleet.platform.starts_with("linux/"),
                    "an AWS fleet must use a Linux platform"
                );
                ensure!(
                    fleet.market == Market::OnDemand || fleet.fallback_after_seconds.is_none(),
                    "fallback_after_seconds applies only to On-Demand fleets"
                );
                aws.validate_transport(
                    &fleet.name,
                    fleet.transport,
                    fleet.tailscale_dns_suffix.as_deref(),
                )?;
                AwsConfig::validate_pull_leases_only(
                    &fleet.name,
                    fleet.pull_leases_only,
                    aws.fleet_transport(fleet),
                )?;
                ensure!(
                    fleet.market == Market::Spot || fleet.interruption_queue.is_none(),
                    "{} sets interruption_queue, which applies only to Spot fleets",
                    fleet.name
                );
                validate_queue(&fleet.name, fleet.interruption_queue.as_deref())?;
                if fleet.slot_resources.is_some() {
                    validate_slot_ports(
                        fleet.port,
                        fleet.slots_per_instance,
                        matches!(aws.fleet_transport(fleet), Transport::Tailscale(_)),
                    )
                    .with_context(|| format!("validating resource slots for {}", fleet.name))?;
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod transport_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_resource_slots_and_their_transport_port_range() {
        for (slots, port, cpus, memory, tailscale, accepted) in [
            (8, 1234, 4, 7168, true, true),
            (1, 65535, 4, 7168, false, true),
            (1, 65535, 4, 7168, true, false),
            (2, 65535, 4, 7168, false, false),
            (65, 1234, 4, 7168, true, false),
            (1, 22, 4, 7168, true, false),
            (1, 1234, 0, 7168, true, false),
            (1, 1234, 4, 0, true, false),
        ] {
            let dns = if tailscale {
                "tailscale_dns_suffix = 'test.ts.net'"
            } else {
                ""
            };
            let config = format!(
                "default_platform = 'linux/amd64'\n[aws]\nregion = 'us-east-2'\n{dns}\n\
                 [[aws.instances]]\nname = 'builder'\ninstance_id = 'i-00000000000000001'\n\
                 platform = 'linux/amd64'\nslots = {slots}\nport = {port}\n\
                 slot_resources = {{ cpus = {cpus}, memory_mib = {memory} }}"
            );
            assert_eq!(Config::parse(&config).is_ok(), accepted, "{config}");
        }
    }
}
