use crate::JobResult;
use crate::{Attempt, ContainerSource, Job, Networks, RunOptions};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::BTreeMap, num::NonZeroUsize, path::PathBuf};

pub(super) fn valid_submission_key(key: &str) -> bool {
    !key.is_empty()
        && key.len() <= 128
        && key
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._-:".contains(&byte))
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Submission {
    pub job: Job,
    #[serde(default)]
    pub options: RunOptions,
}

/// A job whose source and optional output are in the controller's configured S3 bucket.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageSubmission {
    pub job: StorageJob,
    #[serde(default)]
    pub options: RunOptions,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageJob {
    pub source: StorageSource,
    pub container: ContainerSource,
    pub argv: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub exclude: Vec<String>,
    pub caches: BTreeMap<String, PathBuf>,
    pub output: Option<StorageOutput>,
    pub fresh: bool,
    pub network: Networks,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageSource {
    /// A Git pack containing the requested commit and its trees.
    pub key: String,
    /// The full lowercase SHA-1 of the commit Buildpool should check out.
    pub revision: String,
    /// Where the checkout's Git blobs are stored.
    #[serde(default)]
    pub format: StorageFormat,
    /// Blob-key generation under the configured prefix for a git-objects source.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<String>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum StorageFormat {
    /// The same pack also contains every blob.
    #[default]
    Pack,
    /// Blobs are addressed by Git object ID under the configured blob prefix.
    GitObjects,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageOutput {
    /// A regular file under the job's workspace.
    pub path: PathBuf,
    /// The object key to create on successful execution.
    pub key: String,
}

#[cfg(feature = "engine")]
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StoredSubmission {
    pub(crate) job: Job,
    #[serde(default)]
    pub(crate) options: RunOptions,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) storage: Option<StoredStorage>,
}

#[cfg(feature = "engine")]
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StoredStorage {
    pub(crate) source: StorageSource,
    pub(crate) output: Option<StorageOutput>,
}

/// Keep the existing command result on the wire and persist the output key
/// alongside it in the same terminal write.
#[derive(Debug, Serialize, Deserialize)]
pub struct StorageResult {
    #[serde(flatten)]
    pub command: JobResult,
    /// The published object from the successful attempt, if it wrote output.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_output_key: Option<String>,
}

#[cfg(feature = "engine")]
impl From<Submission> for StoredSubmission {
    fn from(spec: Submission) -> Self {
        Self {
            job: spec.job,
            options: spec.options,
            storage: None,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct JobView {
    pub id: i64,
    pub status: String,
    pub config_version: i64,
    pub submitted_ms: i64,
    /// Effective admission budget per attempt, in milliseconds.
    #[serde(default)]
    pub queue_budget_ms: Option<u64>,
    pub started_ms: Option<i64>,
    pub finished_ms: Option<i64>,
    pub worker: Option<String>,
    pub slot: Option<u16>,
    pub error: Option<String>,
}

impl JobView {
    pub fn is_terminal(&self) -> bool {
        matches!(
            self.status.as_str(),
            "succeeded" | "failed" | "cancelled" | "interrupted"
        )
    }
}

/// A snapshot of a job's wall time and the attempt timings recorded so far.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct JobTimings {
    pub job: JobView,
    pub observed_ms: i64,
    pub elapsed_ms: Option<u64>,
    pub first_start_wait_ms: Option<u64>,
    pub controller_queue_ms: Option<u64>,
    pub admission_ms: Option<u64>,
    pub after_first_start_ms: Option<u64>,
    pub attempts: Vec<JobAttemptTimings>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct JobAttemptTimings {
    #[serde(flatten)]
    pub attempt: Attempt,
    /// Queue and admission time outside the selected connection. Includes any controller wait.
    pub before_connection_ms: Option<u64>,
    /// Attempt wall time outside the recorded wait, sync, setup, command, and export spans.
    pub unattributed_ms: Option<u64>,
}

impl From<Attempt> for JobAttemptTimings {
    fn from(attempt: Attempt) -> Self {
        let timing = &attempt.timing;
        let before_connection_ms = timing
            .connection_ms
            .and_then(|connection| timing.queue_ms.checked_sub(connection));
        let unattributed_ms = timing
            .total_ms
            .checked_sub(timing.queue_ms)
            .and_then(|time| {
                [
                    timing.source_sync_ms,
                    timing.environment_ms,
                    timing.execution_request_ms,
                    timing.export_ms,
                ]
                .into_iter()
                .flatten()
                .try_fold(time, u64::checked_sub)
            });
        Self {
            attempt,
            before_connection_ms,
            unattributed_ms,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct JobEvent {
    pub id: i64,
    pub at_ms: i64,
    pub kind: String,
    pub data: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControllerConfig {
    pub version: i64,
    pub toml: String,
}

/// The controller-wide limit on jobs being scheduled or executed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControllerCapacity {
    pub max_in_flight: NonZeroUsize,
}

/// Status of the controller's durable deployment pause.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControllerMaintenance {
    pub version: String,
    pub generation: Option<std::num::NonZeroU32>,
    pub paused_since_ms: Option<i64>,
    pub queued: i64,
    pub scheduling: i64,
    pub running: i64,
    pub cancelling: i64,
    pub leases: i64,
    pub safe_to_stop: bool,
}

/// Admission and provider lifecycle state of one worker during maintenance.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerMaintenance {
    pub worker: String,
    pub generation: Option<std::num::NonZeroU32>,
    pub paused_since_ms: Option<i64>,
    pub leases: i64,
    pub lifecycle_busy: bool,
    pub provider_draining: bool,
    pub provider_retiring: bool,
    pub safe_to_stop: bool,
    /// Engines a pull agent found dead, which get no new lease for now. Absent
    /// from a controller older than this field.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub engine_cooldowns: Vec<EngineCooldown>,
    /// Slots that get no new lease for now, because a pull agent found an
    /// earlier session on their engine. They have a list of their own because
    /// v0.14.0 cannot read `engine_cooldowns` with a fault it does not know.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub session_cooldowns: Vec<EngineCooldown>,
}

/// How the engine of a leased AWS slot failed the agent that leased it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum EngineFault {
    /// The worker's host turned the connection away: no engine serves there.
    Refused,
    /// Nothing answered. The worker may be dead, or out of the agent's reach.
    Unanswered,
    /// The engine works, but still ran an earlier session on the slot.
    Occupied,
}

#[cfg(feature = "engine")]
impl EngineFault {
    /// The name used on the wire and in the database.
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Refused => "refused",
            Self::Unanswered => "unanswered",
            Self::Occupied => "occupied",
        }
    }

    pub(crate) fn parse(name: &str) -> Option<Self> {
        [Self::Refused, Self::Unanswered, Self::Occupied]
            .into_iter()
            .find(|fault| fault.name() == name)
    }
}

/// Why and until when slots of a worker get no new lease.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EngineCooldown {
    /// The one slot concerned, or null for the whole worker.
    pub slot: Option<u16>,
    pub fault: EngineFault,
    /// The pull identity whose agent reported it.
    pub reported_by: String,
    pub since_ms: i64,
    pub until_ms: i64,
}

/// The exact old and new runtime identities allowed by a worker rollout.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerRuntimePlan {
    pub previous_runtime_sha256: String,
    pub expected_runtime_sha256: String,
}

/// How the maintenance operator resolved a worker rollout.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerRuntimeOutcome {
    Activate,
    Rollback,
}

/// The worker identity observed by an independently verified host readiness probe.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerRuntimeObservation {
    pub outcome: WorkerRuntimeOutcome,
    pub observed_runtime_sha256: String,
}

/// An independent check that no task from a crashed controller is still running.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerDrainVerification {
    pub observed_runtime_sha256: String,
    pub evidence_id: String,
}

/// Durable status of a worker's runtime-bound maintenance generation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerRuntimeRollout {
    pub maintenance: WorkerMaintenance,
    pub plan: WorkerRuntimePlan,
    pub observed_runtime_sha256: Option<String>,
    pub requires_drain_verification: bool,
    pub drain_verification_id: Option<String>,
}
