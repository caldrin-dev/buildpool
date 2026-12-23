//! Opaque local job tickets and outbound execution leases.
use super::client::HttpError;
use serde::{Deserialize, Serialize};

/// Worker must stop before this interval has elapsed since its last acknowledged request began.
pub const LEASE_MS: u64 = 30_000;

/// How long one pull request may wait for its answer.
pub(crate) const REQUEST_LIMIT: std::time::Duration = std::time::Duration::from_secs(5);

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct LocalTicket {
    pub handle: String,
    pub digest: String,
    pub platform: String,
    pub wait_ms: u64,
    /// What a job for a leased AWS slot may reach. Sent only by AWS agents
    /// for jobs with an allowlist, so other tickets read as before.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub egress: Option<EgressRequest>,
}

/// The egress a leased job asks for. The controller signs exactly this, and
/// the agent runs the job only if its own spooled job asks for the same.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct EgressRequest {
    pub network: crate::Networks,
    /// The job's execution timeout, which bounds the credentials' lifetime.
    pub timeout_ms: u64,
}

/// Controller-signed egress credentials for one remote lease: one token per
/// phase whose network allows hosts.
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct EgressGrant {
    /// The workers' egress proxy, without credentials.
    pub proxy: String,
    /// The controller's Ed25519 public key, standard base64.
    pub key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub build: Option<String>,
}

impl std::fmt::Debug for EgressGrant {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EgressGrant")
            .field("proxy", &self.proxy)
            .field("key", &self.key)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Poll {
    pub session: String,
    pub nonce: String,
    pub slot: u16,
    pub platform: String,
    /// The agent drives a leased AWS engine. Omitted for local agents, which
    /// older controllers still accept.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub remote: bool,
}

/// The AWS slot a controller leased for one pull claim.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Remote {
    pub worker: String,
    pub slot: u16,
    pub endpoint: String,
    pub market: crate::Market,
    pub slot_resources: Option<crate::SlotResources>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Lease {
    pub job_id: i64,
    pub token: String,
    pub session: String,
    pub slot: u16,
    pub ticket: LocalTicket,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote: Option<Remote>,
    /// Present on a remote lease whose ticket asked for egress.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub egress: Option<EgressGrant>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Completion {
    pub lease: Lease,
    pub exit_code: Option<u8>,
    pub timing: crate::Timing,
    /// Why the job's whole wait for its leased AWS engine was in vain. Sent as
    /// the query parameter `engine`, never in the body: a controller older than
    /// this would reject a body with a field it does not know, and ignores the
    /// parameter. One that knows the parameter ignores a value it does not know.
    #[serde(skip)]
    pub engine: Option<super::EngineFault>,
    /// Why the agent ended the job before it had a result. Sent as the query
    /// parameter `ended`, for the same reason as `engine`. The controller reads
    /// it only without an exit code and an engine fault: those say more.
    #[serde(skip)]
    pub cut: Option<Cut>,
}

/// Why an agent ended a job that had no result yet and did not fail by itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cut {
    /// The submitter that the job belongs to is gone.
    Abandoned,
    /// The agent is stopping, or could not keep the lease of the job.
    Stopped,
}

#[cfg(feature = "engine")]
impl Cut {
    /// The name used on the wire.
    const fn name(self) -> &'static str {
        match self {
            Self::Abandoned => "abandoned",
            Self::Stopped => "stopped",
        }
    }

    pub(super) fn parse(name: &str) -> Option<Self> {
        [Self::Abandoned, Self::Stopped]
            .into_iter()
            .find(|cut| cut.name() == name)
    }

    /// The status, the outcome and the reason that the controller records.
    pub(super) const fn recorded(self) -> (&'static str, crate::Outcome, &'static str) {
        match self {
            Self::Abandoned => (
                "cancelled",
                crate::Outcome::Cancelled,
                "the submitter left before the job ended",
            ),
            Self::Stopped => (
                "interrupted",
                crate::Outcome::Interrupted,
                "the agent stopped the job: it was shutting down or could not keep the lease",
            ),
        }
    }
}

/// A local job's state with how the controller ended it. Served by
/// `/v1/local/status?detail=true`; a controller older than this answers that
/// request with the bare status string, which reads as no outcome.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct LocalStatus {
    pub status: String,
    /// The outcome the controller recorded for the job's attempt, once it
    /// is terminal. An outcome this client does not know reads as none.
    #[serde(default, deserialize_with = "known_outcome")]
    pub outcome: Option<crate::Outcome>,
    /// The controller's error for a job that ended without a result.
    #[serde(default)]
    pub error: Option<String>,
    /// What the controller recorded of the job's wait and source sync, once
    /// it is terminal. Absent from a controller older than this field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timing: Option<PullTiming>,
}

/// How long a pull job waited and synced its source. Unobserved is null.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct PullTiming {
    /// Submission until the attempt started (the job's whole wait when it
    /// never started).
    pub queue_ms: Option<u64>,
    /// Time spent syncing the job's source before its command started.
    pub source_sync_ms: Option<u64>,
}

fn known_outcome<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<crate::Outcome>, D::Error> {
    let value = serde_json::Value::deserialize(deserializer)?;
    Ok(serde_json::from_value(value).ok())
}

/// Both shapes of a `/v1/local/status?detail=true` reply.
#[derive(Deserialize)]
#[serde(untagged)]
enum StatusReply {
    Detail(LocalStatus),
    Bare(String),
}

impl From<StatusReply> for LocalStatus {
    fn from(reply: StatusReply) -> Self {
        match reply {
            StatusReply::Detail(status) => status,
            StatusReply::Bare(status) => Self {
                status,
                outcome: None,
                error: None,
                timing: None,
            },
        }
    }
}

use anyhow::{Result, ensure};
use reqwest::Url;

pub(crate) fn identifier(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

/// A controller's non-success reply to a pull request.
#[derive(Debug)]
pub(super) struct Refused(pub(super) reqwest::StatusCode);

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "pull request failed ({})", self.0)
    }
}

impl std::error::Error for Refused {}

/// The status of a controller's non-success reply to any request.
#[cfg(feature = "engine")]
fn status(error: &anyhow::Error) -> Option<reqwest::StatusCode> {
    match error.downcast_ref::<Refused>() {
        Some(Refused(status)) => Some(*status),
        None => error.downcast_ref::<HttpError>().map(|error| error.status),
    }
}

/// Whether the controller refused a request with a 4xx status, so that it did
/// not do what was asked. After any other failure it may have.
#[cfg(feature = "engine")]
pub fn rejected(error: &anyhow::Error) -> bool {
    status(error).is_some_and(|status| status.is_client_error())
}

/// Whether a failed request says nothing about what it asked: the controller
/// could not be reached, its reply was lost, or it (or the proxy in front of
/// it) failed. A request that was cut short because the time for it was over
/// counts too. A lease the controller no longer holds is `false`, not an
/// error, and a request it rejects gets a 4xx status.
#[cfg(feature = "engine")]
pub(crate) fn unanswered(error: &anyhow::Error) -> bool {
    if error.is::<tokio::time::error::Elapsed>() {
        return true;
    }
    match status(error) {
        Some(status) => status.is_server_error(),
        None => error
            .downcast_ref::<reqwest::Error>()
            .is_some_and(|error| !error.is_builder()),
    }
}

/// Whether the controller says that it cannot do this now, as it does while
/// another process has its database locked.
#[cfg(feature = "engine")]
pub(crate) fn unavailable(error: &anyhow::Error) -> bool {
    status(error) == Some(reqwest::StatusCode::SERVICE_UNAVAILABLE)
}

/// Whether the controller denies this client's credential. Repeating a
/// request cannot help then.
#[cfg(feature = "engine")]
pub(crate) fn denied(error: &anyhow::Error) -> bool {
    use reqwest::StatusCode;
    error
        .downcast_ref::<Refused>()
        .is_some_and(|Refused(status)| {
            matches!(*status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN)
        })
}

/// Whether the controller does not know the job a request names.
#[cfg(feature = "engine")]
pub(crate) fn not_found(error: &anyhow::Error) -> bool {
    status(error) == Some(reqwest::StatusCode::NOT_FOUND)
}

/// A controller that rejects a ticket asking for egress (400 from a release
/// that does not know the field, 422 from one without a signer) gets an
/// explanation. Other failures, such as an outage, read as they are.
fn explain_refusal(ticket: &LocalTicket, error: anyhow::Error) -> anyhow::Error {
    let rejected = error
        .downcast_ref::<Refused>()
        .is_some_and(|Refused(status)| {
            matches!(
                *status,
                reqwest::StatusCode::BAD_REQUEST | reqwest::StatusCode::UNPROCESSABLE_ENTITY
            )
        });
    if ticket.egress.is_some() && rejected {
        error.context(
            "submitting a job with an egress allowlist for a leased AWS slot; \
             the controller must issue egress authorization for pull leases",
        )
    } else {
        error
    }
}

/// Outbound client for the dedicated worker listener. Never follows redirects.
#[derive(Clone)]
pub struct PullClient {
    base: Url,
    token: String,
    http: reqwest::Client,
}

impl PullClient {
    pub fn new(url: &str, token: &str) -> Result<Self> {
        let base = Url::parse(url)?;
        let host = base.host_str().unwrap_or_default();
        ensure!(
            ((base.scheme() == "https" && cfg!(feature = "tls") && host.ends_with(".ts.net"))
                || (base.scheme() == "http" && matches!(host, "127.0.0.1" | "[::1]")))
                && base.username().is_empty()
                && base.password().is_none()
                && base.path() == "/"
                && base.query().is_none()
                && base.fragment().is_none(),
            "pull endpoint requires Tailscale HTTPS with TLS enabled or numeric loopback HTTP"
        );
        ensure!(identifier(token), "invalid pull credential");
        let http = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(REQUEST_LIMIT)
            .build()?;
        Ok(Self {
            base,
            token: token.into(),
            http,
        })
    }

    async fn post<T: serde::de::DeserializeOwned>(
        &self,
        path: &str,
        body: &impl Serialize,
    ) -> Result<T> {
        let mut response = self
            .http
            .post(self.base.join(path)?)
            .bearer_auth(&self.token)
            .json(body)
            .send()
            .await?;
        if !response.status().is_success() {
            return Err(Refused(response.status()).into());
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            ensure!(
                bytes.len() + chunk.len() <= 16384,
                "oversized pull response"
            );
            bytes.extend_from_slice(&chunk);
        }
        Ok(serde_json::from_slice(&bytes)?)
    }

    /// A stable, non-secret name for the controller and credential, to scope
    /// local state. Job numbers and keys from another controller never match.
    pub(crate) fn identity(&self) -> String {
        use sha2::Digest;
        let digest = sha2::Sha256::new()
            .chain_update(b"buildpool-pull-scope/v1\0")
            .chain_update(self.base.as_str().as_bytes())
            .chain_update(b"\0")
            .chain_update(self.token.as_bytes())
            .finalize();
        crate::digest_hex(&digest)
    }

    pub async fn submit(&self, ticket: &LocalTicket) -> Result<i64> {
        self.post("/v1/local/submit", ticket)
            .await
            .map_err(|error| explain_refusal(ticket, error))
    }

    /// Asks something about the job that `ticket` was submitted for.
    async fn about<T: serde::de::DeserializeOwned>(
        &self,
        path: &str,
        ticket: &LocalTicket,
    ) -> Result<T> {
        self.post(path, ticket)
            .await
            .map_err(|error| match error.downcast_ref() {
                Some(Refused(reqwest::StatusCode::NOT_FOUND)) => {
                    error.context("the controller does not know this job")
                }
                _ => error,
            })
    }

    pub async fn status(&self, ticket: &LocalTicket) -> Result<String> {
        self.about("/v1/local/status", ticket).await
    }

    /// The job's state with the controller's outcome and error, which an
    /// older controller does not report.
    pub async fn local_status(&self, ticket: &LocalTicket) -> Result<LocalStatus> {
        let reply: StatusReply = self.about("/v1/local/status?detail=true", ticket).await?;
        Ok(reply.into())
    }

    pub async fn cancel(&self, ticket: &LocalTicket) -> Result<bool> {
        self.about("/v1/local/cancel", ticket).await
    }

    pub async fn poll(&self, poll: &Poll) -> Result<Option<Lease>> {
        let lease: Option<Lease> = self.post("/v1/worker/poll", poll).await?;
        if let Some(value) = &lease {
            ensure!(
                value.session == poll.session
                    && value.slot == poll.slot
                    && value.ticket.platform == poll.platform
                    && value.job_id > 0
                    && identifier(&value.token)
                    && identifier(&value.ticket.handle)
                    && identifier(&value.ticket.digest)
                    && value.remote.is_some() == poll.remote
                    && (value.egress.is_none() || value.ticket.egress.is_some()),
                "invalid assignment"
            );
        }
        Ok(lease)
    }

    pub async fn renew(&self, lease: &Lease) -> Result<bool> {
        self.post("/v1/worker/renew", lease).await
    }

    pub async fn complete(&self, completion: &Completion) -> Result<bool> {
        let path = "/v1/worker/complete";
        let path = match (completion.engine, completion.cut) {
            (None, None) => path.into(),
            (Some(fault), _) => format!("{path}?engine={}", fault.name()),
            (None, Some(cut)) => format!("{path}?ended={}", cut.name()),
        };
        self.post(&path, completion).await
    }
}
