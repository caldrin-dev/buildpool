//! Opaque local job tickets and outbound execution leases.
use serde::{Deserialize, Serialize};

/// Worker must stop before this interval has elapsed since its last acknowledged request began.
pub const LEASE_MS: u64 = 30_000;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct LocalTicket {
    pub handle: String,
    pub digest: String,
    pub platform: String,
    pub wait_ms: u64,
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
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Completion {
    pub lease: Lease,
    pub exit_code: Option<u8>,
    pub timing: crate::Timing,
}

use anyhow::{Result, ensure};
use reqwest::Url;

pub(crate) fn identifier(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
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
            .timeout(std::time::Duration::from_secs(5))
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
        ensure!(
            response.status().is_success(),
            "pull request failed ({})",
            response.status()
        );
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
        self.post("/v1/local/submit", ticket).await
    }

    pub async fn status(&self, ticket: &LocalTicket) -> Result<String> {
        self.post("/v1/local/status", ticket).await
    }

    pub async fn cancel(&self, ticket: &LocalTicket) -> Result<bool> {
        self.post("/v1/local/cancel", ticket).await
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
                    && value.remote.is_some() == poll.remote,
                "invalid assignment"
            );
        }
        Ok(lease)
    }

    pub async fn renew(&self, lease: &Lease) -> Result<bool> {
        self.post("/v1/worker/renew", lease).await
    }

    pub async fn complete(&self, completion: &Completion) -> Result<bool> {
        self.post("/v1/worker/complete", completion).await
    }
}
