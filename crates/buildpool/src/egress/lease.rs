//! Egress for AWS slots leased to pull agents. Workers' proxies trust only the
//! controller's key, so the controller signs a leased job's credentials. The
//! agent never holds the private key. It pins the controller's public key and
//! the workers' proxy in its own config, and checks each token against its
//! own spooled job before use. A controller therefore cannot widen a job's
//! hosts, substitute a key or redirect the proxy. What stays trusted: the
//! controller with that key, and each worker's bootstrap, which configures
//! its proxy to trust the key.
use super::{
    Attestation, Egress, JobEgress, ProxyAccess, access, canonical, expires_at, expiry_from, now,
    proxy_url,
};
use crate::{
    Network, Networks,
    config::{LeasedEgressSettings, instance_id},
    controller::pull::{EgressGrant, EgressRequest},
    egress_token,
};
use anyhow::{Context, Result, bail, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use ed25519_dalek::VerifyingKey;
use reqwest::Url;
use std::time::Duration;

/// Pull work is never retried, so a leased execution is always attempt 1.
const LEASED_ATTEMPT: u16 = 1;
/// How far the agent's clock may trail the controller's.
const CLOCK_SKEW: Duration = Duration::from_secs(60);
const MAX_TIMEOUT_MS: u64 = 86_400_000;
/// Time a leased job may spend between its claim and the start of its own time
/// limit: renewals, reading the spooled snapshot, waiting for a cold engine to
/// start, opening the session and checking the worker's network. The source
/// upload comes later and counts against the job's limit. Leased credentials
/// are signed at claim time, so they carry this on top of the job's timeout and
/// the usual grace. An agent clock that runs ahead takes its lead out of it.
pub(crate) const LEASED_SETUP: Duration = Duration::from_secs(15 * 60);

/// What a pull agent leasing AWS slots trusts for egress: the controller's
/// public key and the workers' proxy, both from the agent's own config.
#[derive(Debug)]
pub(crate) struct Pinned {
    proxy: Url,
    key: VerifyingKey,
}

impl Pinned {
    pub(crate) fn load(settings: &LeasedEgressSettings) -> Result<Self> {
        Ok(Self {
            proxy: proxy_url(&settings.proxy)?,
            key: public_key(&settings.public_key).context("invalid [leased_egress] public_key")?,
        })
    }
}

/// A standard base64 Ed25519 public key.
fn public_key(value: &str) -> Result<VerifyingKey> {
    let key: [u8; 32] = STANDARD
        .decode(value)
        .ok()
        .and_then(|bytes| bytes.try_into().ok())
        .context("invalid egress public key")?;
    VerifyingKey::from_bytes(&key).context("invalid egress public key")
}

fn allows_hosts(network: &Networks) -> bool {
    network.run != Network::None {} || network.build != Network::None {}
}

/// What a remote agent's ticket asks for, or `None` when the job allows no
/// hosts, so such tickets read exactly as before.
pub(crate) fn request(network: &Networks, timeout: Duration) -> Result<Option<EgressRequest>> {
    if !allows_hosts(network) {
        return Ok(None);
    }
    Ok(Some(EgressRequest {
        network: network.clone(),
        timeout_ms: u64::try_from(timeout.as_millis()).context("job timeout out of range")?,
    }))
}

impl EgressRequest {
    /// The controller's check of a ticket's request before it queues or signs it.
    pub(crate) fn validate(&self) -> Result<()> {
        self.network.validate()?;
        ensure!(
            allows_hosts(&self.network),
            "an egress request must allow hosts"
        );
        ensure!(
            (1..=MAX_TIMEOUT_MS).contains(&self.timeout_ms),
            "invalid egress request timeout"
        );
        Ok(())
    }
}

impl Egress {
    /// Signs one leased job's egress: exactly the hosts its ticket asked for
    /// per phase, the job's only attempt, bound to the leased EC2 `worker`. The
    /// tokens are valid from the claim for the job's timeout, the leased setup
    /// time and the usual grace, so signing again for a replayed poll does not
    /// extend them. `claimed` is the claim's time since the epoch. One in the
    /// future, after the clock was set back, counts as now.
    pub(crate) fn grant(
        &self,
        request: &EgressRequest,
        job: i64,
        worker: &str,
        claimed: Duration,
    ) -> Result<EgressGrant> {
        request.validate()?;
        let instance = worker
            .strip_prefix("ec2-")
            .filter(|id| instance_id(id))
            .context("leased worker is not an EC2 instance")?;
        let lifetime = Duration::from_millis(request.timeout_ms) + LEASED_SETUP;
        let expires_at = expiry_from(claimed.min(now()?), lifetime)?;
        let job = job.to_string();
        let sign = |network: &Network| match network {
            Network::Allow { hosts } => Some(self.sign(
                &canonical(hosts),
                &job,
                LEASED_ATTEMPT,
                expires_at,
                Some(instance),
            )),
            Network::None {} => None,
        };
        Ok(EgressGrant {
            proxy: self.proxy.to_string(),
            key: STANDARD.encode(self.key.verifying_key().as_bytes()),
            run: sign(&request.network.run),
            build: sign(&request.network.build),
        })
    }
}

/// Checks a grant against the job this agent is about to run and turns it
/// into proxy access. The grant must name the pinned key and proxy. Each
/// token must verify under that key, name this job and attempt, carry exactly
/// the job's hosts for its phase, last at least the job's timeout and the
/// usual grace from now, and expire no later than a claim made now could sign.
/// The proxy judges expiry by the worker's clock, so the grace stays whole to
/// absorb a difference between the clocks: setup may only use [`LEASED_SETUP`].
/// An agent clock more than a minute behind the controller's, or ahead of it by
/// the whole setup time, refuses every grant: it fails closed. The caller
/// checks again when setup is over. The worker's proxy must then attest the
/// same key before the job starts. A token that names a worker must name
/// `instance`, the EC2 instance this agent leased: any other worker's proxy
/// would refuse it in the middle of the job. Older controllers name none.
pub(crate) fn accept(
    grant: &EgressGrant,
    pinned: Option<&Pinned>,
    instance: &str,
    network: &Networks,
    job: &str,
    attempt: u16,
    timeout: Duration,
) -> Result<(JobEgress, Attestation)> {
    let Pinned { proxy, key } = pinned.context(
        "this agent has no [leased_egress] public_key, so it cannot check the \
         controller's egress authorization for jobs that allow hosts",
    )?;
    ensure!(
        public_key(&grant.key)? == *key,
        "the controller's egress key is not the [leased_egress] public_key this agent trusts"
    );
    ensure!(
        proxy_url(&grant.proxy)? == *proxy,
        "the controller named an egress proxy other than this agent's [leased_egress] proxy"
    );
    let now = now()?.as_secs();
    let earliest = expires_at(timeout)?;
    let latest = expires_at(timeout.saturating_add(LEASED_SETUP + CLOCK_SKEW))?;
    let phase = |network: &Network, token: Option<&String>| -> Result<Option<ProxyAccess>> {
        let (hosts, token) = match (network, token) {
            (Network::None {}, None) => return Ok(None),
            (Network::Allow { hosts }, Some(token)) => (canonical(hosts), token),
            _ => bail!("egress authorization does not match this job's networks"),
        };
        let claims = egress_token::verify(token, key, now)
            .map_err(anyhow::Error::new)
            .context("refusing the controller's egress authorization")?;
        ensure!(
            claims.job == job && claims.attempt == u32::from(attempt) && claims.hosts == hosts,
            "egress authorization does not match this job"
        );
        ensure!(
            claims.worker.as_deref().is_none_or(|id| id == instance),
            "egress authorization is for another worker than the one this job leased"
        );
        ensure!(
            claims.expires_at <= latest,
            "egress authorization outlives this job's timeout"
        );
        ensure!(
            claims.expires_at >= earliest,
            "egress authorization would lapse before this job's timeout: \
             setup took too long, or this agent's clock runs ahead of the controller's"
        );
        access(proxy, &hosts, token.clone()).map(Some)
    };
    let egress = JobEgress {
        run: phase(&network.run, grant.run.as_ref())?,
        build: phase(&network.build, grant.build.as_ref())?,
    };
    Ok((egress, Attestation::new(proxy, key)?))
}

#[cfg(test)]
mod tests;
