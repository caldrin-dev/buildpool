//! Egress for AWS slots leased to pull agents. Workers' proxies trust only the
//! controller's key, so the controller signs a leased job's credentials. The
//! agent checks them against its own spooled job before use, so a controller
//! cannot widen what the job reaches and the agent never holds the key.
use super::{
    Attestation, Egress, JobEgress, ProxyAccess, access, canonical, expires_at, proxy_url,
};
use crate::{
    Network, Networks,
    controller::pull::{EgressGrant, EgressRequest},
    egress_token,
};
use anyhow::{Context, Result, bail, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use ed25519_dalek::VerifyingKey;
use std::time::Duration;

/// Pull work is never retried, so a leased execution is always attempt 1.
const LEASED_ATTEMPT: u16 = 1;
/// How far the agent's clock may trail the controller's.
const CLOCK_SKEW: Duration = Duration::from_secs(60);
const MAX_TIMEOUT_MS: u64 = 86_400_000;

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
    /// per phase, the job's only attempt, valid for its timeout plus the usual
    /// grace from now.
    pub(crate) fn grant(&self, request: &EgressRequest, job: i64) -> Result<EgressGrant> {
        request.validate()?;
        let expires_at = expires_at(Duration::from_millis(request.timeout_ms))?;
        let job = job.to_string();
        let sign = |network: &Network| match network {
            Network::Allow { hosts } => {
                Some(self.sign(&canonical(hosts), &job, LEASED_ATTEMPT, expires_at))
            }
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
/// into proxy access. Each token must verify under the grant's key, name this
/// job and attempt, carry exactly the job's hosts for its phase, and expire no
/// later than the job's own timeout allows. The worker's proxy must then
/// attest the same key before the job starts.
pub(crate) fn accept(
    grant: &EgressGrant,
    network: &Networks,
    job: &str,
    attempt: u16,
    timeout: Duration,
) -> Result<(JobEgress, Attestation)> {
    let proxy = proxy_url(&grant.proxy)?;
    let key: [u8; 32] = STANDARD
        .decode(&grant.key)
        .ok()
        .and_then(|bytes| bytes.try_into().ok())
        .context("invalid egress public key")?;
    let key = VerifyingKey::from_bytes(&key).context("invalid egress public key")?;
    let now = egress_token::unix_now()
        .context("the system clock reads before the Unix epoch")?
        .as_secs();
    let latest = expires_at(timeout.saturating_add(CLOCK_SKEW))?;
    let phase = |network: &Network, token: Option<&String>| -> Result<Option<ProxyAccess>> {
        let (hosts, token) = match (network, token) {
            (Network::None {}, None) => return Ok(None),
            (Network::Allow { hosts }, Some(token)) => (canonical(hosts), token),
            _ => bail!("egress authorization does not match this job's networks"),
        };
        let claims = egress_token::verify(token, &key, now)
            .map_err(anyhow::Error::new)
            .context("refusing the controller's egress authorization")?;
        ensure!(
            claims.job == job && claims.attempt == u32::from(attempt) && claims.hosts == hosts,
            "egress authorization does not match this job"
        );
        ensure!(
            claims.expires_at <= latest,
            "egress authorization outlives this job's timeout"
        );
        access(&proxy, &hosts, token.clone()).map(Some)
    };
    let egress = JobEgress {
        run: phase(&network.run, grant.run.as_ref())?,
        build: phase(&network.build, grant.build.as_ref())?,
    };
    Ok((egress, Attestation::new(&proxy, &key)?))
}

#[cfg(test)]
mod tests;
