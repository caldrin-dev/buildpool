//! Run-scoped operations for a private Buildpool CI gateway.
use super::Client;
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::num::NonZeroU64;

#[derive(Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Target {
    Pr(NonZeroU64),
    Branch(String),
    Run(NonZeroU64),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    Queued,
    Running,
    Cancelling,
    Cancelled,
    Succeeded,
    Failed,
    Interrupted,
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Run {
    pub repository: String,
    pub run: NonZeroU64,
    pub revision: String,
    pub status: State,
    pub jobs: Vec<Check>,
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Check {
    pub name: String,
    pub job: Option<NonZeroU64>,
    pub status: State,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    Retry,
    Cancel,
}

impl Client {
    /// Require a dedicated private gateway. Local HTTP is for loopback testing.
    pub fn ci_gateway(server: &str, token: String) -> Result<Self> {
        let url = reqwest::Url::parse(server)?;
        let host = url.host_str().unwrap_or_default();
        ensure!(
            (url.scheme() == "https" && host.ends_with(".ts.net"))
                || (url.scheme() == "http" && matches!(host, "127.0.0.1" | "[::1]")),
            "CI requires a Tailscale HTTPS or numeric loopback HTTP endpoint"
        );
        ensure!(
            token.len() == 64
                && token
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()),
            "invalid CI credential"
        );
        Self::new(server, token)
    }

    /// Resolve the latest run once. Use Target::Run for subsequent reads.
    pub async fn ci_status(&self, repository: &str, target: &Target) -> Result<Run> {
        let mut parts = repository.split('/');
        ensure!(
            parts.clone().count() == 2
                && parts.all(|p| !p.is_empty()
                    && !matches!(p, "." | "..")
                    && p.bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"-._".contains(&b))),
            "invalid repository"
        );
        let body = serde_json::json!({"repository":repository,"target":target});
        let run: Run = self
            .request(reqwest::Method::POST, "/v1/ci/status", Some(&body))
            .await?;
        ensure!(
            run.repository.eq_ignore_ascii_case(repository)
                && !matches!(target,Target::Run(id) if *id != run.run)
                && run.revision.len() == 40
                && run.revision.bytes().all(|b| b.is_ascii_hexdigit()),
            "unexpected CI run identity"
        );
        Ok(run)
    }

    /// Send the observed identity so the gateway can reject stale actions.
    pub async fn ci_action(&self, run: &Run, action: Action) -> Result<Run> {
        let body = serde_json::json!({"repository":run.repository,"run":run.run,"revision":run.revision,"action":action});
        let updated: Run = self
            .request(reqwest::Method::POST, "/v1/ci/action", Some(&body))
            .await?;
        ensure!(
            updated.repository == run.repository
                && updated.revision == run.revision
                && match action {
                    Action::Cancel => updated.run == run.run,
                    Action::Retry => updated.run != run.run,
                },
            "unexpected CI action receipt"
        );
        Ok(updated)
    }
}
