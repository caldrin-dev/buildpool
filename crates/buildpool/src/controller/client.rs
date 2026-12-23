use super::{
    ControllerCapacity, ControllerConfig, ControllerMaintenance, JobTimings, JobView,
    StorageSubmission, Submission, WorkerDrainVerification, WorkerMaintenance,
    WorkerRuntimeObservation, WorkerRuntimePlan, WorkerRuntimeRollout,
    protocol::valid_submission_key,
};
use crate::{Attempt, JobResult, Stats, config::valid_name};
use anyhow::{Context, Result, ensure};
use reqwest::{Method, StatusCode, Url};
use serde::{Serialize, de::DeserializeOwned};
use std::{fmt, num::NonZeroU32};

/// A controller's non-success reply.
#[derive(Debug)]
pub(super) struct HttpError {
    pub(super) status: StatusCode,
    message: String,
}

impl fmt::Display for HttpError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}: {}", self.status, self.message)
    }
}

impl std::error::Error for HttpError {}

/// Whether the key of a submission belongs to a different one.
#[cfg(feature = "engine")]
pub(super) fn conflict(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<HttpError>()
        .is_some_and(|failure| failure.status == StatusCode::CONFLICT)
}

pub struct Client {
    url: Url,
    token: String,
    http: reqwest::Client,
}

impl Client {
    pub fn new(server: &str, token: String) -> Result<Self> {
        let url = Url::parse(server).context("parsing controller URL")?;
        let loopback = match url.host() {
            Some(url_host) => matches!(
                url_host.to_string().as_str(),
                "127.0.0.1" | "[::1]" | "localhost"
            ),
            None => false,
        };
        ensure!(
            url.scheme() == "https" || (url.scheme() == "http" && loopback),
            "controller URL must use HTTPS or loopback HTTP"
        );
        ensure!(
            cfg!(feature = "tls") || url.scheme() != "https",
            "this build of the Buildpool client has no TLS; use http://127.0.0.1 or enable the tls feature"
        );
        ensure!(
            url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none()
                && url.path() == "/",
            "controller URL must contain only a scheme and address"
        );
        let http = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(std::time::Duration::from_secs(20))
            .build()?;
        Ok(Self { url, token, http })
    }

    pub(super) async fn request<T: DeserializeOwned>(
        &self,
        method: Method,
        endpoint: &str,
        body: Option<&impl Serialize>,
    ) -> Result<T> {
        self.request_with_key(method, endpoint, body, None).await
    }

    async fn request_with_key<T: DeserializeOwned>(
        &self,
        method: Method,
        endpoint: &str,
        body: Option<&impl Serialize>,
        key: Option<&str>,
    ) -> Result<T> {
        let request = self
            .http
            .request(method, self.url.join(endpoint)?)
            .bearer_auth(&self.token);
        let request = match body {
            Some(body) => request.json(body),
            None => request,
        };
        let request = if let Some(key) = key {
            ensure!(valid_submission_key(key), "invalid idempotency key");
            request.header("idempotency-key", key)
        } else {
            request
        };
        let response = request
            .send()
            .await
            .context("connecting to Buildpool controller")?;
        let status = response.status();
        if !status.is_success() {
            let payload = response
                .json::<serde_json::Value>()
                .await
                .unwrap_or_default();
            let message = payload
                .get("error")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("controller request failed");
            return Err(HttpError {
                status,
                message: message.into(),
            }
            .into());
        }
        // Unlike a reply that was cut short, one that is not what was asked for
        // is an answer, and repeating the request would not change it.
        let body = response.bytes().await?;
        serde_json::from_slice(&body).context("reading the reply of the Buildpool controller")
    }

    pub async fn submit(&self, job: &Submission) -> Result<JobView> {
        self.request(Method::POST, "/v1/jobs", Some(job)).await
    }

    pub async fn submit_storage(&self, job: &StorageSubmission) -> Result<JobView> {
        self.request(Method::POST, "/v1/storage-jobs", Some(job))
            .await
    }

    /// Detect whether the server supports safe submission replay.
    pub async fn supports_submission_replay(&self) -> Result<bool> {
        match self
            .request(Method::GET, "/v1/submissions", None::<&()>)
            .await
        {
            Err(error)
                if error
                    .downcast_ref::<HttpError>()
                    .is_some_and(|failure| failure.status == StatusCode::NOT_FOUND) =>
            {
                Ok(false)
            }
            result => result,
        }
    }

    /// Submit or recover the job created by an earlier identical workspace request.
    pub async fn submit_with_key(&self, job: &Submission, key: &str) -> Result<JobView> {
        self.request_with_key(
            Method::POST,
            "/v1/submissions/workspace",
            Some(job),
            Some(key),
        )
        .await
    }

    /// Submit or recover the job created by an earlier identical storage request.
    pub async fn submit_storage_with_key(
        &self,
        job: &StorageSubmission,
        key: &str,
    ) -> Result<JobView> {
        self.request_with_key(
            Method::POST,
            "/v1/submissions/storage",
            Some(job),
            Some(key),
        )
        .await
    }

    /// The job that an earlier submission with this key created, if any.
    pub async fn submission(&self, key: &str) -> Result<Option<JobView>> {
        self.request(Method::GET, &submission_endpoint(key)?, None::<&()>)
            .await
    }

    /// Cancel the job that a submission with this key created, and return it.
    /// If there is none, the controller refuses every later one with this key.
    pub async fn cancel_submission(&self, key: &str) -> Result<Option<JobView>> {
        self.request(Method::DELETE, &submission_endpoint(key)?, None::<&()>)
            .await
    }

    pub async fn list(&self, before: Option<i64>, limit: u32) -> Result<Vec<JobView>> {
        let endpoint = match before {
            Some(before) => format!("/v1/jobs?before={before}&limit={limit}"),
            None => format!("/v1/jobs?limit={limit}"),
        };
        self.request(Method::GET, &endpoint, None::<&()>).await
    }

    pub async fn logs(&self, id: i64, after: i64) -> Result<super::LogPage> {
        self.request(
            Method::GET,
            &format!("/v1/jobs/{id}/logs?after={after}"),
            None::<&()>,
        )
        .await
    }

    pub async fn job(&self, id: i64) -> Result<JobView> {
        self.request(Method::GET, &format!("/v1/jobs/{id}"), None::<&()>)
            .await
    }

    pub async fn cancel(&self, id: i64) -> Result<JobView> {
        self.request(Method::DELETE, &format!("/v1/jobs/{id}"), None::<&()>)
            .await
    }

    pub async fn result(&self, id: i64) -> Result<JobResult> {
        self.request(Method::GET, &format!("/v1/jobs/{id}/result"), None::<&()>)
            .await
    }

    pub async fn storage_result(&self, id: i64) -> Result<super::StorageResult> {
        self.request(Method::GET, &format!("/v1/jobs/{id}/result"), None::<&()>)
            .await
    }

    pub async fn attempts(&self, id: i64) -> Result<Vec<Attempt>> {
        self.request(Method::GET, &format!("/v1/jobs/{id}/attempts"), None::<&()>)
            .await
    }

    pub async fn timings(&self, id: i64) -> Result<JobTimings> {
        self.request(Method::GET, &format!("/v1/jobs/{id}/timings"), None::<&()>)
            .await
    }

    pub async fn stats(&self, since_seconds: u64) -> Result<Stats> {
        self.request(
            Method::GET,
            &format!("/v1/stats?since_seconds={since_seconds}"),
            None::<&()>,
        )
        .await
    }

    pub async fn capacity(&self) -> Result<ControllerCapacity> {
        self.request(Method::GET, "/v1/capacity", None::<&()>).await
    }

    pub async fn replace_capacity(
        &self,
        capacity: &ControllerCapacity,
    ) -> Result<ControllerCapacity> {
        self.request(Method::PUT, "/v1/capacity", Some(capacity))
            .await
    }

    pub async fn config(&self) -> Result<ControllerConfig> {
        self.request(Method::GET, "/v1/config", None::<&()>).await
    }

    pub async fn replace_config(&self, config: &ControllerConfig) -> Result<ControllerConfig> {
        self.request(Method::PUT, "/v1/config", Some(config)).await
    }

    /// Read deployment status using a client created with the maintenance token.
    pub async fn maintenance(&self) -> Result<ControllerMaintenance> {
        self.request(Method::GET, "/v1/maintenance", None::<&()>)
            .await
    }

    /// Pause new claims for this deployment generation.
    pub async fn pause(&self, generation: NonZeroU32) -> Result<ControllerMaintenance> {
        self.request(
            Method::PUT,
            &format!("/v1/maintenance/{generation}"),
            None::<&()>,
        )
        .await
    }

    /// Resume claims after completing or deferring this deployment generation.
    pub async fn resume(&self, generation: NonZeroU32) -> Result<ControllerMaintenance> {
        self.request(
            Method::DELETE,
            &format!("/v1/maintenance/{generation}"),
            None::<&()>,
        )
        .await
    }

    /// Inspect a worker's deployment pause and provider state.
    pub async fn worker_maintenance(&self, worker: &str) -> Result<WorkerMaintenance> {
        self.worker_maintenance_request(Method::GET, worker, None)
            .await
    }

    /// Start draining an individual worker under a deployment generation.
    pub async fn pause_worker(
        &self,
        worker: &str,
        generation: NonZeroU32,
    ) -> Result<WorkerMaintenance> {
        self.worker_maintenance_request(Method::PUT, worker, Some(generation))
            .await
    }

    /// Remove this deployment's pause after independently verifying worker readiness.
    pub async fn resume_worker(
        &self,
        worker: &str,
        generation: NonZeroU32,
    ) -> Result<WorkerMaintenance> {
        self.worker_maintenance_request(Method::DELETE, worker, Some(generation))
            .await
    }

    /// Read the runtime pin and drain state of this worker generation.
    pub async fn worker_runtime_rollout(
        &self,
        worker: &str,
        generation: NonZeroU32,
    ) -> Result<WorkerRuntimeRollout> {
        let endpoint = worker_runtime_endpoint(worker, generation)?;
        self.request(Method::GET, &endpoint, None::<&()>).await
    }

    /// Begin a worker drain pinned to the exact old and new runtime identities.
    pub async fn begin_worker_runtime_rollout(
        &self,
        worker: &str,
        generation: NonZeroU32,
        plan: &WorkerRuntimePlan,
    ) -> Result<WorkerRuntimeRollout> {
        let endpoint = worker_runtime_endpoint(worker, generation)?;
        self.request(Method::PUT, &endpoint, Some(plan)).await
    }

    /// Reopen worker admission using the result of the operator's live readiness probe.
    pub async fn finish_worker_runtime_rollout(
        &self,
        worker: &str,
        generation: NonZeroU32,
        observation: &WorkerRuntimeObservation,
    ) -> Result<WorkerRuntimeRollout> {
        let endpoint = worker_runtime_endpoint(worker, generation)?;
        self.request(Method::POST, &endpoint, Some(observation))
            .await
    }

    /// Record independent evidence that no abandoned work remains on the worker.
    pub async fn verify_worker_runtime_drain(
        &self,
        worker: &str,
        generation: NonZeroU32,
        verification: &WorkerDrainVerification,
    ) -> Result<WorkerRuntimeRollout> {
        let endpoint = worker_runtime_endpoint(worker, generation)? + "/drain";
        self.request(Method::POST, &endpoint, Some(verification))
            .await
    }

    async fn worker_maintenance_request(
        &self,
        method: Method,
        worker: &str,
        generation: Option<NonZeroU32>,
    ) -> Result<WorkerMaintenance> {
        ensure!(
            valid_name(worker.strip_prefix("pull:").unwrap_or(worker)),
            "invalid worker name"
        );
        let endpoint = match generation {
            Some(generation) => format!("/v1/maintenance/workers/{worker}/{generation}"),
            None => format!("/v1/maintenance/workers/{worker}"),
        };
        self.request(method, &endpoint, None::<&()>).await
    }
}

fn submission_endpoint(key: &str) -> Result<String> {
    ensure!(valid_submission_key(key), "invalid idempotency key");
    Ok(format!("/v1/submissions/job/{key}"))
}

fn worker_runtime_endpoint(worker: &str, generation: NonZeroU32) -> Result<String> {
    ensure!(valid_name(worker), "invalid worker name");
    Ok(format!(
        "/v1/maintenance/workers/{worker}/{generation}/runtime"
    ))
}

#[cfg(test)]
mod tests {
    use super::Client;

    #[cfg(not(feature = "tls"))]
    #[test]
    fn client_without_tls_refuses_an_https_server() {
        let error = Client::new("https://controller.example.com", "token".into())
            .err()
            .expect("https must be refused without the tls feature");
        assert!(error.to_string().contains("has no TLS"), "{error}");
    }

    #[cfg(feature = "tls")]
    #[test]
    fn client_with_tls_accepts_an_https_server() {
        assert!(Client::new("https://controller.example.com", "token".into()).is_ok());
    }

    #[test]
    fn client_accepts_a_loopback_http_server() {
        assert!(Client::new("http://127.0.0.1:8080", "token".into()).is_ok());
    }
}
