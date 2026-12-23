//! What a job's session may reach, decided before anything opens one.
use super::Pool;
use crate::controller::pull::EgressGrant;
use crate::egress::{self, Attestation, JobEgress};
use crate::{Job, Network};
use anyhow::{Context, Result, ensure};
use std::time::Duration;

impl Pool {
    /// The job's egress access and what the worker's proxy must attest: from
    /// the controller's grant for a leased job, otherwise from this pool's own
    /// signer. Fails rather than let allowed hosts be silently unreachable.
    /// `worker` is the name of the worker the job runs on; a leased job's is
    /// its EC2 instance.
    pub(super) fn authorize(
        &self,
        granted: Option<&EgressGrant>,
        worker: &str,
        job: &Job,
        job_id: &str,
        attempt: u16,
        job_timeout: Duration,
    ) -> Result<(JobEgress, Option<Attestation>)> {
        let (authorization, attestation) = match (granted, &self.egress) {
            (Some(grant), _) => {
                let (authorization, attestation) = egress::accept(
                    grant,
                    self.leased_egress.as_ref(),
                    worker
                        .strip_prefix("ec2-")
                        .context("leased worker is not an EC2 instance")?,
                    &job.network,
                    job_id,
                    attempt,
                    job_timeout,
                )?;
                (authorization, Some(attestation))
            }
            (None, Some(egress)) => (
                egress.issue(&job.network, job_id, attempt, job_timeout)?,
                Some(egress.attestation().clone()),
            ),
            (None, None) => (JobEgress::default(), None),
        };
        ensure!(
            authorization.run.is_some() == (job.network.run != Network::None {})
                && authorization.build.is_some() == (job.network.build != Network::None {}),
            "no egress authorization for this job's allowed hosts"
        );
        Ok((authorization, attestation))
    }
}
