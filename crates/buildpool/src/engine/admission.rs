use super::{Connected, Pool};
use crate::aws::Tunnel;
use crate::dagger::Session;
use crate::egress::JobEgress;
use crate::fleet::{self, Candidate, Target};
use crate::queue::{Request, Ticket, milliseconds};
use crate::slots::Slot;
use crate::source_files::SourceFiles;
use crate::{Job, Market, Provider};
use anyhow::{Context, Result, bail, ensure};
use futures::{StreamExt, stream};
use std::{collections::HashMap, time::Duration};
use tokio::time::{Instant, sleep_until, timeout};

const STATIC_CONNECTION_TIMEOUT: Duration = Duration::from_secs(12);
const MANAGED_CONNECTION_TIMEOUT: Duration = Duration::from_secs(25);
// The isolation probes have a bounded, spaced retry for rate-limited rejects.
const NETWORK_ADMISSION_TIMEOUT: Duration = Duration::from_secs(30);
const ADMISSION_WITH_FALLBACK_TIMEOUT: Duration = Duration::from_secs(15);

impl Pool {
    pub(super) async fn acquire(
        &self,
        job: &Job,
        ticket: &Ticket,
        attempt: u16,
        wait: Duration,
        job_timeout: Duration,
        storage: bool,
    ) -> Result<Connected> {
        let request = &ticket.request;
        let spot_first = self
            .config
            .aws
            .as_ref()
            .is_some_and(|config| fleet::spot_first(config, request));
        let candidates: Vec<Candidate> = self
            .workers()
            .iter()
            .cloned()
            .map(|worker| Candidate {
                worker,
                target: None,
            })
            .filter(|candidate| matches_request(candidate, request, spot_first))
            .filter(|candidate| candidate.worker.platform != "darwin/arm64"
                || matches!(&job.container, crate::ContainerSource::Image(image)
                    if candidate.worker.engine.as_deref().and_then(|e| e.strip_prefix("tart://")) == Some(image.as_str())))
            .collect();
        let managed = self
            .config
            .aws
            .as_ref()
            .is_some_and(|config| fleet::supports(config, request));
        ensure!(
            !candidates.is_empty() || managed,
            "no configured worker matches {} and the selected provider and market",
            request.platform
        );
        let passes: &[bool] = if spot_first { &[true, false] } else { &[false] };
        let mut cloud = Vec::new();
        let deadline = Instant::now()
            .checked_add(if wait.is_zero() {
                STATIC_CONNECTION_TIMEOUT + NETWORK_ADMISSION_TIMEOUT
            } else {
                wait
            })
            .context("slot wait is too long")?;
        let mut errors = HashMap::new();
        let mut slot_errors: HashMap<String, HashMap<u16, (Instant, String)>> = HashMap::new();
        let mut cloud_problem = None;
        let mut refresh = spot_first;
        loop {
            let mut new_slot_failure = false;
            if managed && refresh {
                match timeout(
                    deadline.saturating_duration_since(Instant::now()),
                    self.cloud_candidates(),
                )
                .await
                {
                    Ok(Ok(ready)) => {
                        cloud = ready;
                        cloud_problem = None;
                    }
                    Ok(Err(error)) => cloud_problem = Some(format!("{error:#}")),
                    Err(_) => cloud_problem = Some("AWS inventory refresh timed out".into()),
                }
            }
            for &spot_pass in passes {
                let now = Instant::now();
                let eligible: Vec<_> = candidates
                    .iter()
                    .chain(&cloud)
                    .filter(|candidate| {
                        matches_request(candidate, request, spot_first)
                            && (!spot_first || spot_pass == is_spot(candidate))
                            && errors
                                .get(&candidate.worker.name)
                                .is_none_or(|(until, _)| now >= *until)
                    })
                    .map(|candidate| {
                        let excluded: Vec<_> = slot_errors
                            .get(&candidate.worker.name)
                            .into_iter()
                            .flat_map(|failures| failures.keys().copied())
                            .collect();
                        (candidate, excluded)
                    })
                    .collect();
                // Preserve first-ready placement when the remaining deadline is
                // too short to make two separate admission attempts.
                let trial_count = u32::try_from(eligible.len()).unwrap_or(u32::MAX);
                let sequential_budget = ADMISSION_WITH_FALLBACK_TIMEOUT.saturating_mul(trial_count);
                let remaining = deadline.saturating_duration_since(now);
                let speculative = wait.is_zero() || remaining < sequential_budget;
                let parallelism = if speculative { 8 } else { 1 };
                let probes = stream::iter(eligible.iter().enumerate())
                    .map(|(index, (candidate, excluded))| {
                        let candidate = *candidate;
                        let alternatives = &eligible[index + 1..];
                        async move {
                            let resource_worker = candidate
                                .target
                                .as_ref()
                                .is_some_and(|target| target.slot_resources.is_some());
                            let fleet = candidate
                                .target
                                .as_ref()
                                .and_then(|target| target.fleet.as_ref());
                            let slot = if let Some(fleet) = fleet {
                                self.slots.try_acquire_for_worker(
                                    &candidate.worker,
                                    if resource_worker { excluded } else { &[] },
                                    Some(fleet),
                                )?
                            } else if resource_worker {
                                self.slots
                                    .try_acquire_excluding(&candidate.worker, excluded)?
                            } else {
                                self.slots.try_acquire(&candidate.worker)?
                            };
                            let Some(slot) = slot else {
                                return Ok(None);
                            };
                            let failed_slot = resource_worker.then_some(slot.number);
                            let mut budget = deadline.saturating_duration_since(Instant::now());
                            if resource_worker
                                && excluded.len() + 1 < usize::from(candidate.worker.slots.get())
                            {
                                budget = budget.min(ADMISSION_WITH_FALLBACK_TIMEOUT);
                            }
                            if !speculative {
                                for (other, _) in alternatives {
                                    let worker = &other.worker;
                                    let free = self.slots.occupied(worker)?
                                        < u32::from(worker.slots.get());
                                    if free && !self.slots.worker_flags(&worker.name)?.0 {
                                        budget = budget.min(ADMISSION_WITH_FALLBACK_TIMEOUT);
                                        break;
                                    }
                                }
                            }
                            let connected = timeout(
                                budget,
                                self.connect(
                                    slot,
                                    candidate.target.clone(),
                                    job,
                                    &ticket.id,
                                    attempt,
                                    (job_timeout, storage),
                                ),
                            )
                            .await
                            .context("worker readiness timed out")
                            .and_then(|result| result);
                            Ok::<_, anyhow::Error>(Some((
                                &candidate.worker.name,
                                failed_slot,
                                connected,
                            )))
                        }
                    })
                    .buffer_unordered(parallelism);
                tokio::pin!(probes);
                while let Some(result) = probes.next().await {
                    let Some((name, failed_slot, connected)) = result? else {
                        continue;
                    };
                    match connected {
                        Ok(ready) => {
                            // A notice can arrive while the engine connection is opening.
                            if !self.slots.worker_flags(&ready.slot.worker.name)?.0 {
                                return Ok(ready);
                            }
                        }
                        Err(error) => {
                            let failure = (
                                Instant::now() + Duration::from_secs(5),
                                format!("{error:#}"),
                            );
                            if let Some(number) = failed_slot {
                                slot_errors
                                    .entry(name.clone())
                                    .or_default()
                                    .insert(number, failure);
                                new_slot_failure = true;
                            } else {
                                errors.insert(name.clone(), failure);
                            }
                        }
                    }
                }
            }
            let now = Instant::now();
            if now >= deadline || (wait.is_zero() && (refresh || !managed) && !new_slot_failure) {
                break;
            }
            if !wait.is_zero() && (refresh || !managed) && !new_slot_failure {
                // A pass with no new failures found no untried free slot.
                // Retry an exhausted worker after even its last failure cools.
                slot_errors.retain(|_, failures| failures.values().any(|(until, _)| now < *until));
                sleep_until((now + Duration::from_secs(1)).min(deadline)).await;
            }
            refresh = true;
        }
        let mut detail: Vec<String> = errors
            .into_iter()
            .map(|(name, (_, error))| format!("{name}: {error}"))
            .collect();
        detail.extend(slot_errors.into_iter().flat_map(|(name, slots)| {
            slots
                .into_iter()
                .map(move |(number, (_, error))| format!("{name} slot {number}: {error}"))
        }));
        detail.sort();
        detail.extend(cloud_problem);
        if detail.is_empty() {
            if spot_first && request.provider == Some(Provider::Aws) {
                bail!(
                    "no ready Spot or eligible On-Demand fallback slot for {}",
                    request.platform
                );
            }
            bail!("no ready free slot for {}", request.platform);
        }
        bail!(
            "no available worker for {} ({})",
            request.platform,
            detail.join("; ")
        )
    }

    pub(super) async fn connect(
        &self,
        mut slot: Slot,
        target: Option<Target>,
        job: &Job,
        job_id: &str,
        attempt: u16,
        (job_timeout, storage): (Duration, bool),
    ) -> Result<Connected> {
        let start = Instant::now();
        if slot.worker.platform == "darwin/arm64" {
            ensure!(
                target.is_none() && !storage,
                "Tart requires a local submission"
            );
            super::tart::ready(&slot.worker).await?;
            return Ok(Connected {
                session: None,
                _tunnel: None,
                slot,
                target,
                connection_ms: milliseconds(start.elapsed()),
                dagger_session_ms: None,
                network_checks_ms: None,
            });
        }
        let readiness = self
            .readiness
            .as_ref()
            .filter(|r| target.is_none() && r.matches(&slot.worker))
            .map(|r| r.socket_id().map(|id| (r, id)))
            .transpose()?;
        let connection_timeout = if target.is_some() {
            MANAGED_CONNECTION_TIMEOUT
        } else {
            STATIC_CONNECTION_TIMEOUT
        };
        let (session, tunnel, verify_proxy, dagger_session_ms) =
            timeout(connection_timeout, async {
                let mut tunnel = None;
                if let Some(target) = &target {
                    let aws = self
                        .config
                        .aws
                        .as_ref()
                        .context("AWS worker without AWS configuration")?;
                    let port = target.engine_port(slot.number)?;
                    if let Some(suffix) = &aws.tailscale_dns_suffix {
                        slot.worker.engine =
                            Some(format!("tcp://buildpool-{}.{suffix}:{port}", target.id));
                    } else {
                        let session = Tunnel::open(aws, &target.id, port.try_into()?).await?;
                        slot.worker.engine = Some(session.endpoint.clone());
                        tunnel = Some(session);
                    }
                }
                let authorization = self.egress.as_ref().map_or_else(
                    || Ok(JobEgress::default()),
                    |egress| egress.issue(&job.network, job_id, attempt, job_timeout),
                )?;
                let verify_proxy = storage || authorization.needs_proxy();
                let session_start = Instant::now();
                let session = Session::open(
                    &self.dagger,
                    &slot.worker,
                    &job.source,
                    job_id,
                    attempt,
                    authorization,
                    self.source_files.as_ref().map(SourceFiles::client_state),
                )
                .await?;
                Ok::<_, anyhow::Error>((
                    session,
                    tunnel,
                    verify_proxy,
                    milliseconds(session_start.elapsed()),
                ))
            })
            .await
            .context("engine connection timed out")??;
        let checks_start = Instant::now();
        timeout(NETWORK_ADMISSION_TIMEOUT, async {
            let resources = target.as_ref().and_then(|target| target.slot_resources);
            if let Some(resources) = resources {
                session.verify_slot_profile(slot.number, resources).await?;
            }
            if readiness.is_none() {
                session.probe_isolation(&slot.worker, resources).await?;
            }
            if verify_proxy {
                let egress = self.egress.as_ref().context("egress signer missing")?;
                session.probe_proxy(&slot.worker, egress).await?;
            }
            if let Some((ready, socket)) = readiness {
                ready.admit(socket).await?;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await
        .context("worker network admission timed out")??;
        Ok(Connected {
            session: Some(session),
            _tunnel: tunnel,
            slot,
            target,
            connection_ms: milliseconds(start.elapsed()),
            dagger_session_ms: Some(dagger_session_ms),
            network_checks_ms: Some(milliseconds(checks_start.elapsed())),
        })
    }
}

fn is_spot(candidate: &Candidate) -> bool {
    candidate
        .target
        .as_ref()
        .is_some_and(|target| target.market == Market::Spot)
}

fn matches_request(candidate: &Candidate, request: &Request, spot_first: bool) -> bool {
    let worker = &candidate.worker;
    if worker.platform != request.platform
        || request
            .provider
            .is_some_and(|provider| provider != worker.provider)
    {
        return false;
    }
    match candidate.target.as_ref() {
        Some(target) if target.market == Market::Spot => request.spot,
        target if worker.provider == Provider::Aws => fleet::allows_on_demand(
            request,
            spot_first,
            target.and_then(|target| target.fallback_after_seconds),
        ),
        _ => true,
    }
}
