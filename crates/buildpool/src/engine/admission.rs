use super::{
    Connected, Pool,
    line::{Avoid, Grant, Need, Place},
};
use crate::aws::Tunnel;
use crate::config::{AwsConfig, Transport};
use crate::controller::is_locked;
use crate::controller::pull::EgressGrant;
use crate::dagger::Session;
use crate::fleet::{self, Candidate, Target};
use crate::queue::{Request, Ticket, milliseconds};
use crate::slots::Slot;
use crate::source_files::SourceFiles;
use crate::{Job, Market, Provider};
use anyhow::{Context, Result, bail, ensure};
use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};
use tokio::time::{Instant, sleep, sleep_until, timeout, timeout_at};

const STATIC_CONNECTION_TIMEOUT: Duration = Duration::from_secs(12);
const MANAGED_CONNECTION_TIMEOUT: Duration = Duration::from_secs(25);
// The isolation probes have a bounded, spaced retry for rate-limited rejects.
const NETWORK_ADMISSION_TIMEOUT: Duration = Duration::from_secs(30);
const ADMISSION_WITH_FALLBACK_TIMEOUT: Duration = Duration::from_secs(15);
/// How long a job that does not wait for a slot may take to connect to one.
const IMMEDIATE_ADMISSION_TIMEOUT: Duration =
    STATIC_CONNECTION_TIMEOUT.saturating_add(NETWORK_ADMISSION_TIMEOUT);
// Leased egress credentials outlast the job timeout by the setup budget. It must
// cover every wait of a leased job before its own time starts.
const _: () = assert!(
    super::start::LIMIT.as_secs()
        + MANAGED_CONNECTION_TIMEOUT.as_secs()
        + super::occupancy::LIMIT.as_secs()
        + 2 * NETWORK_ADMISSION_TIMEOUT.as_secs()
        <= crate::egress::LEASED_SETUP.as_secs()
);

impl Pool {
    /// Looks for a slot. No pull job can start until this returns, so the two
    /// together stay within the controller's job limit.
    async fn look(
        &self,
        place: &Place<'_>,
        ticket: &Ticket,
        avoid: impl Fn() -> Avoid,
    ) -> Result<Option<Grant>> {
        let look = || {
            let room = ticket.room()?;
            place.ask(avoid(), self.config.aws.as_ref(), &self.slots, room.jobs)
        };
        self.slots.patiently(look).await
    }

    /// Gives the waiting controller jobs all the slots they can use now, at most `room`, and
    /// returns the room that is left. The caller holds the lock on the controller's job limit.
    pub(crate) fn serve_waiting(&self, room: usize) -> usize {
        self.line.serve(self.config.aws.as_ref(), &self.slots, room)
    }

    #[cfg(test)]
    pub(crate) fn jobs_that_looked(&self) -> usize {
        self.line.looked()
    }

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
        let aws = self.config.aws.as_ref();
        let spot_first = aws.is_some_and(|config| fleet::spot_first(config, request));
        let candidates: Vec<Candidate> = self
            .workers()
            .iter()
            .cloned()
            .map(|worker| Candidate {
                worker,
                target: None,
            })
            .filter(|candidate| matches_request(candidate, request, spot_first))
            .filter(|candidate| !candidate.worker.leases_aws())
            .filter(|candidate| candidate.worker.platform != "darwin/arm64"
                || matches!(&job.container, crate::ContainerSource::Image(image)
                    if candidate.worker.engine.as_deref().and_then(|e| e.strip_prefix("tart://")) == Some(image.as_str())))
            .collect();
        let managed = aws.is_some_and(|config| fleet::supports(config, request));
        ensure!(
            !candidates.is_empty() || managed,
            "no configured worker matches {} and the selected provider and market",
            request.platform
        );
        let need = Need {
            request: request.clone(),
            spot_first,
            workers: candidates,
        };
        let place = self.line.join(ticket.order(), need);
        let mut deadline = Instant::now()
            .checked_add(if wait.is_zero() {
                IMMEDIATE_ADMISSION_TIMEOUT
            } else {
                wait
            })
            .context("slot wait is too long")?;
        let mut errors: HashMap<String, (Instant, String)> = HashMap::new();
        let mut slot_errors: HashMap<String, HashMap<u16, (Instant, String)>> = HashMap::new();
        let mut cloud_problem = None;
        let mut refresh = spot_first;
        loop {
            let mut new_slot_failure = false;
            if managed && refresh {
                let inventory = timeout(
                    deadline.saturating_duration_since(Instant::now()),
                    self.cloud_candidates(),
                );
                tokio::select! {
                    biased;
                    // A slot is there now, and the refresh ends by itself. If the
                    // slot fails, refresh again before waiting.
                    () = place.granted() => refresh = false,
                    inventory = inventory => match inventory {
                        Ok(Ok(inventory)) => {
                            cloud_problem = (!inventory.problems.is_empty())
                                .then(|| inventory.problems.join("; "));
                            place.renew(inventory.candidates);
                        }
                        Ok(Err(error)) if is_locked(&error) => {
                            sleep(Duration::from_secs(1)).await;
                            if wait.is_zero() {
                                deadline = Instant::now() + IMMEDIATE_ADMISSION_TIMEOUT;
                            }
                            continue;
                        }
                        Ok(Err(error)) => cloud_problem = Some(format!("{error:#}")),
                        Err(_) => cloud_problem = Some("AWS inventory refresh timed out".into()),
                    },
                }
            }
            // One pass tries each worker at most once.
            let mut tried: HashSet<String> = HashSet::new();
            loop {
                if Instant::now() >= deadline {
                    break;
                }
                let avoid = || Avoid {
                    tried: tried.clone(),
                    workers: errors
                        .iter()
                        .map(|(name, (until, _))| (name.clone(), *until))
                        .collect(),
                    slots: slot_errors
                        .iter()
                        .map(|(name, failures)| (name.clone(), failures.keys().copied().collect()))
                        .collect(),
                };
                let asked = Instant::now();
                let grant = self.look(&place, ticket, avoid).await?;
                if wait.is_zero() {
                    // The time is for connecting, not for a locked database.
                    deadline += asked.elapsed();
                }
                let Some(Grant {
                    candidate,
                    rest,
                    slot,
                }) = grant
                else {
                    break;
                };
                let name = candidate.worker.name.clone();
                let failed_slots = slot_errors.get(&name).map_or(0, HashMap::len);
                // Each Tart slot has its own lock, so a held slot must
                // not keep the scheduler from the worker's other slots.
                let resource_worker = candidate
                    .target
                    .as_ref()
                    .is_some_and(|target| target.slot_resources.is_some())
                    || candidate.worker.platform == "darwin/arm64";
                let failed_slot = resource_worker.then_some(slot.number);
                let mut budget = deadline.saturating_duration_since(Instant::now());
                if resource_worker && failed_slots + 1 < usize::from(candidate.worker.slots.get()) {
                    budget = budget.min(ADMISSION_WITH_FALLBACK_TIMEOUT);
                }
                // Leave time for a free fallback without leasing it. The
                // current lease drops on failure before the next iteration.
                for other in rest
                    .iter()
                    .filter(|other| !spot_first || is_spot(other) == is_spot(&candidate))
                {
                    let worker = &other.worker;
                    if self.slots.occupied(worker)? < u32::from(worker.slots.get())
                        && !self.slots.worker_flags(&worker.name)?.0
                    {
                        budget = budget
                            .min(ADMISSION_WITH_FALLBACK_TIMEOUT)
                            .min(deadline.saturating_duration_since(Instant::now()) / 2);
                        break;
                    }
                }
                let until = Instant::now() + budget;
                let connected = timeout_at(
                    until,
                    self.connect(
                        slot,
                        candidate.target,
                        job,
                        &ticket.id,
                        attempt,
                        (job_timeout, storage, None, Some(until)),
                    ),
                )
                .await
                .context("worker readiness timed out")
                .and_then(|result| result);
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
                tried.insert(name);
            }
            let now = Instant::now();
            // A job that does not wait for a slot does wait for room under the
            // controller's job limit, as it would have in the queue. Without
            // room its last look did not ask whether a slot is free. A pull claim
            // on another thread may have given it one since.
            let held_back = wait.is_zero() && (place.held_back() || place.has_grant());
            if held_back {
                deadline = now + IMMEDIATE_ADMISSION_TIMEOUT;
            }
            let waits = !wait.is_zero() || held_back;
            let looked = (refresh || !managed) && !new_slot_failure;
            if now >= deadline || (looked && !waits) {
                break;
            }
            if looked {
                // A pass with no new failures found no untried free slot.
                // Retry an exhausted worker after even its last failure cools.
                slot_errors.retain(|_, failures| failures.values().any(|(until, _)| now < *until));
                tokio::select! {
                    biased;
                    () = place.granted() => {}
                    () = sleep_until((now + Duration::from_secs(1)).min(deadline)) => {}
                }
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
        if place.held_back() {
            detail.insert(0, "the controller's max-in-flight limit was reached".into());
        }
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

    /// A caller that gives up at `until` says so, to learn why the slot was not
    /// ready by then if its engine still has an earlier session.
    pub(super) async fn connect(
        &self,
        mut slot: Slot,
        target: Option<Target>,
        job: &Job,
        job_id: &str,
        attempt: u16,
        (job_timeout, storage, granted, until): (
            Duration,
            bool,
            Option<&EgressGrant>,
            Option<Instant>,
        ),
    ) -> Result<Connected> {
        let start = Instant::now();
        if slot.worker.platform == "darwin/arm64" {
            ensure!(
                target.is_none() && !storage,
                "Tart requires a local submission"
            );
            if let super::tart::Hold::Held { clone } =
                self.tart.slot_hold(&slot.worker, slot.number)?
            {
                bail!(
                    "Tart slot {} is still held by a stopping supervisor or another Buildpool \
                     process{}",
                    slot.number,
                    clone
                        .map(|clone| format!(" (recorded clone {clone})"))
                        .unwrap_or_default()
                );
            }
            super::tart::ready(&self.tart, &slot.worker).await?;
            return Ok(Connected {
                session: None,
                slot,
                target,
                connection_ms: milliseconds(start.elapsed()),
                dagger_session_ms: None,
                network_checks_ms: None,
            });
        }
        // A leased pull slot arrives with the endpoint its controller assigned,
        // perhaps before the instance has booted.
        let cold_start = if target.is_some() && slot.worker.engine.is_some() {
            // Refuse egress this agent cannot accept now, not after the wait.
            // It is checked again below, where less of its lifetime is left.
            self.authorize(granted, job, job_id, attempt, job_timeout)?;
            self.start.answered(&slot.worker, job_id).await?
        } else {
            None
        };
        // An engine that has just started may also be slow to open its first
        // session and probes, so they may use the setup time that is left.
        let allowed = |limit: Duration| {
            cold_start.map_or(limit, |deadline| {
                limit.max(deadline.saturating_duration_since(Instant::now()))
            })
        };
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
        let (session, verify_proxy, dagger_session_ms) =
            timeout(allowed(connection_timeout), async {
                let mut tunnel = None;
                if let Some(target) = &target
                    && slot.worker.engine.is_none()
                {
                    let aws = self
                        .config
                        .aws
                        .as_ref()
                        .context("AWS worker without AWS configuration")?;
                    let port = target.engine_port(slot.number)?;
                    match fleet::transport(aws, target)? {
                        Transport::Tailscale(suffix) => {
                            slot.worker.engine =
                                Some(format!("tcp://buildpool-{}.{suffix}:{port}", target.id));
                        }
                        Transport::Ssm => {
                            let session = Tunnel::open(aws, &target.id, port.try_into()?).await?;
                            slot.worker.engine = Some(session.endpoint.clone());
                            tunnel = Some(session);
                        }
                    }
                }
                let (authorization, attestation) =
                    self.authorize(granted, job, job_id, attempt, job_timeout)?;
                let verify_proxy = (storage || authorization.needs_proxy())
                    .then(|| attestation.context("egress signer missing"))
                    .transpose()?;
                let session_start = Instant::now();
                let session = Session::open(
                    &self.dagger,
                    (&slot.worker, tunnel),
                    &job.source,
                    job_id,
                    attempt,
                    authorization,
                    self.source_files.as_ref().map(SourceFiles::client_state),
                )
                .await?;
                Ok::<_, anyhow::Error>((
                    session,
                    verify_proxy,
                    milliseconds(session_start.elapsed()),
                ))
            })
            .await
            .context("engine connection timed out")??;
        // Only a slot with resources of its own has an engine of its own. Its
        // earlier job must be gone before the checks below start a container.
        let resources = target.as_ref().and_then(|target| target.slot_resources);
        if let Some(resources) = resources {
            timeout(
                allowed(NETWORK_ADMISSION_TIMEOUT),
                session.verify_slot_profile(slot.number, resources),
            )
            .await
            .context("the engine did not name its slot in time")??;
            self.occupancy.ended(&session, &slot, job_id, until).await?;
        }
        let checks_start = Instant::now();
        timeout(allowed(NETWORK_ADMISSION_TIMEOUT), async {
            if readiness.is_none() {
                session.probe_isolation(&slot.worker, resources).await?;
            }
            if let Some(expected) = &verify_proxy {
                session.probe_proxy(&slot.worker, expected).await?;
            }
            if let Some((ready, socket)) = readiness {
                ready.admit(socket).await?;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await
        .context("worker network admission timed out")??;
        // The job's own time limit starts now. The session and the checks may
        // have used up the setup time of a grant that was accepted above.
        if granted.is_some() {
            self.authorize(granted, job, job_id, attempt, job_timeout)?;
        }
        Ok(Connected {
            session: Some(session),
            slot,
            target,
            connection_ms: milliseconds(start.elapsed()),
            dagger_session_ms: Some(dagger_session_ms),
            network_checks_ms: Some(milliseconds(checks_start.elapsed())),
        })
    }
}

/// Whether this controller may run `request` on `candidate`. An entry kept for
/// pull leases only never runs a controller job: the controller may have no
/// route to its engine.
pub(super) fn admits(aws: Option<&AwsConfig>, candidate: &Candidate, request: &Request) -> bool {
    candidate
        .target
        .as_ref()
        .is_none_or(|target| aws.is_some_and(|aws| fleet::admits(aws, request, target)))
}

pub(super) fn is_spot(candidate: &Candidate) -> bool {
    candidate
        .target
        .as_ref()
        .is_some_and(|target| target.market == Market::Spot)
}

pub(super) fn matches_request(candidate: &Candidate, request: &Request, spot_first: bool) -> bool {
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

#[cfg(test)]
mod tests;
