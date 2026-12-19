# AWS-backed pull leases

**December 18, 2026 (bp-0jo.8).** Extends [the unified EC2 controller plan](unified-ec2-controller.md). Owner decision: jobs whose source is on the Mac keep the Mac as the Dagger client. The Mac pull agent leases an AWS slot from the Ohio controller and drives that slot's engine over Tailscale. Ohio owns admission, scaling, idle-stop and interruptions.

## Policy

A pull identity opts in with `placement = "aws"` in the pull listener policy (`--pull-policy`). The default is `placement = "local"`, so no existing identity can claim AWS capacity. An AWS identity claims only AWS slots, and a local identity claims only its own local slot. `spot = true` lets an AWS identity's jobs use Spot fleets with the usual On-Demand fallback. It is valid only with `placement = "aws"`. The identity's `slots` bound how many agent processes may hold a lease at once. The identity's platform must match a configured fixed instance or fleet.

```json
{
  "name": "studio-aws-amd64",
  "platform": "linux/amd64",
  "slots": 8,
  "placement": "aws",
  "spot": true,
  "worker_sha256": "<worker credential hash>",
  "submit_sha256": "<submitter credential hash>"
}
```

## Protocol

The protocol change is additive and keeps the version-3 database.

- `Poll` gains `remote: bool`. It is omitted when false, so an older controller still accepts a local agent's poll. The controller rejects a poll whose `remote` value differs from the identity's placement. An older agent cannot poll an AWS identity, and a remote agent cannot poll a local one.
- `Lease` gains `remote: Option<Remote>`. It is omitted when absent, so local leases serialize as before. `Remote` names the EC2 worker (`ec2-<instance id>`), the slot number, the engine endpoint `tcp://buildpool-<instance id>.<suffix>:<port>`, the market and the slot's resource profile. The suffix is the leased instance's or fleet's own Tailscale transport suffix (`[aws]` default or per-entry override). Instances and fleets on the SSM transport are never offered. The agent holds one suffix and one base port, so at startup and on every config replacement the controller refuses an AWS identity unless its platform has an instance or fleet on Tailscale and every such entry, among the markets the identity may use, shares one MagicDNS suffix and one base engine port. Entries behind SSM are skipped: since bp-0jo.17 pull demand neither counts toward them nor waits for a Spot fleet behind SSM, so a Spot identity no longer needs every Spot fleet on Tailscale (bp-0jo.27). An entry with `pull_leases_only = true` (Tailscale only) is offered to pull leases and counts pull demand as before, but controller admission never runs its own jobs there and push demand neither scales nor holds it (bp-0jo.27).
- The agent validates the endpoint before using it. The scheme must be `tcp`, and the host must be `buildpool-<instance id>.<suffix>`, where the instance ID matches the leased worker and the suffix matches the agent's own config. The port must equal the agent's configured base port plus the slot number minus one when the slot has a resource profile, and the base port otherwise (the same arithmetic as the controller's `Target::engine_port`). A compromised controller therefore cannot direct a source upload to an arbitrary host or port. The agent then runs the usual slot profile, isolation and egress proxy probes before execution, exactly as the controller does for its own AWS jobs.
- The agent's config declares remote mode with a single worker whose engine is `tailscale://<suffix>:<base engine port>` and whose provider is `aws`. A controller config refuses such a worker at startup and on config replacement.
- **The controller signs egress for leased slots (bp-0jo.16).** AWS workers' egress proxies trust only the controller's signing key, and the agent must not hold it. For a job with an egress allowlist, an AWS agent's ticket carries the job's network policy and timeout. The listener accepts that only from an AWS identity (400 otherwise) and only when the controller has an `[egress]` signer (422 otherwise). A ticket asking for egress is not claimed while the controller has no signer; a claim that still cannot be signed (a replayed poll after the signer was removed) fails its job as an infrastructure error and frees both slots. When it leases the slot, the controller signs per-phase tokens in the existing format (job ID, attempt 1, exact hosts, expiry at timeout plus a 15-minute leased setup budget plus the usual grace, so setup between claim and command never eats into the job's timeout) and returns them with its public key and proxy URL in the lease. The grant is not stored; a replayed poll gets a fresh one for the same job and hosts. The agent pins trust in its own config: `[leased_egress] public_key` (the controller's Ed25519 public key, standard base64) and `proxy` (default `http://10.87.0.1:3128`, the proxy on each worker's Dagger gateway). Without the key it refuses jobs that allow hosts at submission. Before execution it requires the ticket to match its spooled job, the grant's key and proxy to equal its pins, each token to verify under the pinned key against the job, attempt and exact hosts, and each expiry to cover the job's timeout from now and not exceed what a claim made now could sign; then the worker's proxy must attest the pinned key. A controller therefore cannot widen a job's hosts, substitute a key or redirect the proxy. Still trusted: the controller holding the key, and each worker's bootstrap configuring its proxy with that key. An agent clock more than 60 seconds behind the controller's refuses every grant (fails closed). Tokens are not bound to one EC2 instance, and they lapse at expiry rather than on lease loss, as for controller-run jobs. An older controller rejects the ticket, because `LocalTicket` has `deny_unknown_fields` and the `egress` field is unknown to it; an older agent never sends one, so jobs without an allowlist are unaffected.

## Rollback

A v0.11.0 controller rejects a pull policy containing `placement` or `spot` (`deny_unknown_fields`). Before rolling the controller back, remove every AWS identity from the pull policy, let its queued tickets finish or cancel them, and stop the remote agents. Changing an identity's `placement` strands its queued tickets, because a claim takes only tickets submitted under the identity's current placement: let them finish or cancel them first. The database migration only adds nullable columns and the `pull_identities` table and keeps `user_version` 3, so v0.11.0 opens it unchanged.

## Controller bookkeeping

- A queued job of an AWS identity counts as AWS demand for its platform (`Request { provider: aws, spot }`, with the ticket's real submission time so the On-Demand fallback delay applies). Demand per identity is capped at its slots minus its running leases, and counts only while the identity's agent polled within two lease periods, so a stopped agent never scales AWS. Scaling and fixed-instance start therefore react to pull demand exactly as they react to controller-run jobs.
- A claim first looks for a queued ticket. Only then does it read the cached AWS inventory, which reconciliation refreshes every 5 s; a claim accepts one up to 20 s old and offers nothing from an older one. Within that window an instance stopped outside Buildpool may still be offered: its lease fails, and the next reconciliation fences every pull lease on an EC2 worker that left the inventory. Offers are Spot first, then On-Demand once the oldest ticket's age passes the fleet's fallback delay; an offer whose ports are misconfigured is skipped.
- The job row's `worker` and `slot` stay those of the pull identity; the attempt records the EC2 worker, so history shows where it ran. It then takes a free slot on a ready, non-draining instance or fleet member under the same rules as controller admission: gates, drain, maintenance pause and fleet runtime readiness. The same transaction inserts the EC2 slot lease row with the job ID, records the placement in `pull_jobs.remote` and marks the job running. Idle-stop, fleet replacement and `occupied` counts see this lease exactly as they see a controller-run job.
- Renewal and completion require both the agent-slot lease and the EC2 slot lease. Releasing a job deletes both and records worker activity, so the idle timer starts when the lease ends.
- Attempts of remote leases record provider `aws`, the EC2 worker and its market.

## Failure handling

- **Lost renewals.** The existing 30 s lease expiry interrupts the job and frees both slots.
- **Interruption.** An EC2 interruption notice or a confirmed worker loss marks the worker draining. The same step expires every pull lease on that worker. The next renewal fails, the agent cancels execution, and expiry then marks the job interrupted. Pull work is never retried implicitly, so the submitter reports the interruption.
- **Cancellation.** This works as for local leases: renewal fails while the job is cancelling, the agent stops, and completion records `cancelled`.
- **Controller restart.** Startup interrupts every leased pull job and frees both slots. An old session can never be awarded a second job.
- **Agent crash.** The agent-slot file lock is released, and the controller lease expires. The remote engine needs no local quarantine because each attempt uses a fresh Dagger session, as controller-run AWS jobs do.
