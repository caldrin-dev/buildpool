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
- `Lease` gains `remote: Option<Remote>`. It is omitted when absent, so local leases serialize as before. `Remote` names the EC2 worker (`ec2-<instance id>`), the slot number, the engine endpoint `tcp://buildpool-<instance id>.<tailscale_dns_suffix>:<port>`, the market and the slot's resource profile.
- The agent validates the endpoint before using it. The scheme must be `tcp`, and the host must be `buildpool-<instance id>.<suffix>`, where the instance ID matches the leased worker and the suffix matches the agent's own config. A compromised controller therefore cannot direct a source upload to an arbitrary host. The agent then runs the usual slot profile, isolation and egress proxy probes before execution, exactly as the controller does for its own AWS jobs.
- The agent's config declares remote mode with a single worker whose engine is `tailscale://<suffix>` and whose provider is `aws`. A controller never selects such a worker for push jobs.

## Controller bookkeeping

- A queued job of an AWS identity counts as AWS demand for its platform (`Request { provider: aws, spot }`). Scaling and fixed-instance start therefore react to pull demand exactly as they react to controller-run jobs.
- A claim first looks for a queued ticket. Only then does it read the cached AWS inventory (refreshed at most every 2 s). It then takes a free slot on a ready, non-draining instance or fleet member under the same rules as controller admission: gates, drain, maintenance pause and fleet runtime readiness. The same transaction inserts the EC2 slot lease row with the job ID, records the placement in `pull_jobs.remote` and marks the job running. Idle-stop, fleet replacement and `occupied` counts see this lease exactly as they see a controller-run job.
- Renewal and completion require both the agent-slot lease and the EC2 slot lease. Releasing a job deletes both and records worker activity, so the idle timer starts when the lease ends.
- Attempts of remote leases record provider `aws`, the EC2 worker and its market.

## Failure handling

- **Lost renewals.** The existing 30 s lease expiry interrupts the job and frees both slots.
- **Interruption.** An EC2 interruption notice or a confirmed worker loss marks the worker draining. The same step expires every pull lease on that worker. The next renewal fails, the agent cancels execution, and expiry then marks the job interrupted. Pull work is never retried implicitly, so the submitter reports the interruption.
- **Cancellation.** This works as for local leases: renewal fails while the job is cancelling, the agent stops, and completion records `cancelled`.
- **Controller restart.** Startup interrupts every leased pull job and frees both slots. An old session can never be awarded a second job.
- **Agent crash.** The agent-slot file lock is released, and the controller lease expires. The remote engine needs no local quarantine because each attempt uses a fresh Dagger session, as controller-run AWS jobs do.
