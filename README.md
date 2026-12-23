# Buildpool

Buildpool sends an argument vector and a source directory to a Linux Dagger engine or a disposable macOS VM. A Rust library owns worker selection, slot locks and execution. The `buildpool` binary loads configuration, forwards arguments, and returns the remote command's stdout, stderr, and exit status.

## Configuring workers

Copy `buildpool.example.toml` to `buildpool.toml` and edit the inventory. It shows existing engines and optional AWS-managed capacity.

- For native `darwin/arm64` jobs, configure a local Tart base and up to two slots. See [Studio operations](ops/studio/README.md) for provisioning, offline execution, the console and backups.
- A Linux worker on the Mac uses the local Dagger engine and the selected Docker context unless an engine URI is specified. Use a dedicated Colima profile to set the VM's CPU, RAM, and disk budget.
- Static AWS entries point to ready Dagger engines. Managed AWS entries can wake a configured EC2 instance or request capacity in a configured EC2 Auto Scaling group. Set each platform to match its engine's Linux architecture.
- Use stable worker names to share slot limits. In direct mode, all invocations on the submission machine must use the same `--state-dir`. The default state directory is `.buildpool-state` beside the configuration file.

```sh
buildpool --config buildpool.toml workers
buildpool --config buildpool.toml run --platform linux/amd64 --image alpine:3.22 -- uname -m
```

Run with `--provider mac` or `--provider aws` to constrain placement. Buildpool reserves one compatible slot at a time while it connects and checks worker isolation. When another worker is free, the current worker gets at most 15 seconds or half the remaining admission time, whichever is shorter. Configure the same platform on eligible workers when you want either machine to produce the same target binary.

## Controller and job history

`buildpool serve` owns the queue, leases, AWS reconciliation, and job history. It binds to loopback and requires the same `BUILDPOOL_API_TOKEN` on the server and its clients. Start one controller per worker pool and use a local disk for its SQLite database. The default path is `.buildpool-state/controller.sqlite` beside the configuration file. Set `--max-in-flight` as the startup default for how many jobs can have a slot at once, pull jobs included. The same number bounds how many jobs of each kind the controller takes from the queue to wait for a slot. Use `buildpool config max-in-flight 8` to change it live. If you lower the limit, jobs that have a slot finish, and a job that waits for one gets it once fewer jobs than the new limit have one. The API setting persists across restarts. In this mode the controller performs the work of `manage`.

If another process, such as a backup or a `sqlite3` shell, keeps the controller's database locked for more than about a second, the controller goes on. Running jobs continue, but none starts or ends in the history until the lock is gone, and then the controller catches up by itself. That includes the last output of the jobs it runs itself, which it keeps in memory and adds to the job's log before the job ends in the history. It is missing from the log if the controller stops or dies before the lock is gone. A job that is cancelled, stopped or timed out at the start of a lock can also lose output from at most about the first second, because the controller reads none while it waits for the lock. Requests that change something get a 503 reply after about a second. Agents repeat them, and commands that submit, follow or cancel a job do so for up to 60 seconds. Commands that change the configuration, the capacity or maintenance fail, so run those again later. The controller logs `writing to the controller database failed` when this begins and `recovered` when it is over. The agent of a pull job that ends meanwhile keeps the job's lease and reports the end until the controller can save it. If the agent stops first, or is v0.14.0 or older and the lock lasts longer than the 30-second lease, the result is lost and the job is `interrupted`. The same can happen if the lock begins just after the controller started, before it saved the first renewal of that lease. A controller that is started while the database is locked does not wait for it: it exits after about 4 seconds with code 125 and `database is locked`. Run it under a supervisor that starts it again.

```sh
export BUILDPOOL_API_TOKEN="$(openssl rand -hex 32)"
buildpool --config buildpool.toml serve --workspace-root /path/to/worktrees
```

From a second shell with the same token and a current directory under the workspace root:

```sh
export BUILDPOOL_SERVER=http://127.0.0.1:7347
job_id=$(buildpool run --detach --source . --image alpine:3.22 -- uname -m)
buildpool jobs list
buildpool jobs watch "$job_id"
buildpool jobs attempts "$job_id"
buildpool jobs timings "$job_id"
buildpool stats --since-seconds 604800
buildpool config show
buildpool config max-in-flight 8
buildpool config apply buildpool.toml --expect-version 1
```

The server reads source and Docker contexts from its own filesystem and writes exports there. Those paths must be under `--workspace-root`. Use `buildpool jobs cancel ID` to cancel queued or active work. The controller takes the jobs it runs itself from the queue in the order of their job numbers, separately for each kind of job. Jobs are of one kind if they have the same platform, provider and Spot choice, and for macOS also the same base image. It takes a job while the running jobs, including pull jobs and those being cancelled, and the `scheduling` jobs of the same kind are together fewer than `max-in-flight`. When there are more, it still takes one job of each kind, so that the oldest one is ready for the next slot. So a queue for a busy platform does not keep a job for a free one waiting. A slot that becomes free goes to the lowest job number among the taken jobs that can use it, as long as fewer than `max-in-flight` jobs have a slot. While any job is `scheduling`, an agent gets a pull job only if that leaves one more place free under the limit. So agents can use all places but one, and never take the last one from a waiting job. If several jobs wait, for example for a worker that is still starting, that is the only place they are sure of. That place stays idle while the waiting jobs can use no free slot, and with `max-in-flight` 1 no pull job starts until none is `scheduling`. An AWS pull job can still take an EC2 slot that a waiting job could have used. A job that cannot use the slot does not hold back the others, for example because its platform, provider or macOS base does not match, because it has just failed to connect to that worker, or because it has only just started to wait and has no list of AWS workers yet. Pull jobs and direct runs are not part of this order. Jobs that have not started survive a restart: they keep their ID, their place in the queue and their slot-wait deadline, which counts from submission. That includes a `scheduling` job without a `started_ms`, which returns to `queued` with a `queued` event that gives the reason. The sixth time the controller crashes or is killed while such a job waits, the job is marked interrupted instead, because it may be the cause. To run such a job again, submit it with a new idempotency key: the old key keeps returning the interrupted job. Jobs the controller runs itself and that have started are marked interrupted when it stops or, after a crash, when it starts again. So is a job that waits for another attempt after its Spot worker was lost. A restart does not end pull jobs, but their agent or submitter may (see [Planned controller restarts](#planned-controller-restarts)). Pending cancellation is preserved. Config changes require an empty queue and no active jobs. The database keeps all config versions and each job's version.

The HTTP API supports submission and listing at `/v1/jobs`, inspection and cancellation at `/v1/jobs/{id}`, and the job's `/result`, `/attempts`, `/timings`, `/logs`, and `/events` subroutes. The server-sent event stream can resume from `Last-Event-ID`. It carries job and attempt events.

For controller-managed Linux Dagger commands, `buildpool logs 456 --follow --json`
prints one JSON record per event with cursor, attempt, stream and text. Save the
last cursor and resume with `--after 123`. Omit `--json` to route command output
to stdout and stderr. Use `--failed` for a failed job's last 40 lines or line
fragments (up to 1,024 characters each). A completed failure exits 1 and cancellation exits 130.
The controller stores up to 2 MiB or 8,192 records of output per attempt. Live
output stops 64 KiB or four records before that, and a notice says so. When the
command finishes, with success or not, the end of its output takes the rest, so
the last lines of a failed job are there. A notice before it says how many bytes
of stdout or stderr are missing, if any. A cut falls between two lines if it can.
It can fall inside a line that is longer than 4 KiB or that arrived in pieces.
Sometimes the live output differs from the job result, for example because Dagger
lost a piece of it. A notice then says so, and the result is added from the first
line that differs, but at most its last 64 KiB. Lines that were already shown can
appear again there. Nothing is added if the live output already ends the same way.

The controller saves live output in batches, up to 250 ms after it arrives. What
is left is saved before the job ends, also on a cancellation, a timeout or a
planned stop. If the controller is killed or loses power, output not yet saved is
lost, normally at most the last batch. When output cannot be saved, for example
because the disk is full, it stays in memory within the same limits and is tried again after 250 ms, then
after longer pauses of up to 30 seconds (longer at once if the failed try was
slow), and once more when the attempt ends. The job is not affected. If live
telemetry is unavailable, output can arrive at completion. Use the job result for full
output. Pull workers and macOS VMs do not stream command output.

### CI commands

These commands require a separate CI gateway. Set `BUILDPOOL_CI_SERVER` to its
Tailscale HTTPS origin and inject `BUILDPOOL_CI_TOKEN` from the secret manager.
The gateway credential is separate from regular controller and worker access.
The controller by itself does not provide the gateway.

```sh
buildpool ci status --pr 123 --json
buildpool ci watch --run 456 --json
buildpool ci logs 789 --follow --json
buildpool ci cancel --run 456
buildpool ci retry --run 456
```

The CLI infers the GitHub repository from origin and defaults to the current
branch. Override these with `--repo owner/name` and `--branch name`. Status
reports the run ID and the job IDs used by logs. Watch follows one run even
if the branch moves. It emits changes as JSON lines with `--json` and exits
0 for success, 1 for failure, 130 for cancellation or 125 on interruption or
client errors. Retry and cancel send the selected run ID and revision together.
Retry returns the new run ID. A cancellation receipt can precede worker cleanup.

### Outbound Linux workers on a Mac

The optional pull listener shares the controller's SQLite queue, maintenance
pauses and in-flight limit. It only accepts opaque tickets from paired
foreground submitters. Commands, environments, filtered snapshots, logs and
exports stay on the originating Mac. Existing storage jobs, including CI,
remain on controller-managed capacity. A ticket cannot fall back to another
machine or architecture. Direct mode and ordinary controller runs are unchanged.

Start `serve` with `--pull-policy PATH` to add the listener. The JSON policy
contains SHA-256 hashes of the exact 64-character lowercase hex credentials,
without a trailing newline. Generate independent random 32-byte values for
each role. Keep credentials in a secret manager. The placeholders below
must be replaced with hashes.

```json
{
  "listen": "127.0.0.1:7348",
  "workers": [{
    "name": "studio",
    "platform": "linux/arm64",
    "slots": 1,
    "worker_sha256": "<worker credential hash>",
    "submit_sha256": "<submitter credential hash>"
  }]
}
```

Publish only this second loopback listener through private Tailscale Serve
HTTPS. Limit access to approved devices. Keep the admin port and engine
sockets private. No inbound Mac connection is required. The worker and
submitter accept an HTTPS origin under `.ts.net` or numeric loopback HTTP
for local rehearsals. No proxies or redirects are followed.

An identity with `"placement": "aws"` (optionally `"spot": true`) instead
leases a slot on a configured fixed instance or fleet member. Its queued
tickets count as AWS demand, so the controller scales out, keeps the
instance up while leased and idle-stops it afterwards. Only instances and
fleets on the Tailscale transport are leased; instances and fleets behind
SSM keep serving controller-run jobs, Spot fleets included, and never hold
back an identity's demand. An entry with `pull_leases_only = true` is leased
to pull agents only: the controller never runs its own jobs there, for when
it has no route to that engine. Its pull demand, scaling, idle stop and
interruption handling are unchanged, and Buildpool rejects the flag on an
entry behind SSM. The agent stays the Dagger
client and drives the leased engine over Tailscale. Its config holds one
worker with `provider = "aws"` and
`engine = "tailscale://<suffix>:<base engine port>"`. The agent accepts only
`buildpool-<instance id>.<suffix>` endpoints on the port its slot implies.
For a job with an egress allowlist, the controller signs that job's hosts
into the lease with its `[egress]` key; a controller without one refuses
the ticket, and fails one that is already queued at the agent's next poll.
The agent's config pins the controller's public key in
`[leased_egress] public_key` (standard base64 Ed25519; `proxy` defaults to
`http://10.87.0.1:3128`). Without it the agent refuses such jobs. The agent
checks the tokens against its own job and its pins, and requires the
worker's proxy to attest the pinned key. Keep the agent's clock synchronized.
A lease allows 15 minutes of setup, such as a cold engine start, before the
job's own time limit begins. An agent clock that runs ahead of the
controller's loses its lead from those 15 minutes, so at 5 minutes ahead 10
are left, and at 15 minutes or more ahead the agent refuses every grant. So
does a clock more than a minute behind. An interruption notice fails the
next renewal. Identities default to `"local"`. Remove AWS identities before
rolling a controller back to 0.11.0, which rejects them. See
[AWS-backed pull leases](docs/plans/2026-12-18-aws-pull-leases.md).

A `"darwin/arm64"` identity runs macOS jobs in Tart guests on the agent's own
Mac. It must stay `"local"` and has at most two slots, since macOS runs at
most two guests at a time. Its agent config holds one worker with
`provider = "mac"`, `platform = "darwin/arm64"` and
`engine = "tart://buildpool-<base>"`, as on a controller. Jobs keep the
controller's macOS rules: the configured base image, no network, caches under
`/workspace` (kept per base, slot and submitting worktree, as on a
controller), and a disposable clone per job that is deleted on completion or
cancellation. Their output is spooled when the command finishes, so a
cancelled or timed-out macOS job has no logs; its result says why it
stopped. Before starting the agent, drain the controller's macOS worker
through the maintenance API, by its worker name, and wait until it runs no
jobs. A
controller and an agent at this version on the same Tart home share per-slot
locks, so neither starts a guest on a slot the other holds. A controller sends
the job to another free slot and retries a held one every few seconds until
the job's queue deadline; if every slot stays held, the job fails with an
error that names each held slot and the clone its holder recorded. An agent
leases no work on a held slot, and treats a lock it cannot read as held. An
older controller takes no such locks.
Remove darwin identities before rolling a controller back to a version
without them, which rejects them.

On the Mac, use a dedicated config containing one static Mac Linux worker
with a Unix socket, the macOS Tart worker above, or the leased AWS worker above. Drain the previous owner before transferring that engine.
Use the same private state directory outside the source and context for both
commands. Set `BUILDPOOL_SERVER` to the private origin. Inject
`BUILDPOOL_WORKER_TOKEN` into the supervised worker and
`BUILDPOOL_SUBMIT_TOKEN` into the submitting process separately.

```sh
buildpool --config studio.toml --state-dir "$state" worker --slot 1
buildpool --config studio.toml --state-dir "$state" run --pull --fresh --platform linux/arm64 --image alpine:3.22 -- uname -m
```

Run one supervised worker per slot. Polls only claim work while the slot
is locked locally. Renewals stop on cancellation or lease loss. A worker renews
the 30-second lease of its job every 5 seconds. When the controller does not
answer or replies with a 5xx status, the worker logs it and retries every second.
It stops the job 20 seconds after it sent the last accepted renewal, before the
lease expires. A controller that restarts keeps the lease, so a job continues if
the controller answers in time. The worker reports a finished job the same way, every second
until its lease expires. It renews the lease meanwhile only if the controller
replies with a 503 status, as it does while its database is locked. After the
lease has expired, the controller has interrupted the job, and the worker drops
the report and polls for work again. It exits if the controller
refuses its credential. The first answer to any request after a logged failure is
logged once, as `the controller answers again`.

If cleanup is uncertain, the slot stays quarantined. Verify the dedicated engine is
idle and the old worker has exited before clearing its `.unclean` marker.
Use the maintenance API with the name `pull:studio` to drain the example worker.

A worker whose engine is a local `unix://` socket checks that the engine
answers before it polls: it opens an HTTP/2 connection and waits up to 2
seconds for the engine's SETTINGS frame, so an SSH forward that accepts but
cannot reach the engine counts as down. While the engine does not answer, the
slot leases nothing, logs the outage once, retries every 5 seconds, and logs
once when the engine is back. An answer holds for 5 seconds, so an idle slot
opens at most one engine connection per 5 seconds. Jobs already running keep
their leases. Tart and leased AWS workers have no engine to probe before a
lease exists, so they poll as before.

The controller's and the agent's other retried work (reconciliation, Spot
expiry, worker readiness, Tart slot locks) logs a failure when it starts, when
its message changes, again after an hour while it lasts, and once when it
succeeds, so even a short outage leaves two lines. A new kind of message is
logged at once. Messages that differ only in words holding digits, such as
ports or instance IDs, are one kind, limited to 8 lines an hour, and at most 32
kinds are logged in an hour. A maintenance pause ends a readiness outage without
a line.

A leased AWS engine may still be starting when the lease arrives. The agent
probes it about once a second, for up to 10 minutes, before it opens a session,
and keeps renewing the lease meanwhile. The wait counts as `connection_ms` and
`queue_ms`, not against `--timeout`. A cancellation or an interruption ends it
within about 5 seconds. If the engine stays silent, the job ends with outcome
`infrastructure-error` and an error naming the worker. A wait ended by a Spot
interruption or an expired lease loses its timing.

After the full 10 minutes the agent also reports the dead engine, and the
controller gives that worker no new lease for 15 minutes. Other jobs use another
worker, scale a fleet out or wait in the queue, where a job whose `--wait-seconds`
run out first ends with outcome `queue_deadline`. The pause ends early once a job
that was already running there finishes. After a pause that ran out, the worker
gets a job only when no other worker has a free slot, until a job finishes there
or a day has passed. If each slot has an engine of its own (`slot_resources`), a
job that finishes on another slot does not clear a slot reported as `refused`:
that slot stays paused for the 15 minutes and is then the last choice in the same
way. `buildpool maintenance worker-status WORKER` lists the
pause under `engine_cooldowns` with its reason (`refused` by the worker's host,
or `unanswered`), who reported it and when it ends. To end it by hand, pause the
worker with `buildpool maintenance` and resume it. The controller logs each
report once. Any later failure, such as an engine that stops while the source
syncs or a missing Dagger client, is not reported. An agent whose own network is
broken can pause only one worker at a time with `unanswered` reports. A fleet
whose instances all start with a broken engine grows further than before, up to
`max_instances`, because its paused members count as busy. Both sides need a
release with this feature; with an older one, jobs run as before.

When a command finishes, the agent gives its engine session up to 20 seconds to
close and then reports the result, however the session closed. When a job on a
leased engine ends without a command result, because it was cancelled, timed out
or failed, its session gets 5 seconds. If it does not close cleanly in that
time, the job's work may still run there. The agent then reports nothing, and
the controller interrupts the job and frees the slot when the lease expires,
within 30 seconds.

If the client of a job vanished, for example because its Mac lost the network,
the engine may keep running that job's command after the lease has ended. On a
worker with an engine per slot (`slot_resources`), the next job therefore starts
nothing until its own session is the only one on the slot's engine. The wait
counts as `connection_ms` and `queue_ms`, not against `--timeout`, and ends at
once on a cancellation.

- A leased job waits up to 2 minutes. If the earlier session is still there, the
  job ends with outcome `infrastructure-error` and an error naming the slot. It
  is not tried again on another slot.
- A controller-run job waits up to 15 seconds if it has another slot to try, and
  otherwise up to 2 minutes. Then it tries another slot, or the same one again
  after a pause, until its `--wait-seconds` run out and it ends with outcome
  `queue_deadline`. With `--wait-seconds 0` it tries for about 42 seconds in
  total. The time on a slot that it gave up shows only in `queue_ms`. If
  its time runs out during such a wait, the error names the slot and says that
  its engine still has an earlier session.

The agent of a leased job also reports the slot, and the controller gives that
one slot no new job for 15 minutes. The worker's other slots stay in use. If the
worker has only that slot, jobs use another worker, scale a fleet out or wait in
the queue. After the pause, leased jobs prefer any other free slot, until a job
finishes on this one or a day has passed. A leased job that gets the slot while
the session is still there fails like the first, and the pause starts again.
`buildpool maintenance worker-status WORKER` lists the pause under
`session_cooldowns`, with the same fields as `engine_cooldowns` and the reason
`occupied`. Pausing the worker for maintenance and resuming it ends the pause, but
not the session. With an agent or a controller older than this feature, nothing is
paused, and the next leased jobs can fail on the same slot one after another.

A leased job that reaches its queue deadline during a pause of either kind names
every paused slot and worker in its error, also those it could not have used. The
pause need not be why it waited.

A session that you open on such an engine by hand blocks the slot in the same
way. Slots that share an engine are not checked.

Pull jobs require supported snapshot filters. A foreground job needs its live
submitter; a detached or keyed job does not.
Queue and execution budgets are each limited to one day. The serialized
local result is limited to 16 MiB. A lost acknowledgement prevents export.
The first pull submission upgrades the database to version 3. Keep a
compatible controller available for rollback. Rehearse with a temporary
database and a dedicated engine using `ops/studio/accept_pull.py`.

#### Detached pull jobs and logs

By default `run --pull` stays in the foreground and cancels the job when it
exits. Add `--detach` to print the job ID and return. The job keeps running and
the agent on the submitting Mac keeps its output. Add `--idempotency-key KEY`
(with or without `--detach`) to make resubmission safe: the same key with the
same request returns the same job ID, and the same key with a different request
is refused with exit code 125.

```sh
id=$(buildpool run --pull --detach --idempotency-key build-42 --out out.tar -- make test)
buildpool jobs watch --pull "$id"      # wait, then print the result and publish the output
buildpool logs --pull "$id" --follow   # stream the spooled output as it is written
buildpool jobs cancel --pull "$id"     # request cancellation
```

`logs --pull`, `jobs watch --pull` and `jobs cancel --pull` only work on the
Mac that submitted the job, with the same `--state-dir` and `BUILDPOOL_SUBMIT_TOKEN`.
Output is redacted and limited to the same size and records as on the controller,
where the end of longer output is kept too, and never leaves that Mac. Detached
and keyed jobs, with their key and local result, are kept for their time budget
plus 24 hours from submission, after which the key is forgotten. Logs stay in the
submitter's state directory.

#### Controller outages

`run --pull`, `jobs watch --pull`, `jobs cancel --pull` and
`logs --pull --follow` keep going while the controller does not answer or replies
with a 5xx status. They ask again after 250 ms and then up to once a second, and
print one line on stderr when the controller stops answering and one when it is
back. A submission is repeated with the same ticket, so it never starts a second
job. A 4xx reply still ends the command at once.

They give up after 60 seconds without an answer, twice the lease period. By then
no job that ran when the controller went away can still end with a result. The 60
seconds count from the start of the first request that got no answer, so they are
the same whether the controller refuses connections or never replies, and whether
that request failed or an interruption ended it.

- A foreground job without a key ends with its submitter, with exit code 125: no
  agent starts it, or keeps it running, once the submitter is gone. Before the
  command exits, it tries once more to cancel the job, for up to 5 seconds. If
  that does not reach the controller and the agent had the job already and ends it for that reason, the controller records it as
  `cancelled` with the error `the submitter left before the job ended`. It is
  `interrupted` instead if its session on a leased engine did not close. It is
  `failed` with `local execution failed` if the submitter left while the job was
  still queued, or if the agent or the controller is v0.14.0 or older.
- A detached or keyed job stays as it is. `jobs watch --pull --json` reports
  `status` `unknown` and `outcome` `infrastructure`. Watch the job again, or
  submit it again with the same key. If the job number never reached this Mac and
  the job ended without being started, for example because no agent waits longer
  than 30 seconds for that number, because the agent stopped while it waited or
  because the job's queue deadline passed, the same key starts a new job. A job
  that was cancelled keeps its key.

`logs --pull --follow` prints the output as the job writes it, also during an
outage, because it is on this Mac. If the command gives up, it has printed all
that was written until then. With `--failed` it prints the last lines.

Interrupting `run --pull` stops the wait for the job at once, also during an
outage. The command then goes on trying to deliver the cancellation until the 60
seconds are over. After 2 seconds it says that a further interruption ends it
immediately, with exit code 130.

- A foreground job without a key ends with its submitter, so the exit code is
  130 even if the controller never got the cancellation.
- A keyed job whose cancellation was not delivered may still run. The command
  names it, and exits with 125 if it gave up by itself.

`jobs cancel --pull` also exits with 125 if the controller accepted the
cancellation but the state of the job could not be read after that. The error
says which of the two failed. If the cancellation failed, it also says that the
job may still run, unless the controller does not know the job.

For jobs that the controller runs itself, `run --server`, `jobs watch`,
`jobs cancel`, `logs --follow` and `ci logs --follow` ask again in the same way,
for the same 60 seconds and with the same lines on stderr. `logs --follow`
continues after the last line it printed. Such a job does not depend on its
submitter. If Ctrl-C or `jobs cancel` could not cancel it, the command names the
job, which may still run, and exits with 125, or with 130 if a further Ctrl-C
ended the wait of `run --server`.

Ctrl-C also cancels the job of a `run --server`, with or without `--detach`, that
has no job number yet, because the controller may have accepted the job already.
The command does this with the submission key, which the controller then accepts
for no other job. If the cancellation was not delivered, the command names the
key. Repeat the command with `--idempotency-key KEY` to get the job back.

A key that you chose may name a job from before. If the interrupted submission
repeats that job, Ctrl-C cancels it, as it does once the number is known. If the
key belongs to a different job, that job goes on, and the command reports the
conflict and exits with 125. If the key has no job yet, Ctrl-C uses it up: the
same command with that key then fails with a 410 status and exit code 125, so
choose a new key. Do not give one key to two different jobs at the same time: if
another client's job takes the key just after the command found it without one,
Ctrl-C cancels that job. With `--detach`, Ctrl-C cancels nothing under a key
that you chose: the command names the key and exits with 130.

### Pull job outcome

`buildpool jobs watch --pull --json ID` waits like `watch --pull`, then prints
one JSON object on one line instead of the command's output (read that with
`logs --pull`):

```json
{"id":7,"status":"failed","exit_code":null,"outcome":"timeout","error":"job exceeded its execution deadline: deadline has elapsed","worker":null,"attempt":null,"timing":{"queue_ms":181204,"source_sync_ms":null}}
```

| field | meaning |
| --- | --- |
| `id` | the job number |
| `status` | the controller's final state: `succeeded`, `failed`, `cancelled`, `interrupted`, or `unknown` when it could not be read |
| `exit_code` | the command's exit status; null when it produced none |
| `outcome` | `succeeded` (exit 0), `failed` (nonzero exit), `timeout` (execution timeout), `queue_deadline` (no slot in time), `interrupted` (worker lost or fenced; safe to resubmit), `cancelled`, `infrastructure` (Buildpool could not run the job, or its end could not be established) |
| `error` | the failure text, or null |
| `worker`, `attempt` | the worker and attempt number of a command that ran; otherwise null |
| `timing` | `{"queue_ms", "source_sync_ms"}` as the controller recorded them, or null when it recorded neither (also from a controller older than this field). `queue_ms` is the time from submission until the attempt started, plus the queue time the worker itself reported (slot acquisition and engine connection). A job that reached its queue deadline without starting reports its whole wait. A job cancelled while queued has no attempt record, so its `timing` is null. `source_sync_ms` is the time spent syncing the job's source before the command started. Either is null when not observed. Subtract `queue_ms` from wall time to get run time |

`status` and `outcome` can differ: a job whose command timed out is `failed`
with outcome `timeout`. The controller never runs a pull job a second time
(Spot retries are for controller-run jobs), so resubmit an `interrupted` job
yourself. A pull job is `interrupted` when its worker's lease lapses, the agent
fences the attempt itself (a refused lease renewal, 20 seconds without an
accepted one, a clock jump or the agent stopping), it had no result and its
session on a leased engine did not close, or a leased Spot instance is reclaimed
after its interruption notice reached the controller. An agent that stops may
fence the attempt before the command started. If the lease was not
renewed after a controller restart, or its instance was reclaimed or found gone,
`error` says so. If the agent fenced the attempt, `error` says that the agent
stopped the job, but only if its report arrived while the lease was still valid.
After that, `error` is `worker lease expired`. When the agent or the controller is
v0.14.0 or older, a job whose agent reported in time that it fenced the attempt
has status `failed` and outcome `interrupted`. A Spot engine that
disappears before the notice is processed reports `infrastructure` if its
session still closes, and `interrupted` otherwise.

A command that ran but whose result this machine did not collect (the worker
never recorded the completion, or publishing `--out` failed) reports
`infrastructure` with a null `exit_code`; its output is still in
`logs --pull`. With a controller older than this feature, a job the
controller ended without running it, such as at its queue deadline, also
reports `infrastructure`, after a 12-second wait for a completion receipt;
so does an attempt the agent fenced itself after the command ran, where a
current controller reports `interrupted`.
Results recorded by an agent older than this feature report `infrastructure`
for every execution failure.

The exit code is unchanged: the command's own status when it ran, 130 when
cancelled, 125 with the error on stderr otherwise. `logs --pull` ends with the
same error if the job was `interrupted`, its run left one on this Mac, or the
controller ended it without a command result, such as at its queue deadline. A
job that was cancelled before it ran has no error line. The
controller's reason is left out if it does not answer at that moment or is too
old to give one. `logs --pull` exits with 1 for a `failed` job, 130 for a
`cancelled` one and 125 for an `interrupted` one. A job that cannot be found
exits 125 and prints no JSON. Interrupting the watcher itself (SIGINT or
SIGTERM) exits 130 without printing JSON and leaves the job running.
`--json` needs `--pull` and cannot be combined with `--timings`.

Paths in the request, including `--out`, are resolved when the job is
submitted, so a job can be watched from any directory. A key matches a
request with the same resolved paths, platform, command, environment and
options; it does not look at the contents of the source tree. Keys are scoped
to the controller URL and `BUILDPOOL_SUBMIT_TOKEN`: after a token rotation,
earlier keys and job IDs are no longer found and a resubmission starts a new
job. Interrupting a foreground `run --pull --idempotency-key` cancels the job
unless the key was first submitted with `--detach`; then it only stops
watching.

Upgrade the pull worker before using `--detach` or `--idempotency-key`. A
worker of this version marks the state directory when it starts
(`local-jobs/durable-v1`), and the submitter refuses detached and keyed jobs
until that marker exists. Detached and keyed jobs are kept in
`local-jobs/durable/`, which v0.11.0 and older workers never scan: after a
downgrade, or while old and new workers share the state directory during a
rolling upgrade, an older worker that leases such a job fails it instead of
running it, and never deletes it. Upgrade every worker slot before
submitting detached or keyed jobs.

### Read-only control console

Run the [Buildpool control console](control-ui/README.md) on the Mac to view
multiple controllers, including their queues, jobs, worker state, utilization
and estimated AWS compute costs. The console binds to loopback and supports
private access through Tailscale Serve. Enable `BUILDPOOL_OBSERVER_TOKEN` on
each controller to give the console access to the read-only observer endpoints.

### Planned controller restarts

Set a separate `BUILDPOOL_MAINTENANCE_TOKEN` on the controller and in the
deployment supervisor. The token must have at least 24 printable
non-whitespace characters. `buildpool maintenance status` reports the
controller version, deployment generation, queued jobs, and active work.

`buildpool maintenance pause GENERATION` blocks new claims while the
controller continues accepting, reporting, and cancelling jobs. Wait for
`safe_to_stop` before restarting the process. That field includes the slots
still held by commands and exports, and the `scheduling` jobs that still wait
for a slot: they run or reach their deadline first. The replacement starts paused using the
same database. Check its version and health, then use
`buildpool maintenance resume GENERATION` to begin assigning queued jobs again.
If the drain exceeds its window, resume the same generation on the existing
process and let work continue.

Use a strictly increasing positive generation for each new maintenance
attempt. Retrying a pause or resume for the active operation is safe, and
trying to resume a different generation returns a conflict. Time spent
paused is excluded from the slot wait budget for jobs that stay queued.
Automatic rollback requires a previous version that understands the same
maintenance state and database layout.

A restart without a drain ends the jobs the controller runs itself, except those
that have not started: they wait in the queue for the next controller. It does not
end pull jobs: their leases stay in the database, and an agent that reaches the
new process in time can renew its lease or report its result. The agent or a
foreground `run --pull` can still give up while the controller is away, and
either one then ends its job. An agent stops its job 20 seconds after it sent the
last accepted renewal; a v0.13.0 agent stops it at the first renewal that fails.
A foreground submitter gives up after 60 seconds without an answer (see
[Controller outages](#controller-outages)); a v0.13.0 one cancels its job after
two failed status requests in a row. To let every job finish, drain first.

The new process holds the slots of a job until its agent reports the end or the
lease expires. That is 30 seconds from its start, or from the last renewal it
accepted. A running controller counts them by the time since boot, so setting
the clock does not change them. Then it marks the job `interrupted`. If the
controller restarts again before the agent renews, the 30 seconds continue from
the first start. A reboot begins them again. The slots are freed earlier when
the leased instance is found gone or a Spot interruption notice arrives for it.

A stopping controller assigns nothing, but keeps renewing and completing leases
and ending expired ones until its own jobs have ended. An agent that repeats a
poll because the answer was lost still gets the job leased by the first try.
Every other poll gets an empty answer.

v0.13.0 and older free every leased slot when they start, even while an agent
still runs its job. Pause and wait for `safe_to_stop` before rolling back to
one. A database restored from a backup does not know the leases made after that
backup. Before starting a controller on a restored database, or on another
machine, keep the previous controller stopped for at least 30 seconds, so that
no agent still runs a job under a lease the new one misjudges. A job that was
waiting at the time of the backup and started after it runs again.

Use `buildpool maintenance worker-pause WORKER GENERATION` before maintenance
on one worker. Managed EC2 worker names use `ec2-` followed by the instance ID.
The pause blocks new leases and idle lifecycle actions. Use `worker-status` to
wait until the worker is safe to stop. Verify its installed version, engine,
isolation, and slot readiness before calling `worker-resume WORKER GENERATION`.
The provider's independent drain flags survive a rollout resume.

An automated worker rollout uses the maintenance-authenticated
`/v1/maintenance/workers/{worker}/{generation}/runtime` endpoint. Start
with a `PUT` containing `previous_runtime_sha256` and `expected_runtime_sha256`.
Poll with `GET` until `maintenance.safe_to_stop` is true, then apply and
independently verify the exact runtime on that worker. A `POST` containing
`outcome` (`activate` or `rollback`) and `observed_runtime_sha256` reopens
lease admission only for that generation and its matching digest.

When a controller crash abandons leases, `requires_drain_verification`
keeps the worker fenced. Independently confirm that the earlier remote
executions and exports have stopped, then submit that check's `evidence_id`
and the observed predecessor's `observed_runtime_sha256` to the runtime
endpoint's `/drain` subroute. A runtime hash alone is insufficient. A
downgraded controller can conservatively leave this verification pending.

### Runtime verification for AWS fleets

An operator can enroll a configured AWS fleet through the maintenance-only
`/v1/maintenance/fleets/{fleet}` endpoint, using the fleet's configuration name.
Send the baseline `current_runtime_sha256` with a `PUT` to
`/{generation}`. Enrolled members require a proof before leasing jobs.
After independently verifying a live member, send
`observed_runtime_sha256` and `launch_template` with its exact `id` and
numbered `version` to `POST /{generation}/members/{instance-id}`. The
controller checks membership and launch template against AWS. A healthy AWS
instance alone does not qualify.

Start a transition with a higher generation, the current runtime digest,
and `candidate_runtime_sha256`. Verified members on either runtime can
serve jobs during the transition. Drain the runtime being removed before
sending `{"outcome":"activate"}` or `{"outcome":"rollback"}` to
`POST /{generation}`. The controller refuses to settle a transition while
an incompatible worker holds a lease. Enrolling a fleet requires a controller
version that understands fleet verification on subsequent restarts.

The controller exposes its replacement capability after fleet enrollment.
During a transition, the private executor can reserve one spare through
`POST /{generation}/capacity` with `{"reserve":true}`. The ordinary
reconciler owns the capacity increase and never exceeds the existing
fleet ceiling. A retirement request to `POST /{generation}/retire/{instance-id}`
requires the exact `worker_generation` of the drained member and a
`spare_instance_id` with verified readiness in the same fleet. The
controller journals and rechecks that intent before retiring the member
without reducing desired capacity. Release the reservation with
`{"reserve":false}` after the transition settles.

Retirement uses a fresh fleet observation while holding the spare worker
gate. A definitive AWS rejection of the first request allows verified
rollback and suppresses unattended retries of that intent. A lost or
ambiguous response keeps the worker fenced while reconciliation checks the
same instance.

`GET /{generation}/retire/{instance-id}?worker_generation=...` reports
`definitively_rejected` for the exact fleet and worker generations.
The status remains available while the fleet has no ready spare.

For a planned replacement, write the drained status's `generation` and
`paused_since_ms` plus the original SQLite file's `database_device` and
`database_inode` as a JSON object at the location configured by
`serve --startup-pause-file`. While that file exists, the replacement only
serves requests if the same database file contains that exact pause and has no
active jobs or leases. Remove the file before reopening admission so a later
restart can use the same database in normal operation.

### Managed upgrades

Configure the private upgrade coordinator separately from the Buildpool
controller. Set `BUILDPOOL_UPGRADE_URL` to the coordinator origin,
`BUILDPOOL_UPGRADE_ENVIRONMENT` to the target environment, and
`BUILDPOOL_UPGRADE_TOKEN` to an operator credential from your secret store.
You can also pass `--url` and `--environment` to the upgrade command.

Run `buildpool upgrade` to see the available release and choose whether to
apply it. When input or output is redirected, the command prints the
candidate list and performs no writes. Apply and decline target one exact
candidate. Use `--expected-generation` to bind a scripted decision to a
generation you inspected earlier.

```sh
buildpool upgrade apply CANDIDATE_ID
buildpool upgrade decline CANDIDATE_ID
buildpool upgrade status
buildpool upgrade status ROLLOUT_ID
buildpool upgrade policy
buildpool upgrade policy auto
```

The default `confirm` policy waits for a decision. The `auto` policy lets the
coordinator apply future eligible releases using the same checks. To restore
the default, run `buildpool upgrade policy confirm`. Policy changes govern
future requests, and status remains available during controller restarts.

Controller clients can safely repeat a submission after a lost response.
`POST /v1/submissions/workspace` and `POST /v1/submissions/storage` require an
`Idempotency-Key` header. Use the same key and identical JSON request bytes on
retry. A replay returns the original job ID, even after restart. A key bound to
another request returns HTTP 409. `GET /v1/submissions/job/{key}` recovers the job
without submitting work and returns JSON `null` when no job has been accepted.
`DELETE /v1/submissions/job/{key}` cancels an accepted job and returns its
current state. If no job has been accepted, DELETE reserves the key permanently
against future submissions and returns JSON `null`. Subsequent POSTs using
that key return HTTP 410.
The CLI negotiates this support before a new
submission and generates a key, or takes an explicit `--idempotency-key` for a
caller that needs to retry across CLI invocations.

SQLite retains the timestamps and outcome for every submitted job, including a cancellation before any worker was leased. A job can hold a slot while it is still `scheduling`. The controller sets `started_ms` after admission and before source sync on the first attempt that reaches that stage. Each recorded attempt has its own row with the worker, provider, market, outcome, and observed timings for queue, connection, AWS startup, source sync, environment setup, execution, and export. Timings and transfer bytes that cannot be observed are SQL `NULL`. An attempt that fails to connect on a slot already held for it, on a local worker or a leased AWS one, still records the time it spent as `connection_ms`; one cancelled before it tried to connect leaves it `NULL`. An abrupt controller exit can leave the last attempt without its final timings.

`buildpool jobs timings ID` separates time waiting for the controller to claim the job, time from claim to first start, and wall time after first start, including any retries. For a job that a restart returned to the queue, the claim is the one after that restart. Active jobs show elapsed time in these broad phases. Individual phase durations become available when an attempt is recorded. The report shows the time before the selected connection and any attempt time left over after the recorded phases. Connection and network checks are part of admission. EC2 wake to ready can overlap them. Use `--json` for the full timing snapshot. Existing history supplies the job stages and combined connection time. New attempts also record Dagger session and network-check time separately.

```sql
SELECT j.job_id, j.status, j.elapsed_ms, a.number, a.outcome,
       a.queue_ms, a.source_sync_ms, a.execution_request_ms
FROM job_metrics AS j
LEFT JOIN attempts AS a USING (job_id)
ORDER BY j.job_id DESC, a.number;
```

## Job network permissions

Workers must pass the isolation probe before a job starts. Upgrade the worker
bootstrap and controller together. A local engine becomes eligible once it
enforces the same rules as the EC2 workers.

Controller mode can move the full isolation probe into the background for
one static Linux VM on a Mac with an explicit Unix engine socket. Set
`BUILDPOOL_READINESS` in the controller's service environment to a JSON
object with `worker`, `engine` (the exact configured URI) and `command`
(an absolute verifier executable followed by its fixed arguments). Keep
the executable, arguments and socket forward under operator control and
outside the workspace. The checker runs with a clean environment and a
three-second deadline. It must inspect the live firewall and engine against
approved settings, exit successfully and print exactly one 64-digit hex
generation followed by a newline. The generation must change when the
worker, network policy or engine is replaced.

The controller runs the checker on every admission and polls it in the
background every five seconds. It runs the full probe at startup, after a
generation change and once the last success is 45 seconds old. An error,
a changed generation or a proof aged 60 seconds blocks new admissions until
verification succeeds again. Jobs needing the proxy still verify its key
on each admission. Without enrollment, direct mode and all other Linux
workers continue to run the full probe per job.

Jobs start with outbound network access blocked. Use repeated
`--allow-host HOST` flags for HTTPS hosts the command can reach, or
`--build-allow-host HOST` for a Dockerfile build. HTTP submissions include a
`network` object with separate `run` and `build` policies.

The controller's `[egress]` table names an absolute mode-0600 Ed25519 PEM key
in `signing_key`. Keep it outside the controller's workspace root and any
direct job's source or Docker context. Supply the corresponding public key to
the worker bootstrap.
If a Dockerfile needs HTTPS, declare `ARG BUILDPOOL_EGRESS_POLICY` before the
download steps and consume it in those steps so the host policy is part of
the cache key. Mount the `buildpool-egress-proxy` secret into `https_proxy`
only for those steps.

## AWS lifecycle

`[aws]` uses the official Rust SDK for EC2, Auto Scaling, and optional SQS events. Set `profile` to an existing AWS profile, including one bootstrapped with `aws login --profile NAME`, or use an IAM role when running on AWS. The default SSM transport needs AWS CLI v2 and the Session Manager plugin. Each worker needs a private Dagger endpoint and a working SSM agent for that transport. Supply `ops/worker/bootstrap.sh` as gzip-compressed cloud-init user data to fit the EC2 size limit. Reapply it only when the worker is idle and out of the controller config, because replacing the engine kills running jobs. A fleet's instances are replaced through the launch template, never reapplied in place. A shared engine listens on `127.0.0.1:1234` for SSM and `127.0.0.1:1235` for Tailscale.

For direct Tailscale transport, set `tailscale_dns_suffix` to your MagicDNS domain and export `BUILDPOOL_TAILSCALE_DNS_SUFFIX` and `BUILDPOOL_TAILSCALE_CLIENT_ID` in the EC2 user data before the bootstrap runs. The client ID is the public identifier of a Tailscale OpenID Connect trust credential for the EC2 instance role. Enable AWS outbound web identity federation, scope the trust credential to that role and Auth Keys write for `tag:buildpool-worker`, and restrict the role's `sts:GetWebIdentityToken` to the audience `api.tailscale.com/<client-id>` and a duration of at most 300 seconds. Use IMDSv2 with a response hop limit of one. Launch each instance with its own Tailscale state.

The bootstrap derives `buildpool-<instance-id>` from IMDSv2, enrolls through the instance role, and forwards tailnet TCP 1234 to the loopback Dagger port once the firewall and listener are ready. It checks the assigned name, tag, and forwarding configuration. Host TCP 1234 stays unused so stopping the endpoint service blocks new connections to Dagger. The worker keeps its identity on disk across stops and starts and can enroll again on boot if it needs login. If MagicDNS adds a suffix, free the expected name by removing or renaming the retired node, then rename the new node before retrying the endpoint service. Restrict the grant on `tag:buildpool-worker` to TCP 1234 from the controller. A tailnet peer with access to the Dagger engine has root-equivalent access on the worker. Omit both settings when provisioning a fresh SSM worker.

If a client vanishes, for example because its Mac loses the network or sleeps, a Tailscale worker drops its idle connections 30 seconds after the last answer, and the engine then stops the job's command. The cost is that a connection that stalls for about 30 seconds is dropped too, which interrupts the job. An outage of less than about 24 seconds, including the time Tailscale needs to reconnect, is safe. A connection with unacknowledged data to the client can still take about 15 minutes to close. This needs Tailscale 1.98 or later on the worker. The bootstrap installs the current release and ends with a warning if an older one remains. Workers provisioned before this setting get it when they are replaced or the bootstrap is reapplied. To check a worker, run this on it as root. It must print a version of at least 1.98 and both `TS_NETSTACK_KEEPALIVE` settings as `3s`:

```sh
dpkg-query --show tailscale
tr '\0' '\n' <"/proc/$(systemctl show --property MainPID --value tailscaled)/environ" | grep TS_NETSTACK_KEEPALIVE
```

One controller can hold capacity reached in different ways, such as a CI instance over SSM and development fleets over Tailscale. `[aws].tailscale_dns_suffix` is the default transport for every `[[aws.instances]]` and `[[aws.fleets]]` entry, and `[aws].interruption_queue` is the default queue for every Spot fleet. An entry overrides the transport with `transport = "ssm"`, with its own `tailscale_dns_suffix`, or with `transport = "tailscale"` to use the `[aws]` suffix. A Spot fleet can also set its own `interruption_queue`. Fixed instances and On-Demand fleets get no Spot notices, so they rely on no queue, and Buildpool rejects `interruption_queue` on an On-Demand fleet. Buildpool rejects an entry that sets both `transport = "ssm"` and a suffix, and `transport = "tailscale"` with no suffix anywhere. An entry on Tailscale can set `pull_leases_only = true` to serve only AWS pull leases (see [Outbound Linux workers on a Mac](#outbound-linux-workers-on-a-mac)); it defaults to `false`. Release 0.12 rejects the key as unknown, so remove `pull_leases_only` from the configuration before rolling a controller back to 0.12. Every `interruption_queue` must be an SQS queue URL such as `https://sqs.us-east-2.amazonaws.com/123456789012/buildpool-interruptions`; an empty value, which earlier releases accepted, is now rejected, so remove the line instead. Entries without overrides behave exactly as before.

### CPU and memory per EC2 slot

Set `slot_resources = { cpus = 4, memory_mib = 7168 }` on a Linux AWS instance
or fleet to give each leased slot a dedicated Dagger engine. Set
`BUILDPOOL_SLOT_COUNT`, `BUILDPOOL_SLOT_CPUS` and `BUILDPOOL_SLOT_MEMORY_MIB` in the
worker bootstrap environment to the same values as the controller profile.
`BUILDPOOL_SLOT_COUNT` corresponds to `slots` on an instance and
`slots_per_instance` on a fleet. The worker refuses configurations that exceed
its CPU or memory capacity after reserving host resources. The defaults reserve
one CPU and 1024 MiB, adjustable with `BUILDPOOL_HOST_RESERVE_CPUS` and
`BUILDPOOL_HOST_RESERVE_MEMORY_MIB`.

Linux cgroups enforce the slot's CPU affinity, CPU quota, and memory limit for
the engine and its descendants. The limit includes engine overhead. Additional
slots get persistent Dagger volumes of their own, while slot one retains the
existing volume. Source reuse and worktree-specific writable caches work within
each engine. Foreman and CI use the same command submission interface.

Slots use consecutive ports starting at the configured worker `port` (1234 by
default). Set `BUILDPOOL_SLOT_PORT` when using a different base. SSM forwards
directly to those loopback ports. Tailscale Serve forwards the same consecutive
tailnet ports to a separate loopback range 64 ports higher. Limit the tailnet
grant to the controller and the configured range. Update the grant when moving
ports. Reapplying the bootstrap requires the new loopback range to be outside
the worker's previous public range. Existing workers that omit `slot_resources`
continue to use their shared engine.

```sh
buildpool --config buildpool.toml manage
buildpool --config buildpool.toml run --provider aws --platform linux/amd64 \
  --spot-retries 1 --timings --image alpine:3.22 -- uname -m
buildpool --config buildpool.toml stats
```

`run` can request capacity while a job waits. In direct mode, keep `manage` running on the submitting machine to reconcile when no jobs are being submitted. Use the same state directory for both. `manage --once` performs one tick. Set `idle_seconds` to release idle capacity. A standalone instance stops with its EBS disk intact. A fleet worker is drained and retired down to the ASG minimum. Omit the setting to keep capacity warm.

For a small Spot pilot, create a dedicated Auto Scaling group (ASG) with instance-count capacity, minimum and initial desired capacity of zero, and a maximum of two instances. Use a Spot-only purchase policy, the `price-capacity-optimized` allocation strategy, Capacity Rebalancing, and multiple eligible instance types and Availability Zones. Each type must support the platform and slot count you advertise. Use the worker bootstrap in the launch template and leave scaling policies disabled so Buildpool controls desired capacity. In `buildpool.example.toml`, the example Spot fleet has two slots per instance and scales to two instances. The optional On-Demand fallback fleet can add one instance.

`--spot-retries N` opts a restartable command into Spot, including when `N` is zero. With a compatible Spot fleet configured, Buildpool tries ready Spot slots first. An AWS job waits for Spot up to its `--wait-seconds` deadline unless an On-Demand fleet sets `fallback_after_seconds` and that much time has elapsed since submission. That fleet can then serve the job or scale out within its limit. Standalone and static AWS workers do not participate in timed fallback. A compatible Mac worker remains eligible when the job permits it. Without a compatible Spot fleet, an opted-in job can use ordinary compatible workers. Jobs without Spot opt-in continue to use ordinary workers and never claim Spot.

Set `aws.spot_queue_seconds` to have Buildpool set the queue budget for Spot-eligible jobs. It overrides the submitted queue budget and leaves the command timeout independent. Set the queue budget above `fallback_after_seconds` to allow time to start fallback capacity.

For storage jobs that opt into Spot, each attempt uploads to an immutable key with a job and attempt suffix. The terminal result reports the winning object as `storage_output_key`. Consumers should fetch that key after success. Storage jobs without Spot opt-in retain the requested output key.

For notice delivery, target a dedicated standard SQS queue with a regional EventBridge rule using the following event pattern. Send the full event so Buildpool can read `detail.instance-id`.

```json
{
  "source": ["aws.ec2"],
  "detail-type": [
    "EC2 Instance Rebalance Recommendation",
    "EC2 Spot Instance Interruption Warning"
  ]
}
```

Allow `events.amazonaws.com` to perform `sqs:SendMessage` in the queue policy with the rule ARN as `aws:SourceArn`. Grant the controller `sqs:ReceiveMessage` and `sqs:DeleteMessage` on that queue and set its URL as `aws.interruption_queue`. Run one controller for the inventory and queue. Buildpool persists the drain before acknowledging the notice. With several queues, Buildpool reads every distinct queue at the same time on each pass. A notice from any queue drains the worker it names, so a rule that copies every notice into each queue is safe. A queue that cannot be read within 3 seconds holds back the Spot fleets that rely on it: they get no new placements, scaling or idle stop until it is read again. Spot jobs still wait for those fleets and move to an On-Demand fleet only after its `fallback_after_seconds`. The other queues and their fleets carry on, and a pass takes at most those 3 seconds longer. Buildpool logs a line starting with `controller reconciliation failed for interruption queue` when a queue becomes unreadable or its error changes, and one line when every queue is readable again. A job waiting for capacity reports the problem, and `buildpool manage --once` fails while it lasts. If AWS later reclaims the worker, a missing command result can be retried after EC2 confirms the loss, up to `N` times. Command results, export failures after a result, execution timeouts, and cancellations are final. A Buildpool idle scale-in selects a worker with no leases, closes admission, and then requests retirement. When AWS initiates a replacement or reclaim, jobs already leased can run for whatever time AWS leaves. Cached build state on retired fleet workers is disposable.

Before enabling Spot in production, verify real fleet scale-out from zero, instance bootstrap and registration, EventBridge delivery and SQS permissions, and a controlled interruption on a disposable Spot instance. Verify that Buildpool scales the drained fleet back to its minimum and that a real reclaim leaves the expected attempt history. [Spot interruption testing](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/initiate-a-spot-instance-interruption.html) · [EventBridge queue policy](https://docs.aws.amazon.com/eventbridge/latest/userguide/eb-use-resource-based.html)

`--timings` prints the final attempt's timings to stderr. `stats` reads p50/p95 measurements and interruption counts from the controller or the direct-mode state directory. For individual JSON records, use `jobs attempts ID` with the controller or `stats --attempts` in direct mode. Connection and AWS startup overlap queue wait. Dagger's execution request includes image preparation and cache lookup. Uploaded bytes and exact Dagger cache hits require engine telemetry and are currently unavailable in the CLI's summary. Dagger sessions carry the job and attempt labels for trace correlation.

See the [Spot pilot plan](docs/plans/spot-pilot.md) for the matched On-Demand baseline, evidence collection, and rollout gates.

## Builds

Source files are filtered using Git ignore rules and mounted under `/workspace`. Pass `--env NAME=VALUE` for declared environment variables and `--exclude GLOB` for other files to omit. Ordinary commands can replay cached results. Use `--fresh` for live tests or commands that must execute each time.

Set `source_file_cache = true` in a controller's pool configuration to reuse source file transfers across checkout paths, including CI archives without Git metadata. The controller uses `rsync` from its PATH to check file contents against a private temporary mirror outside the workspace. Dagger imports each job's filtered source from a stable path. The first import on a worker can still be cold. Sources larger than 128 MiB after filtering and sources with filters the mirror cannot apply use the ordinary import. A busy or unavailable mirror also falls back to that import. The `source_file_cache` timing flag records whether an attempt imported through the mirror.

Use `--image IMAGE` for an OCI image or `--docker-context DIR` for a directory containing a `Dockerfile`. Dagger builds the latter on the selected worker. Dockerfile builds report context transfer and image preparation together as `environment_ms`, separately from source sync and the command request.

```sh
buildpool run --source . --platform linux/amd64 --image rust:1.100.1-bookworm \
  --cache cargo-home=/usr/local/cargo/registry --cache target=/workspace/target \
  -- cargo build --locked
```

A named writable cache is keyed by the canonical source path and Linux platform. By default it persists across edits in one worktree. Distinct worktrees receive distinct cache volumes, which also means they have different action inputs when you enable those volumes. Use a regular file outside the mutable cache when exporting a build result. For example, a build wrapper can copy a binary to `/workspace/build-result`, then pass `--output build-result --out /path/to/new/file`.

Set `source_scoped_caches = ["target"]` at the top level of the pool configuration to give the cache named `target` a separate volume for each imported source tree and mount path. This prevents timestamp-based build tools such as Cargo from reusing artifacts for different input bytes when Dagger serves a restored tree with older file timestamps. An exact return to a previous tree can reuse its own artifacts if the worker still has them. Each distinct tree can create another volume on the worker. Keep content-keyed caches such as `sccache` and package downloads shared across edits by leaving their names out of the list. `--fresh` controls command replay and still lets the command use its mounted caches.

A job exit code is forwarded. Buildpool uses exit code 125 for its own failures and 130 for interruption. The job timeout includes source import and file export. Outputs are returned when the command finishes.

## CI integration

Submit a checkout using the CLI or the Rust controller client. Start the controller on a machine that can read the checkout. Define the job's toolchain in a Dockerfile and cache dependencies in worktree-scoped writable volumes. See [Build, test, and CI integration](DESIGN.md#build-test-and-ci-integration).

For Foreman installations that mount Cargo's target directory as the cache named `target`, include `source_scoped_caches = ["target"]` in the controller's active configuration. Drain the queue and let active jobs finish before restarting an existing controller with the updated binary. Then add the setting to its current config and apply it with `buildpool config apply`. Slot, check, and CI submissions can keep their existing cache names.

### Private S3 source and outputs

Set `[storage]` and `[egress]` in the controller configuration. The controller role needs `s3:GetObject` on the input prefix and `s3:PutObject` on the output prefix. Use a private bucket in the configured AWS region. The controller signs individual requests. A trusted helper on the selected Linux worker downloads the source and uploads the output directly over the worker's signed egress proxy. The job command has its own network policy.

Submit to `POST /v1/storage-jobs` or use `Client::submit_storage`. Use the same command fields as a local submission, with these source and output fields inside `job`:

```json
{
  "source": {
    "key": "inputs/<run-id>.pack",
    "revision": "<40-character Git SHA-1>",
    "format": "git-objects",
    "generation": "2026-week-49"
  },
  "output": {
    "path": "nextest.tar.zst",
    "key": "results/<run-id>.tar.zst"
  }
}
```

For `git-objects`, `scripts/stage-storage-source.py` prepares a pack of the commit and its trees at `trees.pack` and the unique raw Git blobs in `blobs/`. Upload the blobs under the configured blob prefix as `<generation>/<object-id>` and upload the tree pack under the requested input key. The producer can list the generation prefix and upload missing blobs with conditional writes. Submit after all objects are available. The controller must be allowed to assume `storage.object_cache.read_role`. Give that role read access to the blob prefix. The temporary role session and the worker's private cache are scoped to the same generation. The worker verifies downloaded blobs with Git. Attempts report source download bytes and blob hits and misses.

Omit `format` and `generation` to submit a self-contained pack with the commit, trees, and blobs. Packs may be up to 100 MiB. Checked-out files may total up to 512 MiB, with at most 100,000 tree entries. The optional output may be up to 1 GiB. Use a unique output key per run. After success, read the published key from the result or the Rust client's `storage_result` method. Buildpool uses an encrypted, conditional PUT. Storage jobs have a one-hour execution limit per attempt.

Give per-run inputs and outputs an expiration longer than your queue, execution, and result retrieval window. Rotate the blob generation periodically and retain its objects past the last time you submit jobs against that generation. Configure lifecycle rules for each prefix and abort incomplete multipart uploads. With bucket versioning, expire noncurrent versions as well. [S3 lifecycle rules](https://docs.aws.amazon.com/AmazonS3/latest/userguide/intro-lifecycle-rules.html)

## Rust client

Use `buildpool::controller::Client` with a Buildpool dependency that sets `default-features = false` when the application only calls the controller API. This keeps engine dependencies such as the AWS SDK and SQLite out of the application's dependency graph. The Buildpool CLI and applications embedding the scheduler use the default `engine` feature. The client reaches only loopback HTTP unless the `tls` feature is on, which adds HTTPS through rustls; the CLI enables it.

## Development

Use Buildpool when available and leave provider selection to the scheduler. You can also run the checks locally. Run `cargo fmt --all --check`, `cargo test --workspace --locked`, and `cargo build --workspace --locked`. For integration tests, use the pinned Dagger v0.21.12 client and engine. The job command accepts any language or tool supported by the selected image.

With the test engine listening on `127.0.0.1:1234`, run `bash tests/dagger-cache-freshness.sh /path/to/buildpool tcp://127.0.0.1:1234` to check source restoration and cache reuse through the controller.

See [the design](DESIGN.md) for provider and scheduling boundaries and [AGENTS.md](AGENTS.md) for repository and verification instructions.

### Continuous integration

Pull requests run formatting, Clippy with warnings as errors, the unit tests, the documentation build with warnings as errors, `cargo deny`, and the `scripts` job: ruff, ShellCheck, and the Python and JavaScript tests of the operator scripts, on macOS. None of these need Docker, a Dagger engine or an AWS account. Run integration checks manually with a local or remote Dagger engine. Use EC2 for checks that require AWS capacity.

### Dependency age

Every crate version in `Cargo.lock` must have been published on crates.io at least 3 days before a pull request adds it. [`.github/scripts/crate_age.py`](.github/scripts/crate_age.py) compares `Cargo.lock` with the base branch's and fails on a newer version. The only exception is the oldest release that fixes a security advisory, listed with the advisory ID in [`.github/crate-age-allow.toml`](.github/crate-age-allow.toml).

## Security

Report vulnerabilities privately through [GitHub security advisories](https://github.com/caldrin-dev/buildpool/security/advisories/new). See [SECURITY.md](SECURITY.md).

## License

Licensed under either the [Apache License 2.0](LICENSE-APACHE) or the
[MIT License](LICENSE-MIT), at your option. The published crate and standard
CLI archives include both license texts.

## Stable CLI releases

A release ships the `buildpool` executable for Apple Silicon macOS and for x86-64
and arm64 Linux. The same executable runs the controller with `buildpool serve`.

Set the workspace version in `Cargo.toml` and update `Cargo.lock` in a PR. After
it merges, request Warden approval for the exact version and merged commit on
`main`. Once the maintainer approves on the phone, ask Warden to sign and create
the tag.

```sh
release_tag=vX.Y.Z
release_commit=FULL_MERGED_COMMIT_SHA
warden request release caldrin-dev/buildpool "$release_tag" --commit "$release_commit" \
  --goal "[Buildpool release] Publish Buildpool $release_tag"
warden release tag caldrin-dev/buildpool "$release_tag"
```

Buildpool uses the shared Warden release GitHub App and a dedicated tag signing
key. The release workflow and Homebrew tap each trust that key's public half.
Warden's grant covers tag creation. GitHub Actions handles publishing. A manual
run of the Release Buildpool workflow on `main` exercises the build matrix.
[Warden release App setup](https://github.com/pecheriere/warden/blob/main/docs/github-app.md#the-release-app)

GitHub builds and smoke-tests every archive, attests the files and SHA-256
manifest, and publishes the signed tag as a release. The Homebrew tap checks
published releases on its hourly schedule and runs install tests before merging
the formula update. Check the release workflow and the tap's
[`bump` workflow](https://github.com/caldrin-dev/homebrew-tap/actions/workflows/bump.yml)
before reporting the release as available via Brew.

To start the tap update immediately after publication, run the notifier with a
Warden-authenticated GitHub token. It requests `actions:write` for the tap if
needed.

```sh
token=$(warden github token --repo caldrin-dev/buildpool) && [ -n "$token" ] && \
  GH_TOKEN="$token" scripts/notify-homebrew vX.Y.Z
```

After the tap update merges, install with `brew install caldrin-dev/tap/buildpool`.
Existing installations can [keep their local tap name](https://github.com/caldrin-dev/homebrew-tap#existing-installations)
and upgrade with `brew upgrade buildpool`.

### Rust library publishing

The signed-tag release workflow also verifies and publishes the `buildpool`
library to crates.io. The published crate uses the same workspace version and
signed commit as the binaries. GitHub publishes the binary release after
crates.io confirms the matching crate checksum. If the crate upload already
succeeded, rerunning the workflow verifies the existing checksum and continues.

The first crate needs a short-lived crates.io token with the `publish-new` scope
for `buildpool`. Store it as `CARGO_REGISTRY_BOOTSTRAP_TOKEN` in the repository's
`crates-io` Actions environment before cutting the first crate release. After it
publishes, add a [Trusted Publisher](https://crates.io/docs/trusted-publishing)
for owner `caldrin-dev`, repository `buildpool`, workflow `release.yml`, and
environment `crates-io`. Then revoke the bootstrap token and remove its secret.
Subsequent signed releases use a temporary token from Trusted Publishing.

### Worker egress proxy

The signed `vX.Y.Z` release publishes the Linux x86-64 worker proxy and its
SHA-256 checksum alongside the CLI archives, with build provenance. Enable
immutable GitHub releases and protect version tags so only the maintainer
can create them and published tags stay fixed.

Before pinning a proxy digest in the worker bootstrap, verify the binary and
checksum from the release's `vX.Y.Z` tag.

```sh
gh release download "$tag" --repo caldrin-dev/buildpool --pattern 'buildpool-egress-linux-amd64*'
shasum -a 256 -c buildpool-egress-linux-amd64.sha256
gh attestation verify buildpool-egress-linux-amd64 --repo caldrin-dev/buildpool \
  --signer-workflow caldrin-dev/buildpool/.github/workflows/release.yml \
  --source-ref "refs/tags/$tag" --deny-self-hosted-runners
```

Set `BUILDPOOL_EGRESS_PUBLIC_KEY` to the controller's Ed25519 public key
PEM when applying the worker bootstrap. The bootstrap checks the pinned
SHA-256, installs the proxy as an unprivileged systemd service, and checks
its listener on the Dagger gateway at `10.87.0.1:3128`. Take a worker out
of the pool before reapplying the bootstrap.

A token for a slot leased to a pull agent names the leased EC2 instance, and
the proxy of any other worker refuses it with 403. The pull agent also refuses a
token that names another instance than the one it leased, so such a job ends as
an infrastructure error before its command starts. The proxy's protection starts
on a worker only when its bootstrap has been applied with a proxy release that
checks the instance. The pinned `v0.2.1` does not: it ignores the instance and
honours the token on any worker, and `/attest` does not tell the two apart.
The first release after v0.15.0 checks it, once the bootstrap pins that proxy.
A proxy that checks logs at its start which instance ID it honours. The
bootstrap's service reads that ID as root from IMDSv2 before every start, and
the proxy does not start while the read fails. A proxy run without the ID
(`--worker` or `BUILDPOOL_EGRESS_WORKER`), such as on a host that is no EC2
instance, refuses every token that names one. Tokens for jobs that a
controller or a direct run executes itself, and those of older controllers,
name no instance, and every proxy that trusts the key honours them.

### Verifying releases from before the transfer

GitHub no longer serves the original attestations through the repository API.
[Archived SLSA bundles](docs/release-attestations/) cover the checksum manifests
through v0.7.3 and the worker proxy starting at v0.2.1. Use the original
workflow identity with those bundles. For example, from a checkout with tags,

```sh
tag=v0.7.3
commit=$(git rev-parse "$tag^{commit}")
scripts/verify-release-tag "$tag" "$commit" "$PWD/.github/release-signers" &&
gh release download "$tag" --repo caldrin-dev/buildpool --pattern SHA256SUMS &&
gh attestation verify SHA256SUMS --repo pecheriere/buildpool \
  --bundle "docs/release-attestations/$tag-SHA256SUMS.jsonl" \
  --cert-identity "https://github.com/pecheriere/buildpool/.github/workflows/release.yml@refs/tags/$tag" \
  --source-ref "refs/tags/$tag" --source-digest "$commit" --deny-self-hosted-runners
```

For the worker proxy, replace `SHA256SUMS` in the download, file and bundle
names with `buildpool-egress-linux-amd64`. New releases use online verification
against `caldrin-dev/buildpool`.
