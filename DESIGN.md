# Buildpool design

## One CLI and a reusable Rust library

The CLI is a client of the library. Placing a job takes a command, pinned environment, source, declared environment variables, expected platform and execution policy. A successful response carries an exit code, output streams, and optional artifacts. The CLI handles flags, local configuration, and terminal output. Cargo is one possible command. (owner's decision)

**[call]** Use Dagger's Rust client library, `dagger-sdk`, inside the executor adapter and pin it to the engine version used in integration tests. Dagger manages its own build graph, file sync, and command cache. The library owns worker selection. Add execution capabilities as supported jobs require them. [Dagger client libraries](https://docs.dagger.io/reference/client-libraries/) · [Dagger Rust API](https://docs.rs/dagger-sdk/0.21.12/dagger_sdk/)

## Worker providers

**[call]** A provider manages capacity. A worker advertises a stable identity, platform, execution capabilities, and a number of slots. An executor takes a job and a slot, runs it, and reports its result. For example, an AWS provider can launch an EC2 instance with one worker that advertises eight slots. A Mac provider can start a bounded Colima guest with one slot. The same executor can use a Dagger engine from either provider.

Buildpool accepts a configured inventory of existing engines. The AWS adapter also supports start, readiness, drain, and idle stop for a configured instance, plus scaling in configured Auto Scaling groups. AWS operations use the Rust SDK. SSM and direct Tailscale MagicDNS are selectable transports, per instance or fleet. A Tailscale instance or fleet can set `pull_leases_only`: the controller scales it, stops it when idle and drains it on interruption as usual, but offers its slots only to pull leases and never places its own jobs there, for engines only a pull agent can reach. A platform whose only AWS entries carry the flag has no controller-run worker, so its controller jobs fail at once. Each Spot fleet can read its notices from its own interruption queue, and a notice from any queue drains the worker it names. An unreadable queue holds back only the Spot fleets that rely on it, and their Spot demand does not move to On-Demand capacity before the fallback delay, so one controller can run CI and development pools side by side. The job path uses the same worker contract for either provider. [AWS SDK for Rust](https://docs.aws.amazon.com/sdk-for-rust/latest/dg/welcome.html) · [Rust Auto Scaling examples](https://docs.aws.amazon.com/sdk-for-rust/latest/dg/rust_auto-scaling_code_examples.html)

### Native macOS execution

A `darwin/arm64` worker binds to a named local Tart base. The scheduler filters candidates by platform and base image before leasing. Each lease runs in a new clone with no upstream network, clipboard, USB or audio sharing. The driver passes the argument vector and declared environment as data. It mounts a filtered source snapshot read-only and copies it into the guest. The only writable shares are the attempt output and per-slot, per-worktree caches. Source-scoped caches also include the snapshot digest. The supervisor watches the controller pipe for cancellation, stops the VM before reading outputs, and removes the clone. For the whole run it holds a lock on its slot under the Tart home, which the VM inherits, and records its clone's name in it. No Buildpool process starts a guest on a slot whose lock is held, so a restarted controller or agent cannot overlap a supervisor that is still stopping. Before it creates the clone, the supervisor forks a guard process into its own process group. The guard shares the slot lock and waits on a pipe that only the supervisor holds open, so it notices when the supervisor dies, even from SIGKILL. It then stops the recorded clone with `tart stop`, retrying until no process works on that clone, deletes the clone, clears the record and releases the slot. The clone's name is unique to the run and recorded under the lock the guard holds, so the guard cannot stop another guest. After an orderly stop the guard has nothing to do and ends before the supervisor. If the guard is killed too, or cannot delete the clone, the slot's next supervisor deletes the recorded clone. The record is cleared only once the clone's directory is gone: while it cannot be deleted, that supervisor logs the reason and fails its job rather than record a new clone over it, and each later one tries again. Clones that no slot lock records are left alone. A held slot does not block the worker's other slot. Known manual-recovery case: if both the supervisor and its guard are killed with SIGKILL while the guest runs, the orphaned `tart run` keeps the inherited lock and the slot stays held until someone stops that VM. The scheduler's refusal names the held slot and its recorded clone so the guest can be found and stopped with `tart stop`. A `tart clone` that never ends also keeps the slot after its supervisor was killed, until someone ends that process. Dagger session and network probe timings remain null. The command's output is recorded as job logs when it finishes; a cancelled or timed-out command records none. A pull agent with a `darwin/arm64` worker runs the same driver on its own Mac, from the submitter's private snapshot. Caches stay keyed by the submitting worktree, not the snapshot, and the slot needs no quarantine marker because the slot lock covers an unclean stop. A pull policy accepts a `darwin/arm64` identity only with local placement and at most two slots. See [Studio operations](ops/studio/README.md).

An operator can opt into [APFS target disks](ops/studio/README.md#apfs-target-disks).
On this worker a source-scoped target uses a second disk private to the
attempt. The cache identity also includes the operator's volume UUID.
While holding the slot lock the supervisor clones the last successful
image for this identity, or the blank template on a miss. The guest checks
the UUID and mounts the volume at its real workspace path. Clean unmount,
successful command, VM teardown and any requested export precede atomic
replacement. The next holder recovers an interrupted clone only after
sweeping the recorded VM. A separate short directory lock serializes
capacity checks and rotation across slots. Each VM writes only to its
own pending file, so rotation can reclaim saved copies without touching
another guest's disk.

### Job isolation on workers

**[call]** The worker bootstrap (`ops/worker/bootstrap.sh`) runs the engine in the host network namespace, listening only on loopback, and loads an nftables table before Docker starts. SSM uses loopback TCP 1234. Tailscale Serve forwards tailnet TCP 1234 to loopback TCP 1235 and leaves host TCP 1234 unbound so userspace Tailscale cannot reach Dagger through its same-port fallback. From a job, the engine API and the worker's own services are never reachable, and rejected connections fail at once with "No route to host". The instance metadata address is rejected too, on top of `HttpTokens=required` and a hop limit of 1. So are the tailnet, `100.64.0.0/10` and the private ranges other than the job network. If the table does not load, Docker and the engine do not start. Jobs keep their internet access for now. Engine-side fetches (image pulls and a Dockerfile's `ADD <url>`) run in the host namespace, outside these rules, and can reach the worker's loopback, the VPC, the tailnet and a metadata `GET`; only an authenticated submitter chooses those URLs. Full deny-all and the host allowlist follow, as set out in `docs/plans/2026-12-06-job-network-isolation.md`.

The worker installs the signed egress release by its pinned digest and
runs the proxy on the Dagger gateway under the `buildpool-egress` system
user. The firewall keeps that user off loopback, private and link-local
upstreams, including instance metadata. It permits DNS to the nameservers
listed at bootstrap time. Reapply the bootstrap after a private resolver
address changes. The existing forwarding policy stays active until
default-deny and the Foreman client can deploy together.

**[call]** The engine gets 120 seconds to stop, and Docker's systemd unit 150.
On an orderly stop, Dagger first marks its cache clean and then releases 128
pooled network namespaces one by one. A kill can leak network state, and one
that lands before the clean mark makes the next start discard the build cache.
Docker's default of 10 seconds barely fits an idle engine. A reapplied bootstrap
stops the engines before anything that restarts Docker. EC2 powers an instance
off after "a few minutes", so both limits stay below that. The records of those
namespaces and their address leases live in tmpfs, because on disk they would
outlive a kill and use up the job network. A host crash still costs the build
cache.

**[call]** A Tailscale worker drops a client 30 seconds after its last answer.
Serve runs in userspace, so the engine's TCP peer is the local `tailscaled`,
which always answers. Only `tailscaled` can notice that the client is gone, and
by default that takes 2 hours and 11 minutes. The bootstrap sets
`TS_NETSTACK_KEEPALIVE_IDLE=3s` and `TS_NETSTACK_KEEPALIVE_INTERVAL=3s`.
Tailscale fixes the count at 9 probes, so an idle connection closes after
3 + 9 × 3 = 30 seconds, and the engine then kills the job's command. The short
idle time leaves the most room for a network change: an outage of less than
about 24 seconds never drops a client. The settings do not cover a connection
with unacknowledged data to the client. TCP suspends keepalive then and
retransmits 15 times, with waits that double from at least 0.2 to 120 seconds,
which takes about 15 minutes. Tailscale has no setting for that limit. It should
be rare, because the connection that carries a job's request is normally idle
while the command runs. Tailscale before 1.98 ignores both settings. The
bootstrap installs the current stable release. If an older one remains, it warns
instead of failing, because the worker still runs jobs.

**[call]** The Studio's Colima engine takes these options and limits from the
worker bootstrap. `ops/studio/linux.sh` replaces an engine whose definition
changed and keeps its cache volume. `colima stop` stops Docker before the VM.
Shutting down the Mac or the VM by another path gives the engine less time:
Lima stops waiting for a VM after 30 seconds.

## First available slot

**[call]** First available means the first *ready, compatible* slot that the scheduler can claim. A stopped instance contributes no ready slots. A worker with the wrong architecture or missing execution capability cannot take the job. If all compatible slots are busy, the submission waits for a slot until its queue deadline.

**[call]** Among the jobs a controller runs itself, a free slot goes to the lowest job number that can use it. Each waiting job looks for a slot about once a second. The process keeps its waiting jobs in one line, with what each needs and which workers or slots just failed it. Whichever job looks serves the whole line in order and takes the slots on behalf of the others. It works out what each job can use at that moment, from the newest AWS inventory that any of them has read, so a new AWS worker goes to the first job in line whoever finds it. The order does not depend on who looks first, and no job waits for another to react. A database error ends the round. It fails the job that looked only if it came from that job's own question. If it came from another job's, it is logged, and the job that looked keeps the slot it got or looks again later. A job that connects to a worker is not in line, and a worker or slot it just failed on is left out for at least 5 seconds. If only a slot failed, the job can still be given the worker's other slots while it waits. A job that ends or is cancelled leaves the line and gives back a slot it has not used. A retry after a lost Spot worker and a requeued job keep their number and so their turn. A job that may use Spot joins after its first AWS inventory refresh, because it prefers Spot to a free local slot. Any other job joins at once, and can get AWS slots as soon as a job has read an inventory after it joined. The line exists only in memory: nothing in the database or the lock files changes. So it does not order the jobs of separate direct runs, or a controller job against a pull job that wants the same AWS slot.

**[call]** `max-in-flight` limits the jobs that have a slot, because those are what costs the controller: each has an engine session with its own `dagger` process, perhaps an SSM tunnel, a source sync and its output. The process and tunnel of a job that gave its slot up can come on top of that for up to 5 seconds, while its session closes. A claimed job that only waits costs its stored request in memory and a look about once a second, which reads the database. So waiting jobs do not count against the limit, but they are bounded. A job is claimed while the running jobs and the `scheduling` jobs of its own kind are together fewer than the limit, and also if no job of its kind is `scheduling`. A kind is what decides which slots a job can use: platform, provider, Spot choice and, for macOS, the base image. Every kind therefore has its oldest waiting job in line, whatever the others have queued. That holds while the limit is reached too: otherwise a younger job of another kind that already waits would get the next room. At most `max-in-flight` jobs of a kind wait. A job of a kind that no worker serves fails at once, and each claimed job starts before the next claim, so the number of kinds in line follows from the configuration. The rest stay `queued`. The bound also matters because a drain waits for all claimed jobs, and a crash counts against each of them.

**[call]** The limit is enforced where a slot is taken. A look counts the running jobs and the slots of jobs that are connecting, and gives out no more slots than are left. It holds the lock on the limit meanwhile, which a pull claim takes too, so the two cannot use the same room. A job that does not wait for a slot does wait for that room, as it would have in the queue. A slot also counts until its release is saved. If the database fails at that moment, for example because another process holds its lock, the scheduler repeats the release once its own writes have gone through, with growing pauses of up to 30 seconds after repeats that fail. If the controller stops first, the next one clears the slot when it opens the database. A lease that someone else took meanwhile is left alone.

**[call]** While any controller job is `scheduling`, a pull claim leaves one place under the limit free. Agents can use all the others. So agents that keep polling never take the last place, and once only that one is left, each place that becomes free goes to controller jobs as long as one of them can use a slot. One place is enough for all kinds, because any waiting job may take it, whatever its platform. The price is one idle place while the only waiting jobs are for a busy platform, and also while the only `scheduling` job is already connecting: the database does not say which job a connecting slot belongs to, and to guess could miss a waiting job. With a limit of 1, no pull job starts meanwhile. Several waiting jobs are sure of only that one place between them, so while they wait for a worker that is still starting, agents can take the other places, and the jobs then start one after the other as places become free. The kept place is room under the limit, not a slot: an AWS pull job can still take the EC2 slot that a waiting controller job could have used.

**[call]** An AWS inventory refresh goes on when the job that started it gets a slot, is cancelled or reaches its deadline. It also drains workers named in interruption notices, requests capacity and retires instances, so dropping it midway could lose the answer to a request or delay a notice. A notice is not lost: it leaves the queue only after the drain is saved. It runs on a blocking thread of its own, and the reconcile gate still allows only one at a time. A controller that stops or changes its config waits up to 5 seconds for a running refresh and then drops it. A direct run drops it when the process ends.

Direct mode uses OS locks in one shared state directory across invocations. Each job holds at most one admission lease, including for short deadlines and zero-wait submissions. When a later worker is free, the scheduler leaves at least half the remaining time for fallback and caps the current probe at 15 seconds. The configured slot counts are admission limits. VM budgets and Linux cgroups enforce hardware and process limits.

Linux EC2 profiles can dedicate one Dagger engine to each leased slot. The
worker verifies the engine's cgroup limits before offering it. The controller
routes the lease to that engine and checks the job's effective CPU affinity at
admission. The engine and its child processes share one CPU and RAM allocation.
The initial policy uses fixed CPU sets and a hard memory ceiling. CPU borrowing
can be added at the worker by adjusting CPU bandwidth as leases change.

A lease can end while the engine still runs the job's command, because an engine
does not notice at once that a client vanished. An engine that serves one slot
lists its sessions, so each job asks it (`engine { clients }`) after connecting
and starts no container until its own session is the only one. That needs no
guess about how long a lost client lingers. A job never shares the slot instead:
a leased job fails as an infrastructure error after 2 minutes, and its slot then
rests, as described below for engines that an agent reports. A controller-run
job gives the slot up after at most 2 minutes, or 15 seconds if it has another
slot to try. It then looks for a slot as before, also this one again after a
pause, until its queue deadline.

A job that gives a slot up before its command started, or is cancelled then,
leaves at once and frees the slot. It still closes its own session in order, in
the background and for at most 5 seconds: an engine lists the session of a
killed client for about 10 seconds, and the next job on the slot would wait for
that. A session that opens through an SSM tunnel keeps the tunnel until it has
closed. The log names the job if its session had to be killed or failed to
close. If Buildpool itself exits first, the session is cut off.

The engine drops a session from the list when it cancels the session's commands,
and does not confirm that their processes are gone; it kills them at once. A
client that comes back after the check can open a session again, but its agent
stops the job first, as the lease is over. Engines that several slots share
cannot be checked this way.

The scheduler still accounts for the physical host as one worker, so an idle
stop or fleet scale-in waits for all slots. Each slot has its own Dagger volume
and stable source mirror identity. Private writable caches keep their existing
source and worktree scope within an engine. The controller and submission API
are shared by Foreman and CI.

The Mac Studio's local Linux VM is the exception: its slots share one engine
(slot profile `shared`), with no per-slot CPU set, memory ceiling, volume or
network. This holds for the Studio controller's `studio` worker and for the
Linux pull agent that replaces it, whose one to three slots use one engine
owned by a dedicated LaunchAgent. It is accepted for this single-owner Mac,
where all jobs come from the owner's own worktrees; private writable caches
keep their worktree scope. See [Studio operations](ops/studio/README.md).

**[call]** In controller mode, one HTTP process persists jobs and coordinates slot leases in SQLite. It can dispatch to remote workers from a single workspace host, including a Mac. It resumes queued jobs after restart and records the jobs it was running itself as interrupted. A claimed job returns to the queue if it has no `started_ms` and no attempt, on a planned stop as after a crash. `started_ms` is committed before source sync and the command, so such a job has at most opened an engine session for the admission checks, and running it later cannot run it twice. That also holds after a power loss, as far as the drive keeps its promise to flush: on macOS the controller commits with `F_FULLFSYNC`, because a plain `fsync` there leaves the data in the drive's cache. A retry keeps `started_ms`, so a job between two attempts is interrupted. A crash, a kill or a power loss returns the same job to the queue at most five times. The next one interrupts it, because a job that crashes the controller during admission would otherwise be claimed first at every start and stop all work. The database cannot tell which of the waiting jobs is the cause, so others that waited through the same crashes end too. If no job is the cause and the crashes go on, this repeats with the jobs claimed next. Planned stops do not count. A pull agent runs its job outside the controller, so its lease outlives the process: the successor holds the agent slot and any EC2 slot for one full lease period from its start, and the agent can renew or complete the lease as before. The period is counted afresh because the recorded deadline is a wall-clock time and the clock may have changed. If the controller restarts again before the agent renews, the period continues from the first start, measured by the time since boot, so a restart loop cannot hold the slots of a dead agent. A running controller also judges leases by the time since boot. The database keeps each deadline as a wall-clock time, together with the difference between the two clocks that it is based on. When the wall clock is set, or has drifted by a second, the controller moves every deadline with it. Queue deadlines and history stay on the wall clock. A lease that a start finds past its deadline, by expiry or because its worker was fenced, keeps its slots for that period but can no longer be renewed. A lease also ends before the period does when its EC2 instance is found gone or reclaimed: that worker takes no new job, and the agent slot goes only to an agent process that has locked it. A stopping controller assigns nothing, but goes on renewing, completing and expiring leases until its own jobs have ended. It also returns the existing lease to an agent that repeats a poll whose answer was lost, because the agent takes an empty answer as final and the job would end without having run. Any other poll gets an empty answer. Keep the controller reachable independently of any worker pool that can scale to zero.

**[call]** The controller has no route to the engine of a leased AWS slot, so the agent that leased it reports a dead one with its completion. It does so in one case only: the engine answered no probe during the whole 10 minute setup wait. An engine that fails later is not reported, because a short restart looks the same; the next job's own wait finds a dead one. The controller then counts the worker's slots as occupied for 15 minutes. That uses the existing paths unchanged: demand moves to other capacity, a fleet scales out, idle stop and retirement keep their rules, and nothing is stopped because of a report. A fixed instance is retried afterwards, or starts with a clean record after an idle stop. An operator ends the pause early by pausing the worker for maintenance and resuming it, or by finishing a runtime rollout on it. The time is stored, so a restart neither ends nor extends the pause, and a clock set back ends it.

An agent with a broken network sees every engine as dead. A connection that the worker's host turned away proves that the network works. No answer at all proves nothing, so such reports by one identity pause one worker at a time. To pause another meanwhile, the identity must first finish a job on some other AWS worker that it leased after its last such report. A job that finishes on the reported worker during the wait or later clears it. If the slots have an engine each, a refusal then pauses only the reported slot. After the pause that slot stays the last choice until a job works on it, but its worker is an ordinary choice again. A second dead worker that stays silent to the same identity is still leased meanwhile.

An agent also reports an engine that still ran an earlier session after the job's whole 2 minute wait for it. That engine answered, so the worker and the agent's network work, and the report always pauses the one slot and never the worker. A result on another slot does not end the pause, because each slot has its own engine. The pause is the same 15 minutes. The controller cannot ask the engine when the session ends, and each retry that comes too early costs a job, because pull work is never retried implicitly. On a worker that drops the connection of a vanished client, the session is gone by then. A session that stays, such as one opened by hand, costs at most one job per pause, and none while other slots are free: after the pause the slot is the last choice until a job works on it. The controller forgets a report after 24 hours, so a session that stays longer can then cost one more job. A pool with only that slot waits out the 15 minutes, or until an operator resumes the worker. An older controller takes this reason for none and ends the job as before.

One wrong report about a dead engine therefore costs one worker for 15 minutes, and in a pool of one worker that is the whole pool. One about an earlier session costs one slot. An agent is trusted beyond that: the controller checks that the agent holds the lease, but not how long it waited or that a refusal or an earlier session is true. An agent that lies about refusals can pause every worker it gets a lease on, each for 15 minutes from the last report. It gains no way to stop an instance.

Capacity that is paused is still paid for. If every new instance of a fleet comes up with a broken engine and demand is steady, each one serves 10 minutes of waiting and then 15 minutes of pause, so the fleet needs about 2.5 times the instances it would use without the pause. `max_instances` bounds that, and jobs that wait long enough can start the On-Demand fallback.

A database call can wait about a second for a lock, so it never runs on an async runtime thread. A handler passes each unit of work to a blocking thread. That work finishes even when the client disconnects, so steps that belong together go in one unit. The exception is an agent's poll: if the agent has gone by the time its poll holds the database, the poll claims nothing, because no one would run the job. The scheduler, its jobs, reconciliation and telemetry share one blocking thread of their own. A commit there delays all of them, so the live output of a job is committed in batches: 250 ms after the first line of a batch, once it holds 256 KiB, and when the attempt ends. A failed commit is tried again after a pause that doubles from 250 ms to 30 seconds and is at least eight times as long as the failed try, up to the same 30 seconds, whatever arrives meanwhile, because each try can hold the thread for as long as the lock wait. A second thread for these writes would not help, because every commit holds the one database connection that the scheduler needs too.

**[call]** A database that another process keeps locked stops neither the controller nor a job. Every write asks for SQLite's write lock before it does anything else, so a write refused there has changed nothing and can be repeated. The first one waits 1 second. Until a write goes through again, the others fail at once, because each wait would hold up all other database work. On the scheduler's thread it holds up the jobs too: nobody reads their output or notices a cancellation, so a job that is cancelled, timed out or stopped then can lose output from at most about that first second. Meanwhile the scheduler claims nothing, and the controller's own jobs repeat each write they need, such as a job's start, its attempt and its end, every 250 ms. There is no limit to that. Stopping would interrupt the jobs that run, and the next controller could not open the database either. The last output of an attempt cannot wait like that, because a cancelled or timed-out attempt is dropped at once. The controller keeps it in memory, within the size limit of the log, and writes it just before it records the attempt or the end of the job. So the log has it when the job is terminal, and a retry's output follows it. If that write fails for another reason than the lock, the output is dropped and the job ends all the same. A controller that starts during a lock does not wait for it: it runs no job yet that a stop would interrupt, so it exits after about 4 seconds and its supervisor tries again. Reads go on. An AWS refresh has a thread of its own. During the first 4 seconds of a lock it repeats there what it must not forget: a capacity change it requested, a retirement that AWS rejected and an interruption notice. It repeats the save of the inventory too, so that its AWS calls were not for nothing. An API request that has to write gets a 503 after about 1 second, or at once if the lock has already lasted that long. Agents repeat it like any 5xx reply. While an agent repeats the end of a job after a 503, it renews the lease, which the controller accepts without a write. That holds the slot, but a locked controller has no other use for it. A 500 does not renew the lease, because the controller may never be able to save that end. Commands that submit, follow or cancel a job repeat a request that got a 503 for up to 60 seconds. Commands that change the configuration, the capacity or maintenance do not repeat it and must be run again. A controller that is told to stop cancels its running commands at once and then waits up to 10 seconds for the lock, to save their ends and to return the jobs that ran nothing to the queue. Last, it tries once more to give back the slots and gates whose release had failed. If the lock lasts longer, its successor returns the jobs that ran nothing to the queue and interrupts the others, whose last output is then missing from their logs. All this is only about a locked database: other database errors are handled as before, by each caller in its own way.

A Spot job that loses its engine counts as interrupted only once EC2 says that the instance is gone. EC2 can still call it running at first. Usually the controller asks again only if an interruption notice has marked the worker, but it cannot record a notice during a lock, so then it asks for the full 15 seconds.

An agent stops its job when no renewal is accepted for 20 seconds. The controller therefore judges a renewal that it cannot write by reading the lease, accepts it in memory, and writes it at the start of its next transaction, before anything there looks at a lease. If the controller ends before that, the renewal is lost and the job can end `interrupted`, but the slot stays held for a full lease period from the next start, which is longer than the agent goes on. The first renewal after a controller start is not accepted that way, because the period of such a lease counts from that start. The end of a job is never accepted in memory, because the agent then forgets it.

For a distributed worker protocol, have workers enforce local slot limits, renew leased jobs, and drain on shutdown. Give each lease an attempt ID so a lost worker's late completion cannot overwrite a newer attempt. On lost capacity, retry only when the caller declared the job retryable.

## Spot capacity and idle release

**[call]** Support explicitly configured Spot and On-Demand worker pools. Prefer Spot when requesting new capacity for jobs that declare they can be restarted. Keep On-Demand fallback opt-in, with a maximum size and a queue-wait threshold. For an opted-in job with a matching Spot fleet, probe ready Spot slots first. An On-Demand fleet becomes eligible when its configured queue-wait threshold elapses. Use the original submit time across attempts. Use a diversified set of eligible instance types and Availability Zones, the AWS `price-capacity-optimized` Spot strategy, and Capacity Rebalancing. Advertise slots from the CPU and RAM of the actual worker. [AWS Spot best practices](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/spot-best-practices.html) · [Capacity Rebalancing](https://docs.aws.amazon.com/autoscaling/ec2/userguide/ec2-auto-scaling-capacity-rebalancing.html)

On a rebalance recommendation or interruption notice, mark the worker draining so it cannot claim another job. Flush attempt events while time remains. If the attempt is interrupted, record a worker-loss outcome and requeue only retryable jobs, preserving the original submit time. A stale attempt cannot publish artifacts, cache results through the coordinator, or replace the trusted seed. Bound retries so a bad pool cannot continually restart work. Scale-in hooks help with planned termination. Spot reclaim can still end a running attempt on short notice. [AWS termination behavior](https://docs.aws.amazon.com/autoscaling/ec2/userguide/gracefully-handle-instance-termination.html)

**[call]** Make the idle timeout configurable per pool, with an option to keep workers warm and a minimum ready capacity that can be zero. Count a worker as idle when it has no leased work or exports in progress and the queue has no compatible job awaiting it. Atomically mark it draining before rechecking the leases and releasing capacity. For the standalone EC2 worker, stop the instance and retain its EBS cache. For fleet workers, scale the group in and terminate the chosen drained instances. Keep trusted seed snapshots outside that worker lifecycle so replacement works across Availability Zones. [EC2 stop and storage behavior](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/ec2-instance-lifecycle.html) · [Auto Scaling lifecycle](https://docs.aws.amazon.com/autoscaling/ec2/userguide/ec2-auto-scaling-lifecycle.html)

## Queue-based scaling

**[call]** Scale by worker profile using the number and age of compatible waiting jobs, the capacity they require, and the ready, busy, and starting slots. When demand exists and the pool is at zero, request initial capacity immediately. Include pending boots in the capacity already requested. Use repeated backlog observations before expanding further, and an idle window before scaling in. Limit total size and launch rate, and protect busy workers from planned scale-in. Keep a single reconciler in charge of desired capacity per pool. The Mac provider remains bounded by its configured VM capacity. [AWS queue-based scaling guidance](https://docs.aws.amazon.com/autoscaling/ec2/userguide/as-using-sqs-queue.html) · [Instance scale-in protection](https://docs.aws.amazon.com/autoscaling/ec2/userguide/ec2-auto-scaling-instance-protection.html)

Record why work is waiting, such as busy slots, workers booting, incompatible capacity, a pool limit, or unavailable Spot capacity. This helps distinguish a slow launch from a decision to let the queue wait. Only jobs with a provisionable worker profile should increase capacity for that profile.

## Job analytics

**[call]** Keep job-level timestamps and per-attempt timing and outcomes in the controller's SQLite database, outside ephemeral workers. The CLI offers a timing summary and the API provides durable events keyed by job and attempt. Later, export traces and aggregate metrics through OpenTelemetry when a collector is configured. Dagger's spans can fill in engine-side details. A native Linux executor should record the same top-level phases. [Dagger tracing](https://github.com/dagger/dagger#features) · [OpenTelemetry exporter configuration](https://opentelemetry.io/docs/specs/otel/protocol/exporter/)

| Measurement | What it answers |
| --- | --- |
| Queue wait and oldest queued job | How long did the job wait for a lease, and which constraint kept it waiting? |
| EC2 start, worker readiness, and SSM connection | How much of the wait came from bringing capacity online? |
| Source preparation, sync time, and uploaded bytes when available | How much time did local scanning and transfer cost? Did an identical worktree still send data? |
| Environment preparation, cache outcome, and command time | Did we pull or build an image, replay a cached result, or spend time executing the command? |
| Output export and total wall time | When could the caller use the result, including any retries? |
| Slot utilization, idle time, interruption count, and retry time | Did a cheaper fleet improve the outcome once idle time and rework are counted? |

Show time to a ready worker within queue wait if it overlaps. Measure each duration at its owning component, and keep unsupported metrics unknown. An engine's source-sync duration alone does not establish how many bytes crossed the network. Summarize typical and tail latencies by job profile, provider, market type, and cache outcome. Keep job and attempt IDs in traces and events so fleet metrics can aggregate without a label for every run.

## Source bytes and cache policy

**[call]** Provide an opt-in controller source mirror with one stable import path per worker. Refresh it by file content, then ask Dagger for an immutable filtered directory before releasing the mirror. This gives both Git worktrees and archive-based CI submissions the same incremental source transfer without a Git history dependency. Mutable build cache keys still use the original worktree identity.

**[call]** For private S3 CI storage, transfer the source and output between S3 and the selected worker. A trusted helper checks out the requested commit and passes its immutable filtered tree to the command. A separate helper mounts the regular output file and creates the result object conditionally. Short-lived credentials belong to these helpers. A source may reference content-addressed Git blobs instead of transferring a full pack. Only the helper can write the worker's Git blob cache, and it verifies each missing object before caching it. Each storage attempt records download bytes and blob cache hits and misses.

**[call]** Keep Dagger's filtered directory sync in the first version. Record elapsed time and bytes before adding a transfer service. If first-sync cost matters, use a Git base plus local changes or implement missing-blob upload using the Remote Execution API's CAS protocol. Dagger's directory sync already gives fast repeats on one worktree path. Hash-first transport can reduce the first upload for another path with identical files. [Dagger file-sync internals](https://github.com/dagger/dagger/blob/main/internal-docs/mutablecache.md#what-callers-actually-get) · [REAPI CAS](https://github.com/bazelbuild/remote-apis/blob/main/build/bazel/remote/execution/v2/remote_execution.proto)

**[call]** Keep writable caches private to each worktree. Later, a successful trusted main run can publish a shared seed. Worktrees consume a read-only seed or a private copy and publish results only to their own scope. Keep the platform and toolchain identity in shared artifact keys.

**[call]** For caches listed in `source_scoped_caches`, include the content digest of the directory imported by Dagger and the mount path in the per-worktree volume key. Dagger can serve restored source bytes with the timestamps of an earlier snapshot. A persistent timestamp-based build cache can then reuse artifacts for different input bytes. Get the digest and directory ID from the same import so the job and the volume use the same source tree. Repeated content can reuse its volume, and each distinct tree can consume additional cache space. Caches whose entries are already keyed by their inputs can continue to persist across edits.

## Validation

Submit builds and tests through Buildpool when available. Let the scheduler choose compatible local or EC2 capacity. Direct local builds support bootstrapping and host-specific checks. Keep optional deployment details in the untracked `AGENTS.local.md`.

Validate execution behavior and timing with a real Dagger engine, which can run in a local Linux VM. Use AWS to verify EC2 lifecycle and fleet behavior. For the single-box lifecycle, exercise wake from stopped, suppressing idle stop during an active job, and one clean idle stop. Before scaling the fleet, verify scale-out from zero, accounting for pending capacity, race-free scale-in, a simulated Spot interruption on retryable and non-retryable attempts, and stale completion rejection. Test hundreds of registered slots and concurrent claims against the coordinator. Verify Mac runtime limits and parity on the Mac host.

## Build, test, and CI integration

Buildpool provides the same language-agnostic job interface for builds, tests, and CI. Callers decide which commands can run remotely and how to handle infrastructure failures. Buildpool owns source transfer, worker selection, leases, execution, cancellation, and metrics. A Rust integration can use the controller client with `default-features = false` to omit the engine dependencies.

Provision dependencies such as PostgreSQL in the test environment. Validate filesystem and network isolation, cancellation, and cache separation in Buildpool. Add nested sandbox support when a supported workload requires it.

When integrating an existing test suite, verify worktree-relative working directories, live output, reporting of command exits and infrastructure failures, and cleanup on disconnect. A CI integration should submit required and scheduled checks for a specific commit and report results against that commit.
