# Studio operations

The controller runs as a user LaunchAgent. It starts at login and continues
while the screen is locked. After a reboot, unlock the encrypted Containers
volume and log in to the account that owns the Keychain items. The controller
must be the sole owner of the AWS pool.

## Linux engine

`bash ops/studio/linux.sh` provisions the private `buildpool` Colima profile.
Run it again after a change to the engine pin, its options or `engine.sh`, and
once on a profile provisioned before the engine had a 120 second stop timeout.
Run it from a checkout whose `ops/worker/bootstrap.sh` is committed, during an
idle window: when the engine's definition changed, it stops the engine, removes
the container and creates a new one, which fails the jobs still running. The
`dagger-engine-cache` volume and its build cache stay. If creating the new
container fails after the old one was removed, there is no engine until
`linux.sh` is rerun successfully.

When the definition is the same, the container is kept. The run still rewrites
Docker's systemd drop-in, which gives the unit 150 seconds to stop, and starts a
stopped engine. It may also restart a running engine whose DNS settings are
stale, which fails its jobs, so use an idle window then too. It does not touch
other profiles, such as a hand-made `bp-0jo`.

Stop the VM with `colima stop buildpool`, which stops Docker and waits for the
engine first. `colima stop --force` kills it. `limactl stop` and a Mac shutdown
or logout with the VM running do not stop Docker first, and Lima waits only 30
seconds for the VM, so a busy engine can be killed and lose its cache.

## macOS jobs

Install Tart with `brew install openai/tools/tart`. Run `bash ops/studio/macos.sh`
to clone the pinned Golden Gate Xcode 27.2 image to
`/Volumes/Containers/buildpool-tart`. Keep the base stopped. A new checkout
of the base uses 6 vCPUs and 16 GiB of RAM per running VM. The VM image is
large, so check free space before provisioning.

Use the native binary from this checkout. Exercise it against a temporary
controller first with `python3 ops/studio/accept.py /path/to/buildpool`.
Then append this entry to the active configuration during an idle window.

```toml
[[workers]]
name = "studio-macos"
provider = "mac"
platform = "darwin/arm64"
engine = "tart://buildpool-golden-gate"
slots = 2
```

The image argument selects the exact local base allowed by the worker.
From a checkout under the configured workspace, run

```sh
buildpool-studio run --platform darwin/arm64 --image buildpool-golden-gate \
  --cache derived=/workspace/DerivedData --fresh -- xcodebuild -version
```

Tart uses its guest agent over a VM socket. A disconnected datagram pair
backs the virtual NIC. macOS submissions reject host allowlists, Dockerfiles
and storage transfers. Package dependencies must be present in the base,
the submitted tree or an existing private cache. The working directory
is the guest user's workspace. Use relative paths. Cache mount arguments
under `/workspace` map to the corresponding relative directories. Caches are
private to the base, slot, source path, cache name and mount. Names in
`source_scoped_caches` also include the filtered input digest. macOS runs
each command afresh. Only the requested regular output file is exported.

### APFS target disks

Opt in on a trusted Mac worker by setting `BUILDPOOL_TART_TARGET_UUID`
in the environment of the process running Buildpool. This is the uppercase
APFS **volume** UUID of a blank 16 GiB raw disk image. Keep the template at
`$TART_HOME/buildpool-apfs/<UUID>.img` with mode 0600 inside a private 0700
directory owned by the worker. Use an absolute, canonical Tart home on APFS.
Prepare the image separately in a clean maintenance guest. Verify that only
the expected blank volume is present, the build user can write it and
`diskutil` can mount and unmount it as that user. Use a new UUID when
replacing a template or refreshing a base under the same name.

Set `source_scoped_caches = ["target"]` and request
`--cache target=/workspace/target`. Only this cache uses the extra disk.
Other caches retain their original mount numbers. A successful command
must release all open files there before exit. The guest unmounts the
volume before reporting success. The worker never mounts guest filesystems.
The reported APFS hit indicates an existing disk for the filtered source.
The command always runs, including on a hit.

The worker keeps up to two successful revisions per worktree and four
across its Tart home. It reserves room for up to two additional in-flight
clones. Allow 96 GiB for these six sparse files at full size, plus the
template and VM space. Admission requires at least 64 GiB free and another
64 GiB for each other pending disk. When space is low, the worker removes
the oldest other saved revisions one at a time and checks free space after
each removal. It preserves the requested revision and active clones. If
space is still short, admission fails before launch. Stop admission and drain before
changing the template or clearing this disposable cache. Unset the
variable to return to shared directories. Existing archives and attached
disks use independent storage.

The source filter uses the same conservative rules as the controller mirror.
Unsupported ignore patterns, nested repository subdirectories and oversized
file inventories fail closed. Only the staged copy, the cache directories
and the output directory are shared. The guest cannot access the original
checkout. Tart clones are deleted after completion, cancellation and timeout,
and a guard process stops and deletes the guest of a supervisor that was killed.
Check for orphaned `bp-job-` clones after a forced host shutdown. Never
delete a running clone or the configured base.

## Console, backups and checks

Run this to install or update these three LaunchAgents:

```sh
uv run --no-project --python 3.13 python ops/studio/services.py install
```

The scripts need Python 3.11 or later and refuse an older one, such as the
Python 3.9 that macOS ships as `python3`. The LaunchAgents keep running under
the interpreter that ran install, so use a persistent Python installation, as
this command does. A later install may use another interpreter. When one of the
three does not stop or start, install says so, goes on with the others and
exits non-zero. Install leaves the controller and worker running. The console only reads
the Studio controller, including its AWS inventory, and binds to
[127.0.0.1:7380](http://127.0.0.1:7380). It uses the observer Keychain item.
The separate CI controller and tailnet publishing are outside this setup.

The backup agent takes an online SQLite snapshot at login and every 24 hours,
checks its integrity, and keeps seven timestamped files and a hard link to the
latest snapshot with an empty queue and no leases. These private files contain
job history and inputs. They reside under
`~/Library/Application Support/Buildpool Backups` on the same Mac.
They protect against database damage, not loss of the Mac or disk. They do
not include signing keys, Keychain contents, VM disks or credentials.

Every five minutes, the health agent checks a live controller snapshot through
the console, the Linux engine and proxy, firewall services, guest DNS
resolution of the image registry and backup age. It
also checks the Tart base after `operations/macos-enabled` is present. It
sends a local notification on changes in failed checks. Inspect
`~/Library/Application Support/Buildpool/operations/health.json` for the
timestamp and current errors and `~/Library/Logs/Buildpool` for service logs.

### Retiring the Studio controller

Take a last snapshot, stop the controller, and move
`dev.buildpool.controller.plist` out of `~/Library/LaunchAgents`. While that
plist is there, a stopped controller counts as down: launchd starts it again at
the next login, and health fails until then. Once it is gone and the job is not
loaded, the controller is retired. Run install: it removes the console and
backup LaunchAgents and keeps the snapshots. From then on

- health skips the controller, console and backup checks and reports
  `"controller": "retired"` in `health.json`. It goes on checking the Linux
  engine while `dev.buildpool.worker` is installed, the Tart base and the pull
  agents;
- the workers still listed in the old controller database no longer hold a pull
  agent, and install leaves `run-controller.sh` as it is;
- `services.py backup` takes no snapshot and exits zero, so the last snapshots
  are never rotated out.

To bring the controller back, first stop each pull agent that would share a
Tart home or Linux engine with a worker in its old configuration: remove the
agent's `worker.toml` and run install. Install does not stop a running agent for
you once the controller is loaded. Then put the controller's plist back, load it
and run install.

## Pull agents for the cloud controller

`services.py install` also manages the agents that serve the cloud controller
from this Mac through its pull listener. Each agent slot runs as the
LaunchAgent `dev.buildpool.pull-<agent>-<slot>`. It starts at login, restarts
on failure and has 60 seconds to cancel its job and clean up when it stops.
Logs are in `~/Library/Logs/Buildpool/pull-<agent>-<slot>.err.log`. Every
agent runs `~/.local/bin/buildpool-ohio`, which install copies from
`pull-agent.sh`. Install also copies `guest-dns.sh`, and `pull-engine-check.sh`
as `engine-check.sh`, to `~/.local/state/buildpool-ohio`.

| Agent | Directory | Keychain items | Worker in `worker.toml` |
| --- | --- | --- | --- |
| `linux` | `~/.local/state/buildpool-ohio` | `dev.buildpool.ohio.worker`, `.submit` | `provider = "mac"`, `linux/arm64`, one to three slots, the `engine.sock` in that directory |
| `macos` | `…/buildpool-ohio/macos` | `dev.buildpool.ohio.macos.worker`, `.submit` | `provider = "mac"`, `darwin/arm64`, `tart://buildpool-golden-gate`, at most two slots |
| `aws` | `…/buildpool-ohio/aws` | `dev.buildpool.ohio.aws.worker`, `.submit` | `provider = "aws"`, `tailscale://<suffix>:<port>` and `[leased_egress] public_key` |

The agents share the binary `~/.local/state/buildpool-ohio/buildpool`.
Install skips them all until it exists. An agent is enrolled when its
`worker.toml` exists. Install runs one LaunchAgent per configured slot and
says why it skips each agent that is not enrolled. The macOS agent uses the
Tart home of the Studio controller. Until that controller is retired, the agent
does not start while the controller's configuration still has a `darwin/arm64`
worker or cannot be read. Drain that worker and remove it from the configuration first.

The Linux agent's slots share one Dagger engine in one Colima VM, the same
shared-engine model as the Studio controller's own `studio` worker (slot
profile `shared`): concurrent jobs share the engine's CPU, memory, cache
volume and `dagger` network, and only Buildpool's private per-worktree caches
separate them. One more LaunchAgent, `dev.buildpool.pull-linux-engine`, owns
that engine. It starts the Colima profile, checks guest DNS and the pinned
engine, then holds the only forward of the guest's engine socket to
`~/.local/state/buildpool-ohio/engine.sock`, and launchd restarts it when the
forward drops, after removing the socket file the dead forward left behind.
Slots only wait for that socket to accept a connection (up to 15 minutes, which
covers a cold Colima start): they never start, check or restart the VM or the
engine, so a slot that stops or restarts never touches the other slots' jobs.
Once a slot's worker runs, the slot only passes signals and the exit code
through. The worker (Buildpool 0.13.0 or later) leases new work only while the
engine answers an HTTP/2 probe, and the gate never stops a running job. The
engine agent owns only the ssh forward: when it restarts (or the forward drops),
every forwarded connection drops, although the engine container usually keeps
running. Jobs running at that moment keep their lease but lose their Dagger
session and end as a failed infrastructure error, not as cancelled, and are not
retried locally. Install holds the Linux agent, with the reason, when its
`worker.toml` `engine` is not `unix://<agent directory>/engine.sock`. Install starts the engine
agent before the slots whenever the Linux agent is enrolled and runs, keeps it
when the slot count changes, and removes it, after the slots, when
`worker.toml` is removed. Health checks it once, as `pull_linux_engine`, and
probes the engine through its socket.

By default the engine agent uses the Colima profile `bp-0jo` and its engine
container `dagger-test`. To use another profile, write `colima.conf` in the
agent directory, one `key=value` per line, and run install:

    profile=buildpool
    container=dagger-engine

Each key may appear once. Names start with a letter or digit and may hold
letters, digits, `_`, `.` and `-`. Blank lines and lines that start with `#`
are ignored. Install and health refuse any other line, Colima's `default`
profile and a profile without `colima.yaml` under
`/Volumes/Containers/colima`. Install passes the checked names to the engine
agent and restarts it for a new choice once no Linux slot runs a job (see
"Restarts after an update"). Editing the file changes nothing until install runs. The
engine container must run the pinned engine image and serve
`/var/lib/buildpool-engine/engine.sock` in the guest. Only a profile
provisioned by `linux.sh` does: a profile from `ops/worker/bootstrap.sh`
serves its engine over TCP, so the engine check fails and the engine agent
restarts until the profile is fixed. Install holds the Linux agent while
`colima.conf` names `buildpool`, the profile of the Studio controller's own
Linux worker, and that worker is still in the Studio controller's
configuration, the configuration cannot be read, or `dev.buildpool.worker`
(`run-worker.sh`) is loaded. Health reports the same. Set `slots` in
`worker.toml` to 1 to 3 and run install: it starts or stops the slot
LaunchAgents for the change.

Install writes the wrapper before `guest-dns.sh` and `engine-check.sh`. Slots
read neither script, and only the engine agent does, which install starts or
restarts after both are in place, so no running wrapper reads scripts newer
than itself.

### Restarts after an update

Install records a digest of the scripts each LaunchAgent reads in its plist, as
`BUILDPOOL_SCRIPTS`: the wrapper and controller URL for a slot, and the wrapper,
`guest-dns.sh` and `engine-check.sh` for the engine agent. An unchanged one keeps
running across installs. A changed one restarts between jobs. A slot's worker
holds `state/<worker>-<slot>.lock` while it polls or runs a job, so install takes
that lock first, which also keeps the slot from leasing during the restart. The
engine agent restarts only while install holds the lock of every Linux slot. It
keeps those locks until the new engine answers, and for at least six seconds,
because an idle slot trusts its last engine probe for five. When the engine does
not answer within five minutes, install releases the slots, reports it, leaves
the Linux slots as they are and exits non-zero. The slots lease nothing until the
engine answers.

Install waits up to five minutes for the engine and then up to five minutes for
the slots, and restarts idle slots without waiting for busy ones. It never cuts
a job to restart. It leaves a slot or engine that stays busy on its old scripts,
prints it and exits non-zero: run install again later. If install is killed, the
system releases its locks and the slots go on leasing.

A LaunchAgent plist that install cannot read, or that has no `ProgramArguments`,
stays as it is, because install cannot tell whose it is. Install prints it, goes
on with the other agents and exits non-zero. Move the file away and run install
again.

For jobs that allow build or run hosts, add the worker's egress signing key to
`worker.toml`, after the `[[workers]]` table:

    [egress]
    signing_key = "/Users/<you>/Library/Application Support/Buildpool/egress.pem"

`signing_key` is an absolute path to a regular file, not a symlink, with mode
0600, owned by the agent's user. The table takes only `signing_key` and
`proxy`, an HTTP URL with a host and optional port (default
`http://10.87.0.1:3128`). The engine's local egress proxy must trust the matching public key, as it
does in the Studio's `buildpool` profile (`linux.sh`); a profile bootstrapped
with another key refuses the jobs. Install and health check the path and its
mode. Health also compares fingerprints of public keys, as `pull_linux_egress`:
Homebrew's `openssl` derives the agent's public key from the file, and the proxy
in the guest answers `/attest` with the key it trusts. The private key is never
copied to the agent directory or the guest, or logged, and
an invalid `[egress]` table holds the agent like any other `worker.toml` error.

To enroll the macOS or AWS agent, the cloud controller's pull policy needs
an identity for it with its own worker and submit credential hashes. The
macOS identity is `"darwin/arm64"` and local; the AWS one has
`"placement": "aws"`. See "Outbound Linux workers on a Mac" in the top-level
README. Store each credential as a login Keychain item for the current
account under the names above. Credentials are never written to disk, plists
or logs. Write the agent's `worker.toml` with the worker's name, then run
install.

The controller's pull origin is set once, by `CONTROLLER` in
`pull_agents.py`. Install writes it to
`~/.local/state/buildpool-ohio/controller-url`, which the agents and the
submitter read when they start. Submit with
`buildpool-ohio [--agent macos|aws] run [options] -- command`, which uses the
Linux agent by default. A job submitted with `--detach` is followed with
`buildpool-ohio [--agent …] logs [-f|--follow] [--after N] [--json] [--failed] ID`,
`watch [--timings|--json] ID` and `cancel ID` (`watch --json` prints the machine-readable
outcome described in the top-level README under "Pull job outcome"), which run `logs --pull`, `jobs watch --pull` and
`jobs cancel --pull` with the same fixed configuration, state directory and
submit token as `run`. ID is the positive integer job ID. Use the same `--agent`
that submitted the job: another agent's state directory does not have the job.
Do not add `--pull`; the wrapper does. Like `run`, they refuse every option that
starts with `--server`, `--config`, `--state-dir` or `--dagger`, deliberately
including longer names. `-h` and `--help` print usage without reading the Keychain.
A new wrapper or origin reaches a running slot when install restarts it.

The agents share the binary `~/.local/state/buildpool-ohio/buildpool`, which
install does not write. It runs `buildpool --version` on it and needs
`MINIMUM_VERSION` of `binary_version.py` or later. With an older binary, one
that has no `--version` (0.13.0 and earlier), a pre-release, or one that
crashes, hangs or does not run, install leaves the wrapper, the scripts and
every enrolled agent as they are and says why in one `Pull agent binary:` line.
With an enrolled agent it exits non-zero and health fails `pull_binary`; with
none it exits zero. Replace the binary, then run install. A binary built from a
checkout also prints its commit, which for a release is the commit of its tag.

Install stops a slot only when its agent's `worker.toml` is removed or no
longer configures that slot. When an enrolled agent has an error, such as an
invalid `worker.toml`, a missing worker Keychain item, a Keychain that cannot
be queried, or a Studio controller that still has its macOS worker, install
leaves that agent's slots as they are, prints the error and exits non-zero.
It does the same for a slot that launchd does not stop or start, and for a
`dev.buildpool.pull-*` plist it did not write. After `launchctl bootout`,
install waits until launchd reports the job unloaded, up to the job's
`ExitTimeOut`, or 60 seconds if that is longer, plus 15 seconds, before it
removes a plist or starts a replacement.

Install retires the earlier hand-made `dev.buildpool.ohio` LaunchAgent when
it runs `~/.local/bin/buildpool-ohio worker`, which cancels a job it is
running. It refuses to start the Linux agent beside a `dev.buildpool.ohio`
that runs anything else or is loaded without its plist: boot out and remove
that LaunchAgent first. It confirms launchd has unloaded the hand-made job
before it starts `pull-linux-1`, and loads the hand-made job again if
`pull-linux-1` does not start. It keeps the hand-made plist, the previous
wrapper and the files only that setup used (`studio-guest-dns.sh`,
`studio-engine-check.sh` and `worker.log`) in
`~/.local/state/buildpool-ohio/pre-bp-0jo.13`.

The health agent has a check per slot of each enrolled agent, named
`pull_<agent>_<slot>`. It fails when the slot is not installed, is not
running, or is quarantined by an `.unclean` marker, and for the Linux agent
when the engine does not answer through the forwarded socket. An invalid
`worker.toml` fails `pull_<agent>`, and an installed slot of an agent that is
no longer enrolled or a plist that install did not write fails its own check.
While the macOS agent is enrolled or has a slot installed, `pull_macos` also
fails when the Studio controller's configuration still has a `darwin/arm64`
worker or cannot be read.

## Guest DNS

Colima's own DNS setup binds a guest dnsmasq to the guest's DHCP address.
Guests on the shared `user-v2` network can swap addresses when they boot in
a different order, and Colima stops refreshing that setup once apt lists a
newer dnsmasq. `guest-dns.sh` removes that dnsmasq and points the guest at
the network's resolver from Lima's cloud-init data, which is fixed. The
egress firewall allows DNS only to that address. The worker runs the script
before it forwards the engine socket, so a mismatch stops the worker with a
`guest-dns:` error in the worker's error log under `~/Library/Logs/Buildpool`
and never serves jobs. The Linux
provisioner runs it before the bootstrap writes the firewall.
`services.py install` copies the current worker scripts to an installed
Studio. The worker uses them at its next start.

## Controller start script

`services.py install` also copies `run-controller.sh` to an installed Studio
controller, which uses it at its next start. Install never restarts the
controller. The script reads the directory that holds the submitted worktrees
from `~/Library/Application Support/Buildpool/workspace-root`. To change it,
write an absolute path there and restart the controller when it is idle. An
older installation has that path in its LaunchAgent or its own copy of the
script: install takes it from there once. When it finds none, or the path is not
a directory, it leaves the old script in place, says so and exits non-zero.

## AWS credentials

The controller uses the `buildpool` AWS profile, which assumes the
`buildpool` IAM role. Its source is the `buildpool-operator` IAM user, read
by `aws-credentials.sh` from the login Keychain item
`dev.buildpool.aws-operator`. The item holds the `credential_process` JSON
(`Version`, `AccessKeyId`, `SecretAccessKey`). Don't source the profile from
an `aws login` session: it expires within a day and stops AWS capacity until
someone signs in again.

```ini
[profile buildpool]
role_arn = arn:aws:iam::<account-id>:role/buildpool
source_profile = buildpool-operator
region = us-east-2

[profile buildpool-operator]
credential_process = "/Users/<account>/Library/Application Support/Buildpool/aws-credentials.sh"
region = us-east-2
```

`services.py install` copies the helper with the worker scripts. The AWS SDK
reads the profile when the controller starts. After changing it,
pause admissions, restart the controller and check its log for
`reconciliation failed`.

## Recovery on a clean Studio

1. Drain the original controller, verify zero active jobs and leases, take
   a snapshot with
   `uv run --no-project --python 3.13 python ops/studio/services.py backup`, and stop the
   original controller. Keep its state for rollback. A snapshot with
   unfinished jobs needs manual reconciliation before use.
2. Restore a trusted matching binary set under one directory with names
   `buildpool`, `dagger` and `session-manager-plugin`. Restore the egress
   signing key separately. Configure the AWS profiles (see AWS credentials), Tailscale grants and
   three login Keychain items named `dev.buildpool.api-token`,
   `dev.buildpool.maintenance-token` and `dev.buildpool.observer-token`
   for the current account. Use distinct, randomly generated tokens.
3. Install Colima, Docker CLI, OpenSSL, Tart and Python. Mount the encrypted
   volume at `/Volumes/Containers` and create its private `colima` directory.
   Use a trusted checkout. The Linux provisioner builds the proxy from HEAD
   inside the VM and uses the worker bootstrap's pinned engine, firewall,
   DNS wrapper and proxy service. Existing profiles are checked in place.
4. With the previous controller stopped, run

```sh
uv run --no-project --python 3.13 python ops/studio/install.py --previous-stopped \
  --snapshot "$HOME/Library/Application Support/Buildpool Backups/last-drained.sqlite" \
  --binaries /path/to/verified-binaries --key /path/to/egress.pem \
  --workspace /path/to/worktrees
```

The restore command refuses to overwrite an existing installation. Review
`buildpool-studio config show` and the console before resuming traffic. If
rolling back to a Linux-only release, remove the Tart worker from the
active configuration with the newer binary before switching versions.

## Verification

Run `uv run --no-project --python 3.13 python -B -m unittest discover -s ops/studio` and
`shellcheck ops/studio/*.sh ops/studio/buildpool-studio`. The acceptance
script requires a real Mac and two free VM slots. It uses an isolated
database, compiles Swift, checks Xcode and resource limits, tests filtering,
cache reuse and cancellation, and exports the version report.

### Studio worker status

When provider inventory has no lifecycle for the forwarded Linux socket or
Tart, the installed console uses the five-minute Studio checks. After a
successful check, both workers show Standby with no leases and Busy with
one or more leases. Worker details distinguish the persistent Linux engine
from the macOS base image. The console lists on-demand macOS slots
separately from running capacity. The console marks checks stale after ten
minutes or when the controller goes stale. Worker details show the last
check time. The console never receives local diagnostic text.

The Studio health agent reads the dedicated Colima profile and Tart base
sizes after successful probes. It also reads the active configuration
through a read-only SQLite connection for standalone EC2 workers on
older controllers. Only numeric resource profiles are returned for
matching workers. Dynamic EC2 fleet limits come from observer telemetry.
