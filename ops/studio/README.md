# Studio operations

The controller runs as a user LaunchAgent. It starts at login and continues
while the screen is locked. After a reboot, unlock the encrypted Containers
volume and log in to the account that owns the Keychain items. The controller
must be the sole owner of the AWS pool.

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

The source filter uses the same conservative rules as the controller mirror.
Unsupported ignore patterns, nested repository subdirectories and oversized
file inventories fail closed. Only the staged copy, the cache directories
and the output directory are shared. The guest cannot access the original
checkout. Tart clones are deleted after completion, cancellation and timeout.
Check for orphaned `bp-job-` clones after a forced host shutdown. Never
delete a running clone or the configured base.

## Console, backups and checks

With Python 3.11 or later, run `python3 ops/studio/services.py install` to
install or update these three LaunchAgents. This leaves the controller and
worker running. Use a persistent Python installation. The console only reads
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
   a snapshot with `python3 ops/studio/services.py backup`, and stop the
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
python3 ops/studio/install.py --previous-stopped \
  --snapshot "$HOME/Library/Application Support/Buildpool Backups/last-drained.sqlite" \
  --binaries /path/to/verified-binaries --key /path/to/egress.pem \
  --workspace /path/to/worktrees
```

The restore command refuses to overwrite an existing installation. Review
`buildpool-studio config show` and the console before resuming traffic. If
rolling back to a Linux-only release, remove the Tart worker from the
active configuration with the newer binary before switching versions.

## Verification

Run `python3 -B -m unittest discover -s ops/studio` and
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
