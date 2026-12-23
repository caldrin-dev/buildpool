#!/usr/bin/env bash
# Buildpool worker bootstrap: EC2 user data, and safe to reapply over SSM on an
# idle worker that is out of the controller config (see DESIGN.md, "Job
# isolation on workers"). Ubuntu 24.04 only: `destroy table` needs nft 1.0.8+ and kernel 6.3+.
set -Eeuo pipefail

tailnet_client=${BUILDPOOL_TAILSCALE_CLIENT_ID:-}
tailnet_suffix=${BUILDPOOL_TAILSCALE_DNS_SUFFIX:-}
engine_port=1234
if [[ -n "$tailnet_client$tailnet_suffix" ]]; then
  dns_label='[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?'
  dns_suffix="^($dns_label\\.)+$dns_label$"
  if [[ ! "$tailnet_client" =~ ^[A-Za-z0-9_-]{1,128}$ ||
        ${#tailnet_suffix} -gt 253 || ! "$tailnet_suffix" =~ $dns_suffix ]]; then
    printf '%s\n' 'Set both BUILDPOOL_TAILSCALE_CLIENT_ID and BUILDPOOL_TAILSCALE_DNS_SUFFIX to valid values.' >&2
    exit 2
  fi
  # Userspace Tailscale dials the same host-loopback port when Serve has
  # no handler. Keep Dagger on a different port so withdrawing Serve closes 1234.
  engine_port=1235
fi

slot_count=${BUILDPOOL_SLOT_COUNT:-}
slot_cpus=${BUILDPOOL_SLOT_CPUS:-}
slot_memory=${BUILDPOOL_SLOT_MEMORY_MIB:-}
slot_port=${BUILDPOOL_SLOT_PORT:-}
host_cpus=${BUILDPOOL_HOST_RESERVE_CPUS:-1}
host_memory=${BUILDPOOL_HOST_RESERVE_MEMORY_MIB:-1024}
if [[ -n "$slot_count$slot_cpus$slot_memory$slot_port" ]]; then
  slot_port=${slot_port:-1234}
  positive_integer='^[1-9][0-9]{0,8}$'
  nonnegative_integer='^(0|[1-9][0-9]{0,8})$'
  if [[ ! "$slot_count" =~ $positive_integer || ! "$slot_cpus" =~ $positive_integer ||
        ! "$slot_memory" =~ $positive_integer || ! "$slot_port" =~ $positive_integer ||
        ! "$host_cpus" =~ $nonnegative_integer || ! "$host_memory" =~ $nonnegative_integer ]]; then
    printf '%s\n' 'Set valid BUILDPOOL_SLOT_COUNT, BUILDPOOL_SLOT_CPUS and BUILDPOOL_SLOT_MEMORY_MIB together.' >&2
    exit 2
  fi
  engine_port=$slot_port
  if [[ -n "$tailnet_client" ]]; then
    # Keep the two ranges disjoint so a withdrawn tailnet endpoint has no
    # same-port loopback fallback, including when another slot is running.
    engine_port=$((slot_port + 64))
  fi
  if ((slot_count > 64 || slot_port < 1024 || engine_port + slot_count - 1 > 65535)); then
    printf '%s\n' 'The slot engine port range must fit in ports 1024 through 65535 and at most 64 slots.' >&2
    exit 2
  fi
  if [[ $(stat -fc %T /sys/fs/cgroup) != cgroup2fs ]]; then
    printf '%s\n' 'Buildpool resource slots require cgroup v2.' >&2
    exit 2
  fi
  read -r -a cpu_ids <<<"$(python3 -c 'import os; print(*sorted(os.sched_getaffinity(0)))')"
  memory_mib=$(awk '/^MemTotal:/ { printf "%d", $2 / 1024 }' /proc/meminfo)
  if ((slot_count * slot_cpus + host_cpus > ${#cpu_ids[@]} ||
       slot_count * slot_memory + host_memory > memory_mib)); then
    printf '%s\n' 'Buildpool slot allocations and host reserve exceed the worker CPU or RAM capacity.' >&2
    exit 2
  fi
fi

EGRESS_TAG='v0.2.1'
EGRESS_SHA256='eb7042dda442106aae8f7d7b14352893a4efe55d640f728e28a03baa7bee4543'
if [[ ! "$EGRESS_SHA256" =~ ^[0-9a-f]{64}$ ]]; then
  echo 'the worker needs a verified egress release digest' >&2
  exit 1
fi
: "${BUILDPOOL_EGRESS_PUBLIC_KEY:?set the controller Ed25519 public key in PEM format}"

# A failed apply must not leave an engine running on a half-applied worker.
# The trap never aborts itself, so a failing cleanup step does not hide the
# original exit status.
egress_download=
# On an orderly stop, Dagger first marks its cache clean and then releases its
# network pool. A kill can leak network state, and one that lands before the
# clean mark makes the next start discard the build cache. An idle stop takes
# about 8 of Docker's default 10 seconds, so allow more. Docker's own stop limit
# (TimeoutStopSec below) must stay longer than this.
engine_stop_seconds=120
engines=()
stop_engines() {
  local containers
  engines=()
  containers=$(docker ps -aq --filter 'name=^/?dagger-engine(-slot-[0-9]+)?$') || return
  if [[ -n "$containers" ]]; then
    mapfile -t engines <<<"$containers"
    docker stop -t "$engine_stop_seconds" "${engines[@]}"
  fi
}

remove_engines() {
  stop_engines || return
  if ((${#engines[@]})); then docker rm "${engines[@]}"; fi
}

cleanup_on_failure() {
  local status=$?
  set +e
  if [ -n "$egress_download" ]; then
    rm -f -- "$egress_download"
  fi
  if [ "$status" -ne 0 ]; then
    systemctl stop buildpool-egress.service
    remove_engines || systemctl stop docker.socket docker.service
  fi
  return "$status"
}
trap cleanup_on_failure EXIT

umask 022

ENGINE_IMAGE='registry.dagger.io/engine:v0.21.12@sha256:b4a1a7b7b663e0da98d7f4c675762d40d78d7e507a5756c4f1015a0e1dd6380a'

# 1. The user and every file, before any package install: apt starts Docker as
# soon as it installs it, and Docker must find the firewall requirement then.
# The nftables file needs the user when it loads.
if ! id buildpool-egress >/dev/null 2>&1; then
  useradd --system --no-create-home --shell /usr/sbin/nologin buildpool-egress
fi

install -d -m 0755 /etc/buildpool /etc/docker /etc/systemd/resolved.conf.d \
  /etc/systemd/system/docker.service.d /etc/sysctl.d

printf '%s\n' "$BUILDPOOL_EGRESS_PUBLIC_KEY" >/etc/buildpool/egress.pub

resolver_file=/run/systemd/resolve/resolv.conf
resolvers_v4=$(awk '$1 == "nameserver" && $2 ~ /^[0-9.]+$/ {
  printf "%s%s", sep, $2; sep=", "
}' "$resolver_file")
resolvers_v6=$(awk '$1 == "nameserver" && $2 ~ /:/ && $2 ~ /^[0-9a-fA-F:.]+$/ {
  printf "%s%s", sep, $2; sep=", "
}' "$resolver_file")
if [ -z "$resolvers_v4$resolvers_v6" ]; then
  echo "no IP nameservers found in $resolver_file" >&2
  exit 1
fi

resolver_rules() {
  if [ -n "$resolvers_v4" ]; then
    printf '    ip daddr { %s } meta l4proto { tcp, udp } th dport 53 accept\n' "$resolvers_v4"
  fi
  if [ -n "$resolvers_v6" ]; then
    printf '    ip6 daddr { %s } meta l4proto { tcp, udp } th dport 53 accept\n' "$resolvers_v6"
  fi
}

cat >/etc/buildpool/buildpool.nft <<EOF
destroy table inet buildpool
destroy table bridge buildpool

table inet buildpool {
  chain input {
    type filter hook input priority filter - 10;
    iifname "dagger*" ct state established,related accept
    iifname "dagger*" ip daddr 10.87.0.1 tcp dport 3128 accept
    iifname "dagger*" counter reject with icmpx admin-prohibited
  }

  chain forward {
    type filter hook forward priority filter - 10; policy drop;
    iifname "dagger*" ip daddr 169.254.169.254 counter reject with icmpx admin-prohibited
    iifname "dagger*" ip6 daddr fd00:ec2::254 counter reject with icmpx admin-prohibited
    iifname "dagger*" ip daddr 100.64.0.0/10 counter reject with icmpx admin-prohibited
    iifname "dagger*" oifname "tailscale0" counter reject with icmpx admin-prohibited
    iifname "dagger*" ip daddr { 10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16 } ip daddr != 10.87.0.0/16 counter reject with icmpx admin-prohibited
    iifname "dagger*" counter reject with icmpx admin-prohibited
    ct state established,related accept
  }

  chain loopback {
    type filter hook prerouting priority raw;
    iifname != "lo" ip daddr 127.0.0.0/8 counter drop
  }

  chain output {
    type filter hook output priority filter - 10;
    meta skuid "buildpool-egress" jump egress_output
  }

  chain egress_output {
    ct state established,related accept
$(resolver_rules)
    oifname "tailscale0" counter reject with icmpx admin-prohibited
    ip daddr { 0.0.0.0/8, 10.0.0.0/8, 100.64.0.0/10, 127.0.0.0/8, 169.254.0.0/16, 172.16.0.0/12, 192.168.0.0/16 } counter reject with icmpx admin-prohibited
    ip6 daddr { ::/128, ::1/128, fc00::/7, fe80::/10 } counter reject with icmpx admin-prohibited
  }
}

table bridge buildpool {
  chain forward {
    type filter hook forward priority filter - 10;
    meta ibrname "dagger*" counter drop
  }
}
EOF

cat >/etc/systemd/system/buildpool-firewall.service <<'EOF'
[Unit]
Description=Buildpool worker firewall
Before=docker.service

[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/usr/sbin/nft -f /etc/buildpool/buildpool.nft

[Install]
WantedBy=multi-user.target
EOF

cat >/etc/systemd/system/docker.service.d/buildpool.conf <<'EOF'
[Unit]
Requires=buildpool-firewall.service
After=buildpool-firewall.service

[Service]
TimeoutStopSec=150
EOF

# The proxy honours a leased slot's token only on the instance it names. Its own
# user cannot reach the metadata service, so root reads the ID at every start,
# which also keeps an image of this worker from carrying the ID along. If the
# read fails, the proxy does not start. At boot and at later restarts systemd
# tries again; an apply of this bootstrap stops with the error.
install -d -m 0755 /usr/local/libexec
cat >/usr/local/libexec/buildpool-egress-worker <<'EOF'
#!/usr/bin/env bash
set -euo pipefail

metadata=http://169.254.169.254/latest
request=(curl --fail --silent --show-error --noproxy '*' --max-time 3
  --retry 4 --retry-all-errors --retry-delay 1)
token=$("${request[@]}" --request PUT \
  --header 'X-aws-ec2-metadata-token-ttl-seconds: 60' "$metadata/api/token")
if [[ ! "$token" =~ ^[A-Za-z0-9+/=_.-]+$ ]]; then
  echo 'the metadata service returned no valid session token' >&2
  exit 1
fi
instance=$(printf 'header = "X-aws-ec2-metadata-token: %s"\n' "$token" |
  "${request[@]}" --config - "$metadata/meta-data/instance-id")
if [[ ! "$instance" =~ ^i-([0-9a-f]{8}|[0-9a-f]{17})$ ]]; then
  echo 'the metadata service returned no EC2 instance ID' >&2
  exit 1
fi
printf 'BUILDPOOL_EGRESS_WORKER=%s\n' "$instance" >"$1"
EOF
chmod 0755 /usr/local/libexec/buildpool-egress-worker

# The `-` before the environment file matters: systemd also reads it for
# ExecStartPre, which writes it. A proxy release older than the setting ignores
# it and honours bound tokens on any worker.
cat >/etc/systemd/system/buildpool-egress.service <<'EOF'
[Unit]
Description=Buildpool job egress proxy
Requires=docker.service buildpool-firewall.service
After=docker.service buildpool-firewall.service
PartOf=docker.service
StartLimitIntervalSec=0

[Service]
Type=exec
User=buildpool-egress
EnvironmentFile=-/run/buildpool-egress.env
ExecStartPre=+/usr/local/libexec/buildpool-egress-worker /run/buildpool-egress.env
ExecStart=/usr/local/bin/buildpool-egress serve --listen 10.87.0.1:3128 --public-key /etc/buildpool/egress.pub
Restart=on-failure
RestartSec=1s
NoNewPrivileges=yes
ProtectSystem=strict
PrivateTmp=yes
CapabilityBoundingSet=

[Install]
WantedBy=multi-user.target
EOF

cat >/etc/docker/daemon.json <<'EOF'
{"iptables": false, "ip6tables": false, "bridge": "none"}
EOF

# The engine's dnsmasq binds the wildcard :53 in the host namespace, so
# systemd-resolved's stub listener has to go.
cat >/etc/systemd/resolved.conf.d/buildpool.conf <<'EOF'
[Resolve]
DNSStubListener=no
EOF
ln -sf /run/systemd/resolve/resolv.conf /etc/resolv.conf

# Docker no longer sets this once its iptables handling is off.
cat >/etc/sysctl.d/90-buildpool.conf <<'EOF'
net.ipv4.ip_forward=1
EOF

# 2. Packages and the SSM agent.
export DEBIAN_FRONTEND=noninteractive
apt_retry() {
  local attempt
  for attempt in 1 2 3 4 5; do
    if "$@"; then
      return 0
    fi
    sleep $((attempt * 5))
  done
  return 1
}
apt_retry apt-get -o DPkg::Lock::Timeout=300 update -qq
# On a reapply, installing docker.io can restart Docker, and restarting the
# firewall below always does. Both would stop the engines with the timeout they
# were created with, 10 seconds on an older worker. Stop them here first: Docker
# leaves an explicitly stopped `unless-stopped` container down when it restarts.
# From here a failed apply leaves no engine, as the trap above does for any
# failure. Reapplying replaces the stopped engines and keeps their caches.
if systemctl is-active --quiet docker.service; then stop_engines; fi
apt_retry apt-get -o DPkg::Lock::Timeout=300 install -y -qq curl docker.io nftables
systemctl enable --now snap.amazon-ssm-agent.amazon-ssm-agent.service

egress_download=$(mktemp /usr/local/bin/.buildpool-egress.XXXXXX)
curl --fail --silent --show-error --location --proto '=https' --proto-redir '=https' \
  --retry 3 --max-time 120 --output "$egress_download" \
  "https://github.com/caldrin-dev/buildpool/releases/download/$EGRESS_TAG/buildpool-egress-linux-amd64"
printf '%s  %s\n' "$EGRESS_SHA256" "$egress_download" | sha256sum --check --status
chmod 0755 "$egress_download"
mv -f "$egress_download" /usr/local/bin/buildpool-egress
egress_download=

# 3. Load the firewall before Docker. `enable --now` would load nothing on a
# reapply, because the oneshot unit stays active, so restart it.
nft -c -f /etc/buildpool/buildpool.nft
systemctl daemon-reload
systemctl enable buildpool-firewall
# If Docker was down above, the install may have started it and its engines.
if systemctl is-active --quiet docker.service; then stop_engines; fi
systemctl restart buildpool-firewall
sysctl --system >/dev/null
systemctl restart systemd-resolved

withdraw_slot_forwards() {
  local previous=$1
  local count public_base engine_base status index public target matches conflicts
  # Foreground forwards disappear when their owning service stops. Do this
  # before binding replacement engines, even if this apply selects SSM.
  if [[ -f /etc/systemd/system/buildpool-tailscale-worker.service ]]; then
    systemctl disable --now buildpool-tailscale-worker.service
  fi
  if [[ -z "$tailnet_client" ]]; then
    if [[ -f "$previous" ]]; then
      # Userspace Tailscale can forward the same port without Serve. Keep the
      # daemon stopped across reboots when retiring a managed tailnet endpoint.
      systemctl disable --now tailscaled.service
    elif systemctl is-active --quiet tailscaled.service || systemctl is-enabled --quiet tailscaled.service; then
      printf '%s\n' 'Disable Tailscale before provisioning an SSM-only worker.' >&2
      return 1
    fi
    return 0
  fi
  if ! systemctl is-active --quiet tailscaled.service; then
    # With an existing Buildpool registration, verify the persisted mappings
    # before allowing the daemon and its replacement listeners to coexist.
    [[ ! -f "$previous" ]] || systemctl start tailscaled.service
  fi
  systemctl is-active --quiet tailscaled.service || return 0
  status=$(tailscale serve status --json)
  if [[ -f "$previous" ]]; then
    count='' public_base='' engine_base=''
    count=$(awk -F= '$1 == "BUILDPOOL_TAILSCALE_SLOT_COUNT" {print $2}' "$previous")
    public_base=$(awk -F= '$1 == "BUILDPOOL_TAILSCALE_SLOT_PORT" {print $2}' "$previous")
    engine_base=$(awk -F= '$1 == "BUILDPOOL_TAILSCALE_ENGINE_PORT" {print $2}' "$previous")
    count=${count:-1}
    public_base=${public_base:-1234}
    engine_base=${engine_base:-1235}
    if [[ ! "$count" =~ ^[1-9][0-9]?$ || ! "$public_base" =~ ^[1-9][0-9]{0,4}$ ||
          ! "$engine_base" =~ ^[1-9][0-9]{0,4}$ ]] ||
       ((count > 64 || public_base + count - 1 > 65535 || engine_base + count - 1 > 65535)); then
      printf '%s\n' 'Cannot verify the previous Buildpool Tailscale port ranges.' >&2
      return 1
    fi
    if ((public_base < engine_port + ${slot_count:-1} && engine_port < public_base + count)); then
      printf '%s\n' 'The previous Tailscale public range overlaps the replacement Dagger listeners.' >&2
      return 1
    fi
    for ((index=0; index<count; index++)); do
      public=$((public_base + index))
      target="127.0.0.1:$((engine_base + index))"
      matches=$(jq --arg port "$public" --arg target "$target" '
          .TCP[$port].TCPForward as $forward |
          $forward == $target or
          ($port == "1234" and $target == "127.0.0.1:1235" and $forward == "127.0.0.1:1234")
      ' <<<"$status")
      if [[ "$matches" == true ]]; then
        tailscale serve --tcp="$public" off
      fi
    done
    status=$(tailscale serve status --json)
  fi
  conflicts=$(jq --argjson first "$engine_port" --argjson count "${slot_count:-1}" '
      any((.TCP, .Foreground[]?.TCP) | .[]? | .TCPForward // empty;
          test("^(127\\.0\\.0\\.1|localhost|\\[::1\\]):[0-9]+$") and
          ((split(":")[-1] | tonumber) as $port | $port >= $first and $port < $first + $count))
  ' <<<"$status")
  if [[ "$conflicts" != false ]]; then
    printf '%s\n' 'An existing Tailscale forward targets a replacement Dagger listener.' >&2
    return 1
  fi
}
withdraw_slot_forwards /etc/buildpool/tailscale-worker.env

# A controlled reapply can follow a recent Docker start or rollback.
systemctl reset-failed docker.service docker.socket
systemctl restart docker

# 4. Replace the engines, keeping their cache volumes.
previous_slot_engines=$(docker ps -aq --filter label=buildpool.slot-engine=true)
remove_engines
if [[ -n "$slot_count$previous_slot_engines" ]]; then
  # Slot 1's bridge shrinks from /16 to /24 when enabling allocations.
  # Clear the reserved bridges only after all their engines have stopped.
  for ((number=1; number<=64; number++)); do
    bridge="dagger-bp${number}0"
    if ((number == 1)); then bridge=dagger0; fi
    if ip link show dev "$bridge" >/dev/null 2>&1; then
      ip link delete dev "$bridge" type bridge
    fi
  done
fi

verify_slot_limits() {
  local name=$1 id pid group quota period effective memory swap
  read -r id pid < <(docker inspect -f '{{.Id}} {{.State.Pid}}' "$name")
  group=$(awk -F: '$1 == 0 { print $3 }' "/proc/$pid/cgroup")
  # Dagger moves itself into an init subgroup. Docker applies the caps at
  # the container's cgroup above it, where they constrain all descendants.
  while [[ -n "$group" && "$group" != / && ${group##*/} != "$id" && ${group##*/} != "docker-$id.scope" ]]; do
    group=${group%/*}
  done
  if [[ -z "$group" || "$group" == / ]]; then
    printf 'Cannot locate the cgroup for %s.\n' "$name" >&2
    return 1
  fi
  group="/sys/fs/cgroup$group"
  read -r quota period <"$group/cpu.max"
  read -r memory <"$group/memory.max"
  read -r swap <"$group/memory.swap.max"
  effective=$(awk -F, '{ for (i=1; i<=NF; i++) { n=split($i,range,"-"); count+=(n==2 ? range[2]-range[1]+1 : 1) } } END { print count }' "$group/cpuset.cpus.effective")
  if [[ ! "$quota" =~ ^[0-9]+$ || ! "$memory" =~ ^[0-9]+$ || "$swap" != 0 ]] ||
     ((quota != period * slot_cpus || effective != slot_cpus || memory != slot_memory * 1048576)); then
    printf 'The kernel resource limits for %s differ from its allocation.\n' "$name" >&2
    return 1
  fi
}

# Network namespaces and their address leases end with the container, so keep
# their records in tmpfs. On disk they outlive a kill or power loss, and two of
# those use up a slot's /24, after which its engine cannot start.
engine_options=(--privileged --network host --restart unless-stopped
  --stop-timeout "$engine_stop_seconds" --tmpfs /var/lib/cni --tmpfs /var/lib/dagger/net)
if [[ -z "$slot_count" ]]; then
  docker run -d --name dagger-engine "${engine_options[@]}" \
    -v dagger-engine-cache:/var/lib/dagger \
    "$ENGINE_IMAGE" \
    --addr "tcp://127.0.0.1:$engine_port" --network-name dagger --network-cidr 10.87.0.0/16
else
  install -d -m 0755 /etc/buildpool/dagger-bin
  # Engines share the host network and must serialize their CNI iptables
  # operations even though their filesystems are separate.
  touch /etc/buildpool/dagger-xtables.lock
  cat >/etc/buildpool/dagger-bin/dnsmasq <<'EOF'
#!/bin/sh
# Dagger generates a DNS config per bridge. Bind only that interface so
# all slot engines can share the host network namespace.
for executable in /usr/sbin/dnsmasq /usr/bin/dnsmasq; do
  if [ -x "$executable" ]; then exec "$executable" --bind-dynamic "$@"; fi
done
exit 127
EOF
  chmod 0755 /etc/buildpool/dagger-bin/dnsmasq
  for ((index=0; index<slot_count; index++)); do
    number=$((index + 1))
    name="dagger-engine-slot-$number"
    cache="dagger-engine-cache-slot-$number"
    network="dagger-bp$number"
    if ((index == 0)); then name=dagger-engine; cache=dagger-engine-cache; network=dagger; fi
    allocation=("${cpu_ids[@]:host_cpus+index*slot_cpus:slot_cpus}")
    cpuset=$(IFS=,; printf '%s' "${allocation[*]}")
    docker run -d --name "$name" --label buildpool.slot-engine=true \
      "${engine_options[@]}" --cgroupns private \
      --cpus "$slot_cpus" --cpuset-cpus "$cpuset" \
      --memory "${slot_memory}m" --memory-swap "${slot_memory}m" \
      --env "_EXPERIMENTAL_DAGGER_ENGINE_NAME=buildpool-slot-$number-c$slot_cpus-m$slot_memory" \
      --env PATH=/buildpool-bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin \
      -v /etc/buildpool/dagger-bin:/buildpool-bin:ro \
      -v /etc/buildpool/dagger-xtables.lock:/run/xtables.lock -v "$cache:/var/lib/dagger" \
      "$ENGINE_IMAGE" --addr "tcp://127.0.0.1:$((engine_port + index))" \
      --network-name "$network" --network-cidr "10.87.$index.0/24"
    verify_slot_limits "$name"
  done
fi

# Docker brings up the bridge as the engine starts. The service retries its
# bind after reboot. A bootstrap stops here if the restart fails, such as on a
# failed metadata read, and then checks that the proxy is listening.
systemctl enable buildpool-egress.service
systemctl restart buildpool-egress.service
curl --fail --silent --show-error --noproxy '*' --retry 12 --retry-all-errors \
  --retry-delay 1 --max-time 2 http://10.87.0.1:3128/attest >/dev/null

# Clients connect to tailscaled, so only it can notice that one vanished. By
# default it takes over 2 hours, and the job's command runs on as long. Drop the
# client 30 seconds after its last answer instead: 3 idle, then 9 unanswered
# probes (Tailscale fixes the count) 3 apart. See DESIGN.md.
write_tailscaled_env() {
  cat >"$1" <<'EOF'
FLAGS="--tun=userspace-networking"
TS_NETSTACK_KEEPALIVE_IDLE=3s
TS_NETSTACK_KEEPALIVE_INTERVAL=3s
EOF
}

# Tailscale before 1.98 ignores the keepalive settings without a message. The
# worker still runs jobs then, so warn instead of failing the apply.
check_tailscale_keepalive() {
  local version
  version=$(dpkg-query --show --showformat='${Version}' tailscale) || version=unknown
  if [[ "$version" =~ ^([0-9]{1,6})\.([0-9]{1,6})(\.|$) ]] &&
     ((10#${BASH_REMATCH[1]} * 1000000 + 10#${BASH_REMATCH[2]} >= 1000098)); then
    return 0
  fi
  printf 'WARNING: Tailscale %s ignores the keepalive settings, which need 1.98 or later. %s\n' "$version" \
    'If a client vanishes, its job can keep running here for over 2 hours. Upgrade Tailscale and reapply.' >&2
}

if [[ -n "$tailnet_client" ]]; then
  install -d -m 0755 /etc/systemd/system/tailscaled.service.d /usr/local/libexec
  write_tailscaled_env /etc/buildpool/tailscaled.env
  cat >/etc/systemd/system/tailscaled.service.d/50-buildpool-userspace.conf <<'EOF'
[Unit]
Requires=buildpool-firewall.service
After=buildpool-firewall.service

[Service]
EnvironmentFile=/etc/buildpool/tailscaled.env
EOF
  printf 'BUILDPOOL_TAILSCALE_CLIENT_ID=%s\nBUILDPOOL_TAILSCALE_DNS_SUFFIX=%s\n' \
    "$tailnet_client" "$tailnet_suffix" >/etc/buildpool/tailscale-worker.env
  printf 'BUILDPOOL_TAILSCALE_SLOT_COUNT=%s\nBUILDPOOL_TAILSCALE_SLOT_PORT=%s\nBUILDPOOL_TAILSCALE_ENGINE_PORT=%s\n' \
    "${slot_count:-1}" "${slot_port:-1234}" "$engine_port" >>/etc/buildpool/tailscale-worker.env

  cat >/usr/local/libexec/buildpool-tailscale-worker <<'EOF'
#!/usr/bin/env bash
set -euo pipefail

metadata=http://169.254.169.254/latest
token=$(curl --fail --silent --show-error --noproxy '*' --max-time 3 \
    --request PUT --header 'X-aws-ec2-metadata-token-ttl-seconds: 60' "$metadata/api/token")
[[ "$token" =~ ^[A-Za-z0-9+/=_.-]+$ ]]
instance=$(printf 'header = "X-aws-ec2-metadata-token: %s"\n' "$token" | \
    curl --config - --fail --silent --show-error --noproxy '*' --max-time 3 "$metadata/meta-data/instance-id")
unset token
[[ "$instance" =~ ^i-([0-9a-f]{8}|[0-9a-f]{17})$ ]]
hostname="buildpool-$instance"
tag=tag:buildpool-worker
count=${BUILDPOOL_TAILSCALE_SLOT_COUNT:-1}
public_base=${BUILDPOOL_TAILSCALE_SLOT_PORT:-1234}
engine_base=${BUILDPOOL_TAILSCALE_ENGINE_PORT:-1235}
bindings=$(jq -cn --argjson count "$count" --argjson public "$public_base" --argjson engine "$engine_base" '
    [range($count) | {port: ($public + . | tostring), target: ("127.0.0.1:" + ($engine + . | tostring))}]')

# Port ownership was checked during bootstrap. A later manual Serve rule
# must be cleared before this service can start.
serve_config=$(tailscale serve status --json)
if ! jq -e --argjson bindings "$bindings" '
    .TCP as $ports | all($bindings[]; $ports[.port] == null)
' <<<"$serve_config" >/dev/null; then
    printf '%s\n' 'A Buildpool Tailscale port already has a persistent forward or could not be verified.' >&2
    exit 1
fi

# After a boot, Docker may take a moment to start the engines.
listeners_ready() {
    local slot public engine listeners
    for ((slot=0; slot<count; slot++)); do
        public=$((public_base + slot))
        engine=$((engine_base + slot))
        listeners=$(ss -H -ltn "( sport = :$engine )" | awk '{ print $4 }')
        [[ "$listeners" == "127.0.0.1:$engine" ]] || return 1
        [[ -z "$(ss -H -ltn "( sport = :$public )")" ]] || return 1
    done
}
for ((attempt=0; attempt<20; attempt++)); do
    if listeners_ready; then break; fi
    sleep 1
done
if ! listeners_ready; then
    printf '%s\n' 'Dagger must listen on the private loopback ports and leave every Tailscale port free.' >&2
    exit 1
fi

state=
for ((attempt=0; attempt<20; attempt++)); do
    state=$(tailscale status --json | jq -r .BackendState) || state=
    case "$state" in Running|NeedsLogin|Stopped) break ;; esac
    sleep 2
done
case "$state" in
    Running) ;;
    NeedsLogin)
        tailscale up --client-id="$BUILDPOOL_TAILSCALE_CLIENT_ID?ephemeral=false&preauthorized=true" \
            --audience="api.tailscale.com/$BUILDPOOL_TAILSCALE_CLIENT_ID" \
            --hostname="$hostname" --advertise-tags="$tag" --accept-dns=false \
            --accept-routes=false --ssh=false --timeout=120s
        ;;
    *) printf 'Unexpected Tailscale state: %s\n' "$state" >&2; exit 1 ;;
esac
status=$(tailscale status --json)
expected_dns="$hostname.$BUILDPOOL_TAILSCALE_DNS_SUFFIX."
jq -e --arg dns "$expected_dns" --arg tag "$tag" \
    '.BackendState == "Running" and .Self.DNSName == $dns and .Self.Tags == [$tag]' <<<"$status" >/dev/null || {
    printf 'Expected Tailscale worker %s with %s. Observed: ' "$expected_dns" "$tag" >&2
    jq -c '{state:.BackendState,name:.Self.DNSName,tags:.Self.Tags}' <<<"$status" >&2
    exit 1
}
tailscale serve status --json | jq -e '[.AllowFunnel[]?] | all(. == false)' >/dev/null || {
    printf '%s\n' 'Disable Tailscale Funnel on this worker before serving the Dagger engine.' >&2
    exit 1
}
# Foreground Serve withdraws the forward when this unit stops, including on a
# daemon restart. A persisted forward could bypass the next readiness check.
serve_pids=()
stop_serving() {
    if ((${#serve_pids[@]})); then kill "${serve_pids[@]}" 2>/dev/null || true; fi
}
trap stop_serving EXIT
for ((slot=0; slot<count; slot++)); do
    public=$((public_base + slot))
    target="127.0.0.1:$((engine_base + slot))"
    tailscale serve --tcp "$public" "tcp://$target" &
    serve_pid=$!
    serve_pids+=("$serve_pid")
    # Let each foreground Serve call register before starting another one.
    # Concurrent read-modify-write requests for the Serve config can race.
    registered=no
    for ((attempt=0; attempt<10; attempt++)); do
        if ! kill -0 "$serve_pid"; then break; fi
        if tailscale serve status --json | jq -e --arg public "$public" --arg target "$target" '
            any(.Foreground[]?; .TCP[$public].TCPForward == $target)
        ' >/dev/null; then
            registered=yes
            break
        fi
        sleep 0.2
    done
    if [[ "$registered" != yes ]]; then
        printf 'Tailscale did not register the private Dagger forward on port %s.\n' "$public" >&2
        exit 1
    fi
done
for ((attempt=0; attempt<10; attempt++)); do
    if ! kill -0 "${serve_pids[@]}"; then break; fi
    if tailscale serve status --json | jq -e --argjson bindings "$bindings" '
        . as $config | all($bindings[];
            . as $binding | $config.TCP[$binding.port] == null and
            any($config.Foreground[]?; .TCP[$binding.port].TCPForward == $binding.target and
                ([.AllowFunnel[]?] | all(. == false))))
    ' >/dev/null; then
        systemd-notify --ready
        wait -n "${serve_pids[@]}"
        exit 1
    fi
    sleep 1
done
printf '%s\n' 'Tailscale did not report all private Dagger slot forwards.' >&2
exit 1
EOF
  chmod 0755 /usr/local/libexec/buildpool-tailscale-worker

  cat >/etc/systemd/system/buildpool-tailscale-worker.service <<'EOF'
[Unit]
Description=Buildpool private Dagger endpoint
Wants=network-online.target
Requires=tailscaled.service buildpool-firewall.service
After=network-online.target tailscaled.service buildpool-firewall.service docker.service
PartOf=tailscaled.service
StartLimitIntervalSec=0

[Service]
Type=notify
NotifyAccess=all
EnvironmentFile=/etc/buildpool/tailscale-worker.env
ExecStart=/usr/local/libexec/buildpool-tailscale-worker
Restart=on-failure
RestartSec=15s
TimeoutStartSec=330s

[Install]
WantedBy=multi-user.target
EOF

  curl --fail --silent --show-error --location --proto '=https' --proto-redir '=https' \
    --retry 3 --max-time 30 --output /usr/share/keyrings/tailscale-archive-keyring.gpg \
    https://pkgs.tailscale.com/stable/ubuntu/noble.noarmor.gpg
  curl --fail --silent --show-error --location --proto '=https' --proto-redir '=https' \
    --retry 3 --max-time 30 --output /etc/apt/sources.list.d/tailscale.list \
    https://pkgs.tailscale.com/stable/ubuntu/noble.tailscale-keyring.list
  apt_retry apt-get -o DPkg::Lock::Timeout=300 update -qq
  apt_retry apt-get -o DPkg::Lock::Timeout=300 install -y -qq tailscale jq
  systemctl daemon-reload
  systemctl enable tailscaled.service buildpool-tailscale-worker.service
  # A running daemon reads its settings only at start. The forwards and the old
  # engines are gone by now, so this cuts no job.
  systemctl restart tailscaled.service
  if ! systemctl start buildpool-tailscale-worker.service; then
    journalctl --unit buildpool-tailscale-worker.service --lines 25 --no-pager >&2
    exit 1
  fi
  check_tailscale_keepalive
fi
