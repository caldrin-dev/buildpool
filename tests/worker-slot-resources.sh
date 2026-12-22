#!/usr/bin/env bash
# The fixtures at the end (slot_count, engine_port, tailnet_client, systemctl)
# are read by withdraw_slot_forwards, sourced from the bootstrap at run time,
# which ShellCheck cannot follow, so it reports them as unused.
# shellcheck disable=SC2034,SC2329
set -euo pipefail

bootstrap=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../ops/worker" && pwd)/bootstrap.sh

for allocation in '0|4|7168|1234' '1||7168|1234' '1|4|0|1234' \
    '65|4|7168|1234' '2|4|7168|65535' '1|4|7168|22' '1|08|7168|1234'; do
    IFS='|' read -r slots cpus memory port <<<"$allocation"
    status=0
    # A missing key prevents writes if the resource validation is bypassed.
    BUILDPOOL_EGRESS_PUBLIC_KEY='' BUILDPOOL_TAILSCALE_CLIENT_ID='' BUILDPOOL_TAILSCALE_DNS_SUFFIX='' \
        BUILDPOOL_SLOT_COUNT="$slots" BUILDPOOL_SLOT_CPUS="$cpus" \
        BUILDPOOL_SLOT_MEMORY_MIB="$memory" BUILDPOOL_SLOT_PORT="$port" \
        bash "$bootstrap" >/dev/null 2>&1 || status=$?
    if [[ "$status" != 2 ]]; then
        printf 'Expected invalid slot allocation %s to exit 2, got %s.\n' "$allocation" "$status" >&2
        exit 1
    fi
done

# Exercise reapply without starting systemd or touching the host's Tailscale state.
# The source is one function cut out of the bootstrap, so there is no file to name.
# shellcheck source=/dev/null
source <(awk '/^withdraw_slot_forwards\(\) / {inside=1} inside {print} inside && /^}$/ {exit}' "$bootstrap")
previous=$(mktemp)
trap 'rm -f "$previous"' EXIT
printf '%s\n' 'BUILDPOOL_TAILSCALE_SLOT_COUNT=2' 'BUILDPOOL_TAILSCALE_SLOT_PORT=1300' \
    'BUILDPOOL_TAILSCALE_ENGINE_PORT=1364' >"$previous"
systemctl() { return 0; }
tailscale() { printf '%s\n' "$serve_status"; }

tailnet_client=fixture
slot_count=2
engine_port=1301
serve_status='{}'
if withdraw_slot_forwards "$previous" >/dev/null 2>&1; then
    printf '%s\n' 'Reapply accepted a listener in the previous tailnet public range.' >&2
    exit 1
fi

engine_port=1434
serve_status='{"Foreground":{"admin":{"TCP":{"2345":{"TCPForward":"127.0.0.1:1435"}}}}}'
if withdraw_slot_forwards "$previous" >/dev/null 2>&1; then
    printf '%s\n' 'Reapply accepted a forward to a replacement engine listener.' >&2
    exit 1
fi
serve_status='{"TCP":{"2345":{"TCPForward":"127.0.0.1:1436"}}}'
withdraw_slot_forwards "$previous"

tailnet_client=
systemctl() { [[ "$1" == is-enabled ]]; }
if withdraw_slot_forwards "$previous.absent" >/dev/null 2>&1; then
    printf '%s\n' 'SSM reapply accepted an untracked Tailscale service enabled at boot.' >&2
    exit 1
fi
