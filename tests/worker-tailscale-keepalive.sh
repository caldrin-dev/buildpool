#!/usr/bin/env bash
# A client that vanishes must lose its engine connection after about 30 seconds,
# and an old Tailscale must cause a warning, not a failed apply. Needs neither
# Tailscale nor systemd; `dpkg-query` is a stub here.
set -euo pipefail

bootstrap=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../ops/worker" && pwd)/bootstrap.sh
fail() {
    printf '%s\n' "$1" >&2
    exit 1
}

# The source is two functions cut out of the bootstrap, so there is no file to name.
# shellcheck source=/dev/null
source <(awk '/^(write_tailscaled_env|check_tailscale_keepalive)\(\) / {inside=1} inside {print} /^}$/ {inside=0}' "$bootstrap")
for name in write_tailscaled_env check_tailscale_keepalive; do
    declare -F "$name" >/dev/null || fail "The bootstrap has no function $name."
done

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

write_tailscaled_env "$work/env"
# Prints the seconds of one setting. tailscaled exits at start on a value that is
# not a Go duration, so accept only whole seconds.
seconds() {
    local value
    value=$(sed -n "s/^$1=//p" "$work/env")
    [[ "$value" =~ ^([1-9][0-9]*)s$ ]] || fail "Not a duration in whole seconds: $1=$value"
    printf '%s\n' "${BASH_REMATCH[1]}"
}
idle=$(seconds TS_NETSTACK_KEEPALIVE_IDLE)
interval=$(seconds TS_NETSTACK_KEEPALIVE_INTERVAL)
# Tailscale's netstack closes a connection after 9 unanswered probes.
((idle + 9 * interval == 30)) || fail "A vanished client is dropped after $((idle + 9 * interval)) seconds, not 30."
# An outage can start just before the first probe, so only the later 8 count.
((8 * interval >= 20)) || fail "An outage of $((8 * interval)) seconds can already drop a client."
grep -qxF 'FLAGS="--tun=userspace-networking"' "$work/env" || fail 'tailscaled lost its userspace mode.'

installed=
# The sourced function calls this stub, which ShellCheck cannot see.
# shellcheck disable=SC2329
dpkg-query() {
    [[ -n "$installed" ]] || return 1
    printf '%s' "$installed"
}
for installed in 1.98.0 1.98 1.104.7 1.106.6 2.0.1; do
    check_tailscale_keepalive 2>"$work/warning" || fail "The check failed the apply for Tailscale $installed."
    [[ ! -s "$work/warning" ]] || fail "Unexpected warning for Tailscale $installed: $(<"$work/warning")"
done
for installed in 1.96.5 1.9.8 1.8.98 0.100.0 unexpected ''; do
    check_tailscale_keepalive 2>"$work/warning" || fail "The check failed the apply for Tailscale '$installed'."
    grep -q "^WARNING: Tailscale ${installed:-unknown} ignores" "$work/warning" ||
        fail "No warning for Tailscale '$installed'."
done

# Prints the line of the one command that matches, and fails otherwise.
line_of() {
    local lines
    lines=$(grep -nE "$1" "$bootstrap" | cut -d: -f1)
    [[ "$lines" =~ ^[0-9]+$ ]] || fail "Expected one line matching: $1"
    printf '%s\n' "$lines"
}
engines_line=$(line_of '^systemctl restart docker$')
write_line=$(line_of '^  write_tailscaled_env /etc/buildpool/tailscaled\.env$')
restart_line=$(line_of '^  systemctl restart tailscaled\.service$')
serve_line=$(line_of 'systemctl start buildpool-tailscale-worker\.service')
check_line=$(line_of '^  check_tailscale_keepalive$')
line_of '^EnvironmentFile=/etc/buildpool/tailscaled\.env$' >/dev/null
((engines_line < write_line && write_line < restart_line)) ||
    fail 'tailscaled does not restart after its settings are written and the old engines are down.'
((serve_line < check_line)) || fail 'The Tailscale version is checked before the worker is in service.'
