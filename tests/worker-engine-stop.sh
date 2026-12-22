#!/usr/bin/env bash
# The bootstrap must let Dagger shut down in order: a kill can leak network
# state or cost the build cache. Needs no Docker; `docker` is a stub here.
set -euo pipefail

bootstrap=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../ops/worker" && pwd)/bootstrap.sh
fail() {
    printf '%s\n' "$1" >&2
    exit 1
}

# The source is a block cut out of the bootstrap, so there is no file to name.
# shellcheck source=/dev/null
source <(awk '/^engine_stop_seconds=/ {inside=1} /^cleanup_on_failure\(\) / {exit} inside {print}' "$bootstrap")
: "${engine_stop_seconds:?not found in the bootstrap}"

calls=$(mktemp)
trap 'rm -f "$calls"' EXIT
listed=$'one\ntwo'
broken=
docker() {
    printf '%s\n' "$*" >>"$calls"
    if [[ "$1" == "$broken" ]]; then return 1; fi
    if [[ "$1" == ps ]]; then printf '%s' "$listed"; fi
}

remove_engines
filter=$(sed -n '1s/^ps -aq --filter name=//p' "$calls")
[[ -n "$filter" ]] || fail "Engines were not listed by name: $(head -n 1 "$calls")"
# Docker matches the filter against names with and without their leading slash.
for name in dagger-engine dagger-engine-slot-2 dagger-engine-slot-64; do
    [[ "$name" =~ $filter && "/$name" =~ $filter ]] || fail "The filter misses the engine $name."
done
for name in dagger-engine-old my-dagger-engine dagger-engine-slot- dagger-engine-slot-2-old; do
    [[ ! "$name" =~ $filter && ! "/$name" =~ $filter ]] || fail "The filter also stops $name."
done
expected=$(printf '%s\n' "stop -t $engine_stop_seconds one two" 'rm one two')
[[ "$(tail -n +2 "$calls")" == "$expected" ]] ||
    fail "Engines were not stopped in order before removal: $(<"$calls")"

for broken in ps stop; do
    : >"$calls"
    if remove_engines; then fail "A failing docker $broken was ignored."; fi
    if grep -q '^rm ' "$calls"; then fail "Engines were removed after docker $broken failed."; fi
done

broken=
listed=
: >"$calls"
remove_engines
[[ "$(wc -l <"$calls")" -eq 1 ]] || fail 'A worker without engines was not left alone.'

# Docker waits 5 seconds longer than its slowest container, and systemd must
# wait longer than Docker.
unit_stop_seconds=$(awk -F= '/^TimeoutStopSec=/ {print $2}' "$bootstrap")
((unit_stop_seconds > engine_stop_seconds + 5)) ||
    fail 'systemd would kill Docker before the engines have stopped.'

runs=$(grep -c '^ *docker run ' "$bootstrap")
# shellcheck disable=SC2016 # The bootstrap's own text, not an expansion.
shared=$(grep -cF '"${engine_options[@]}"' "$bootstrap")
[[ "$runs" == "$shared" ]] || fail 'An engine starts without the shared stop timeout and tmpfs options.'

# The shared options are one array assignment over two lines.
# shellcheck source=/dev/null
source <(awk '/^engine_options=\(/ {inside=1} inside {print} inside && /\)$/ {exit}' "$bootstrap")
options=" ${engine_options[*]:?not found in the bootstrap} "
for option in "--stop-timeout $engine_stop_seconds" '--tmpfs /var/lib/cni' '--tmpfs /var/lib/dagger/net'; do
    [[ "$options" == *" $option "* ]] || fail "Engines start without $option."
done

# Prints the line of the one top-level command that matches, and fails otherwise.
line_of() {
    local lines
    lines=$(grep -nE "$1" "$bootstrap" | cut -d: -f1)
    [[ "$lines" =~ ^[0-9]+$ ]] || fail "Expected one line matching: $1"
    printf '%s\n' "$lines"
}
install_line=$(line_of '^apt_retry apt-get .* install .*docker\.io')
firewall_line=$(line_of '^systemctl restart buildpool-firewall$')
restart_line=$(line_of '^systemctl restart docker$')
guarded_stop='^if systemctl is-active --quiet docker\.service; then stop_engines; fi$'
mapfile -t stop_lines < <(grep -nE "$guarded_stop" "$bootstrap" | cut -d: -f1)
((${#stop_lines[@]} == 2)) || fail 'Expected a stop before the install and one before the firewall restart.'
((stop_lines[0] < install_line)) || fail 'Installing docker.io can restart Docker before the engines are stopped.'
# The install can start a stopped Docker, and its engines with it.
((install_line < stop_lines[1] && stop_lines[1] < firewall_line)) ||
    fail 'The firewall restarts Docker before the engines are stopped.'
((firewall_line < restart_line)) || fail 'Docker restarts before the firewall is loaded.'
