#!/usr/bin/env bash
# The bootstrap must let Dagger shut down in order: a killed engine wipes its
# build cache on the next start. Needs no Docker; `docker` is a stub here.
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

restart_line=$(grep -n '^systemctl restart docker$' "$bootstrap" | cut -d: -f1)
stop_line=$(grep -n '; then stop_engines; fi$' "$bootstrap" | cut -d: -f1)
((stop_line < restart_line)) || fail 'Docker restarts before the engines are stopped.'
