#!/bin/bash
# Pull agents and submitter for the cloud controller. services.py install
# copies this file to ~/.local/bin/buildpool-ohio; edit it here.
#   buildpool-ohio [--agent linux|macos|aws] run [run options] -- COMMAND
#   buildpool-ohio [--agent linux|macos|aws] logs [logs options] ID
#   buildpool-ohio [--agent linux|macos|aws] watch [--timings|--json] ID
#   buildpool-ohio [--agent linux|macos|aws] cancel ID
#   buildpool-ohio [--agent linux|macos|aws] worker [SLOT]   (LaunchAgents)
# Each agent has its own config, state directory and Keychain items.
set -euo pipefail
umask 077
base="$HOME/Library/Application Support/Buildpool"
root="$HOME/.local/state/buildpool-ohio"
unset BUILDPOOL_SERVER BUILDPOOL_SUBMIT_TOKEN BUILDPOOL_WORKER_TOKEN BUILDPOOL_API_TOKEN BUILDPOOL_MAINTENANCE_TOKEN
profile=linux
if [[ ${1:-} == --agent ]]; then
    profile=${2:-}
    shift 2 || true
fi
case "$profile" in
    linux) home=$root item=dev.buildpool.ohio ;;
    macos | aws) home=$root/$profile item=dev.buildpool.ohio.$profile ;;
    *) echo "Expected --agent linux, macos or aws" >&2; exit 2 ;;
esac
# services.py install writes the controller's pull origin here.
endpoint=$(<"$root/controller-url")
test -n "$endpoint"
cli=("$root/buildpool" --server "$endpoint" --config "$home/worker.toml" --state-dir "$home/state" --dagger "$base/bin/dagger")
credential() {
    /usr/bin/security find-generic-password -s "$item.$1" -a "$(/usr/bin/id -un)" -w "$HOME/Library/Keychains/login.keychain-db"
}
command=${1:-}
shift || true
case "$command" in
run | logs | watch | cancel)
    help=0
    if [[ $command != run && $# -eq 0 ]]; then help=1; fi
    for option in "$@"; do
        case "$option" in
            --) if [[ $command == run ]]; then break; fi ;;
            -h | --help) help=1 ;;
            # The prefix match also refuses a future option that merely starts with one of these names: intended.
            --server* | --config* | --state-dir* | --dagger*) echo "Fixed Studio worker configuration" >&2; exit 2 ;;
        esac
    done
    # Usage output needs no credential, so it never reads the Keychain.
    if [[ $help == 0 ]]; then
        BUILDPOOL_SUBMIT_TOKEN=$(credential submit)
        if test -z "$BUILDPOOL_SUBMIT_TOKEN"; then
            echo "pull-agent: empty submit token in Keychain item $item.submit" >&2
            exit 1
        fi
        export BUILDPOOL_SUBMIT_TOKEN
    fi
    case "$command" in
        run) exec "${cli[@]}" run --pull "$@" ;;
        logs) exec "${cli[@]}" logs --pull "$@" ;;
        watch) exec "${cli[@]}" jobs watch --pull "$@" ;;
        cancel) exec "${cli[@]}" jobs cancel --pull "$@" ;;
    esac
    ;;
worker) ;;
*) echo "Expected run, logs, watch, cancel or worker" >&2; exit 2 ;;
esac

slot=${1:-1}
if [[ $# -gt 1 || ! $slot =~ ^[1-9][0-9]?$ ]]; then
    echo "Expected worker [SLOT]" >&2
    exit 2
fi
if [[ $profile == macos ]]; then
    export TART_HOME=/Volumes/Containers/buildpool-tart
    test -d "$TART_HOME"
fi
if [[ $profile != linux ]]; then
    BUILDPOOL_WORKER_TOKEN=$(credential worker)
    test -n "$BUILDPOOL_WORKER_TOKEN"
    export BUILDPOOL_WORKER_TOKEN
    exec "${cli[@]}" worker --slot "$slot"
fi

# A dedicated, offline-by-default ARM64 slot. Do not share an engine with another scheduler.
export PATH=/opt/homebrew/bin:/usr/bin:/bin:/usr/sbin:/sbin
export COLIMA_HOME=/Volumes/Containers/colima
test -f "$COLIMA_HOME/bp-0jo/colima.yaml"
if ! colima status -p bp-0jo >/dev/null 2>&1; then
    colima start bp-0jo --activate=false
fi
vm=(/usr/bin/ssh -F "$COLIMA_HOME/_lima/colima-bp-0jo/ssh.config" -S none -o ControlMaster=no -o BatchMode=yes)
"${vm[@]}" lima-colima-bp-0jo sudo /bin/bash -s -- dagger-test < "$root/guest-dns.sh"
"${vm[@]}" lima-colima-bp-0jo /bin/bash -s < "$root/engine-check.sh"
socket="$root/worker-$$.sock"
test ! -e "$socket"
"${vm[@]}" -o ExitOnForwardFailure=yes -o StreamLocalBindUnlink=no \
    -o ServerAliveInterval=15 -o ServerAliveCountMax=3 -N \
    -L "$socket:/var/lib/buildpool-engine/engine.sock" lima-colima-bp-0jo &
tunnel=$!
agent=
cleanup() {
    trap - EXIT TERM INT
    children=("$tunnel")
    if test -n "$agent"; then children+=("$agent"); fi
    kill -TERM "${children[@]}" 2>/dev/null || true
    for _ in {1..40}; do
        alive=0
        for child in "${children[@]}"; do
            if kill -0 "$child" 2>/dev/null; then alive=1; fi
        done
        test "$alive" = 1 || break
        sleep 1
    done
    for child in "${children[@]}"; do
        if kill -0 "$child" 2>/dev/null; then kill -KILL "$child" 2>/dev/null || true; fi
        wait "$child" || true
    done
    if test -S "$socket"; then unlink "$socket"; fi
}
trap cleanup EXIT
trap 'exit 0' TERM INT
for _ in {1..100}; do
    test ! -S "$socket" || break
    sleep 0.1
done
test -S "$socket"
kill -0 "$tunnel"
mv -f "$socket" "$root/engine.sock"
BUILDPOOL_WORKER_TOKEN=$(credential worker)
BUILDPOOL_WORKER_TOKEN="$BUILDPOOL_WORKER_TOKEN" "${cli[@]}" worker --slot "$slot" &
agent=$!
unset BUILDPOOL_WORKER_TOKEN
while kill -0 "$tunnel" && kill -0 "$agent"; do sleep 2; done
cleanup
exit 1
