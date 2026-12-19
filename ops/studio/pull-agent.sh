#!/bin/bash
# Pull agents and submitter for the cloud controller. services.py install
# copies this file to ~/.local/bin/buildpool-ohio; edit it here.
#   buildpool-ohio [--agent linux|macos|aws] run [run options] -- COMMAND
#   buildpool-ohio [--agent linux|macos|aws] logs [logs options] ID
#   buildpool-ohio [--agent linux|macos|aws] watch [--timings] ID
#   buildpool-ohio [--agent linux|macos|aws] cancel ID
#   buildpool-ohio [--agent linux|macos|aws] worker [SLOT]   (LaunchAgents)
#   buildpool-ohio --agent linux engine PROFILE CONTAINER     (LaunchAgent, with PATH and COLIMA_HOME)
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
engine)
    # The one LaunchAgent that owns the Linux agent's offline-by-default ARM64 VM
    # and engine: every slot of the agent shares it. services.py install passes
    # the Colima profile and engine container it checked against colima.conf,
    # and the Studio controller's own worker. Restarting it cuts the slots' jobs.
    name='^[A-Za-z0-9][A-Za-z0-9_.-]*$'
    if [[ $profile != linux || $# -ne 2 || ! $1 =~ $name || ! $2 =~ $name ]]; then
        echo "Expected --agent linux engine PROFILE CONTAINER" >&2
        exit 2
    fi
    colima_profile=$1 container=$2
    : "${COLIMA_HOME:?}"
    if ! test -f "$COLIMA_HOME/$colima_profile/colima.yaml"; then
        echo "pull-agent: no Colima profile $colima_profile in $COLIMA_HOME" >&2
        exit 1
    fi
    if ! colima status -p "$colima_profile" >/dev/null 2>&1; then
        colima start "$colima_profile" --activate=false
    fi
    guest=lima-colima-$colima_profile
    vm=(ssh -F "$COLIMA_HOME/_lima/colima-$colima_profile/ssh.config" -S none -o ControlMaster=no -o BatchMode=yes)
    "${vm[@]}" "$guest" sudo /bin/bash -s -- "$container" < "$root/guest-dns.sh"
    "${vm[@]}" "$guest" /bin/bash -s -- "$container" < "$root/engine-check.sh"
    exec "${vm[@]}" -o ExitOnForwardFailure=yes -o StreamLocalBindUnlink=yes \
        -o ServerAliveInterval=15 -o ServerAliveCountMax=3 -N \
        -L "$root/engine.sock:/var/lib/buildpool-engine/engine.sock" "$guest"
    ;;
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
if [[ $profile == linux ]]; then
    # The engine agent (dev.buildpool.pull-linux-engine) owns this socket. A slot
    # only waits for it, and never starts or restarts the VM or the engine.
    for _ in {1..60}; do
        test ! -S "$root/engine.sock" || break
        sleep 1
    done
    if ! test -S "$root/engine.sock"; then
        echo "pull-agent: no engine socket at $root/engine.sock; is dev.buildpool.pull-linux-engine running?" >&2
        exit 1
    fi
fi
BUILDPOOL_WORKER_TOKEN=$(credential worker)
test -n "$BUILDPOOL_WORKER_TOKEN"
export BUILDPOOL_WORKER_TOKEN
exec "${cli[@]}" worker --slot "$slot"
