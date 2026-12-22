#!/bin/bash
set -euo pipefail
base="$HOME/Library/Application Support/Buildpool"
# services.py install and install.py write the workspace root here. It is not in the
# LaunchAgent: launchd restarts a loaded job with the environment it was loaded with,
# so a value added to the plist would be missing until someone reloads the job.
workspace_root=$(<"$base/workspace-root")
if ! test -d "$workspace_root"; then
    echo "run-controller.sh: the workspace root '$workspace_root', named in $base/workspace-root, is not a directory" >&2
    exit 1
fi
export PATH="$base/bin:$HOME/.local/bin:/opt/homebrew/bin:/usr/bin:/bin"
export AWS_PROFILE=buildpool
export DAGGER_NO_NAG=1
account=$(/usr/bin/id -un)
export BUILDPOOL_API_TOKEN BUILDPOOL_MAINTENANCE_TOKEN
BUILDPOOL_API_TOKEN=$(/usr/bin/security find-generic-password -s dev.buildpool.api-token -a "$account" -w)
BUILDPOOL_MAINTENANCE_TOKEN=$(/usr/bin/security find-generic-password -s dev.buildpool.maintenance-token -a "$account" -w)
test -n "$BUILDPOOL_API_TOKEN"
test -n "$BUILDPOOL_MAINTENANCE_TOKEN"
if observer_token=$(/usr/bin/security find-generic-password -s dev.buildpool.observer-token -a "$account" -w \
    "$HOME/Library/Keychains/login.keychain-db"); then
    export BUILDPOOL_OBSERVER_TOKEN="$observer_token"
fi
exec "$base/current" --config "$base/buildpool.toml" --dagger "$base/bin/dagger" \
    --state-dir "$base/state" serve --listen 127.0.0.1:7347 \
    --database "$base/state/controller.sqlite" --startup-pause-file "$base/startup-pause.json" \
    --workspace-root "$workspace_root" --max-in-flight 8
