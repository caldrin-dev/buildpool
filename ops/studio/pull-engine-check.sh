#!/bin/bash
# Run in the Linux agent's Colima guest:
#   bash -s -- ENGINE_CONTAINER < engine-check.sh
#   bash -s -- --check-mounts < engine-check.sh   (reads mountinfo on stdin)
set -euo pipefail
trap 'echo "pull-engine-check: failed at line $LINENO" >&2' ERR
check_mounts() {
    awk '
    / - (virtiofs|9p|fuse.sshfs) / { shared = 1 }
    / - / { seen = 1 }
    END { if (!seen || shared) exit 1 }
    '
}
if [[ ${1:-} == --check-mounts ]]; then
    check_mounts
    exit
fi
container=${1:?engine container name}
systemctl is-active --quiet buildpool-firewall
check_mounts < /proc/self/mountinfo
# The pin of ops/worker/bootstrap.sh's ENGINE_IMAGE, which linux.sh installs.
test "$(docker inspect "$container" --format "{{.Image}}")" = sha256:b4a1a7b7b663e0da98d7f4c675762d40d78d7e507a5756c4f1015a0e1dd6380a
docker start "$container" >/dev/null
# A freshly booted engine creates its socket a few seconds after it starts.
for _ in {1..30}; do
    test -S /var/lib/buildpool-engine/engine.sock && break
    sleep 1
done
if ! test -S /var/lib/buildpool-engine/engine.sock; then
    echo "pull-engine-check: $container serves no /var/lib/buildpool-engine/engine.sock; provision the profile with linux.sh" >&2
    exit 1
fi
