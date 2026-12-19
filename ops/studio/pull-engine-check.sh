#!/bin/bash
set -euo pipefail
trap 'echo "studio-engine-check: failed at line $LINENO" >&2' ERR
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
systemctl is-active --quiet buildpool-firewall
check_mounts < /proc/self/mountinfo
container=${1:?engine container name}
test "$(docker inspect "$container" --format "{{.Image}}")" = sha256:b4a1a7b7b663e0da98d7f4c675762d40d78d7e507a5756c4f1015a0e1dd6380a
docker start "$container" >/dev/null
# A freshly booted engine creates its socket a few seconds after it starts.
for _ in {1..30}; do
    test -S /var/lib/buildpool-engine/engine.sock && break
    sleep 1
done
test -S /var/lib/buildpool-engine/engine.sock
