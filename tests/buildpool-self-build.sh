#!/usr/bin/env bash
# Use a freshly bootstrapped CLI and an isolated Linux Dagger engine.
set -euo pipefail

if [[ $# != 1 || ! -x "$1" ]]; then
    printf 'Usage: %s /path/to/buildpool\n' "$0" >&2
    exit 2
fi
candidate=$(realpath -- "$1")
repository=$(git rev-parse --show-toplevel)
engine_image=$(awk -F"'" '/^ENGINE_IMAGE=/ {print $2}' "$repository/ops/worker/bootstrap.sh")
[[ "$engine_image" =~ ^registry\.dagger\.io/engine:v[0-9.]+@sha256:[0-9a-f]{64}$ ]]
rust_version=1.100.1
rust_image="rust:$rust_version-bookworm@sha256:ee8a3230f0354f37138a93947f3e75893448215e160623e125340aa2da114b1d"
toolchain=$(python3 -c 'import sys, tomllib; print(tomllib.load(open(sys.argv[1], "rb"))["toolchain"]["channel"])' \
    "$repository/rust-toolchain.toml")
if [[ "$rust_version" != "$toolchain" && "$rust_version" != "$toolchain".* ]]; then
    printf 'Pinned worker toolchain %s does not match rust-toolchain.toml (%s).\n' "$rust_version" "$toolchain" >&2
    exit 2
fi
root=$(mktemp -d "${RUNNER_TEMP:-/tmp}/buildpool-self-build.XXXXXX")
namespace="${root##*/}-namespace"
engine="${root##*/}-engine"
volume="${root##*/}-cache"
controller=

cleanup() {
    local status=$?
    if [[ "$status" != 0 ]]; then
        if [[ -f "$root/controller.log" ]]; then tail -30 "$root/controller.log" >&2; fi
        docker logs --tail 25 "$engine" >&2 || true
    fi
    if [[ -n "$controller" ]]; then
        kill "$controller" 2>/dev/null || true
        wait "$controller" 2>/dev/null || true
    fi
    docker rm -f "$engine" "$namespace" >/dev/null 2>&1 || true
    docker volume rm "$volume" >/dev/null 2>&1 || true
    rm -rf -- "$root"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

source_dir="$root/source"
mkdir -p "$source_dir"
git -C "$repository" archive HEAD | tar -xf - -C "$source_dir"
# Stage locked dependencies before the worker job. The job itself builds offline.
(
    cd "$source_dir"
    if [[ -e vendor || -L vendor || -e buildpool-ci-vendor.tar.gz || -L buildpool-ci-vendor.tar.gz ]]; then
        printf '%s\n' 'The checkout already uses the self-build staging paths.' >&2
        exit 1
    fi
    cargo vendor --locked vendor >>.cargo/config.toml
    tar -czf buildpool-ci-vendor.tar.gz vendor
    mv vendor "$root/vendor"
)

# Registries drop requests now and then, and docker run does not retry a pull.
for pause in 5 15 45 0; do
    if timeout 180 docker pull --quiet "$engine_image" >/dev/null; then break; fi
    if [[ "$pause" == 0 ]]; then
        printf 'Could not pull %s.\n' "$engine_image" >&2
        exit 1
    fi
    sleep "$pause"
done
docker run -d --name "$namespace" --publish 127.0.0.1::1234 \
    --entrypoint sleep "$engine_image" infinity >/dev/null
namespace_pid=$(docker inspect --format '{{.State.Pid}}' "$namespace")
[[ "$namespace_pid" =~ ^[1-9][0-9]*$ ]]
sudo -n nsenter -t "$namespace_pid" -n sysctl -qw net.ipv4.ip_forward=1
sudo -n nsenter -t "$namespace_pid" -n nft -f - <<'NFT'
table inet buildpool_self_build {
    chain input {
        type filter hook input priority filter - 10;
        iifname "dagger0" reject with icmpx admin-prohibited
    }
    chain forward {
        type filter hook forward priority filter - 10;
        iifname "dagger0" reject with icmpx admin-prohibited
    }
}
table bridge buildpool_self_build {
    chain forward {
        type filter hook forward priority filter - 10;
        meta ibrname "dagger0" drop
    }
}
NFT

docker volume create "$volume" >/dev/null
docker run -d --name "$engine" --privileged --network "container:$namespace" \
    --mount "type=volume,source=$volume,target=/var/lib/dagger" \
    "$engine_image" --addr tcp://0.0.0.0:1234 --network-name dagger \
    --network-cidr 10.87.0.0/24 >/dev/null
docker cp "$engine:/usr/local/bin/dagger" "$root/dagger"
endpoint=$(docker port "$namespace" 1234/tcp)
[[ "$endpoint" =~ ^127\.0\.0\.1:[0-9]+$ ]]

config="$root/buildpool.toml"
printf '%s\n' 'default_platform = "linux/amd64"' 'source_file_cache = true' \
    '[[workers]]' 'name = "self-build"' 'provider = "aws"' 'platform = "linux/amd64"' \
    'slots = 1' "engine = \"tcp://$endpoint\"" >"$config"
export BUILDPOOL_SERVER=http://127.0.0.1:27349 BUILDPOOL_API_TOKEN
BUILDPOOL_API_TOKEN=$(openssl rand -hex 32)
"$candidate" --config "$config" --state-dir "$root/state" --dagger "$root/dagger" \
    serve --listen 127.0.0.1:27349 --workspace-root "$root" --max-in-flight 1 \
    >"$root/controller.log" 2>&1 &
controller=$!
for ((attempt=0; attempt<50; attempt++)); do
    if "$candidate" jobs list >/dev/null 2>&1; then break; fi
    kill -0 "$controller"
    sleep 0.2
done
"$candidate" jobs list >/dev/null
python3 -I "$repository/tests/buildpool-logs.py" "$candidate" "$rust_image" "$root/log-source"

rebuilt="$root/rebuilt-buildpool"
"$candidate" run --source "$source_dir" --image "$rust_image" --fresh --timings \
    --timeout-seconds 1200 --env "RUSTUP_TOOLCHAIN=$rust_version" \
    --env CARGO_PROFILE_DEV_DEBUG=0 --env CARGO_INCREMENTAL=0 \
    --output rebuilt-buildpool --out "$rebuilt" -- sh -ec '
        tar -xzf buildpool-ci-vendor.tar.gz
        cargo build --locked --offline --package buildpool-cli --bin buildpool
        cp target/debug/buildpool rebuilt-buildpool
    '
"$rebuilt" --help
"$rebuilt" serve --help
