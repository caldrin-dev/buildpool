#!/usr/bin/env bash
# Run against the dedicated linux/amd64 Dagger test engine.
# Usage: bash tests/dagger-cache-freshness.sh BUILDPOOL_BINARY DAGGER_ENGINE
# Set BUILDPOOL_PROBE_LEGACY=1 to demonstrate the failure with an older binary.
set -euo pipefail

if [[ $# != 2 ]]; then
    echo "Usage: $0 BUILDPOOL_BINARY DAGGER_ENGINE" >&2
    exit 2
fi

buildpool=$1
engine=$2
address="127.0.0.1:${BUILDPOOL_TEST_PORT:-27347}"
server="http://$address"
root=$(mktemp -d)
controller=

cleanup() {
    if [[ -n "$controller" ]]; then
        kill "$controller" 2>/dev/null || true
        wait "$controller" 2>/dev/null || true
    fi
    rm -rf "$root"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

repository="$root/repository"
source="$root/worktree"
config="$root/buildpool.toml"
git init -q "$repository"
mkdir "$repository/src"
cat >"$repository/Cargo.toml" <<'TOML'
[package]
name = "cache_freshness_probe"
version = "0.1.0"
edition = "2024"
TOML
printf 'fn main() { println!("baseline"); }\n' >"$repository/src/main.rs"
echo tracked >"$repository/tracked.txt"
git -C "$repository" add Cargo.toml src/main.rs tracked.txt
git -C "$repository" -c user.name="Buildpool smoke test" \
    -c user.email=buildpool-smoke@example.invalid -c commit.gpgsign=false \
    -c core.hooksPath=/dev/null commit -qm baseline
git -C "$repository" worktree add -q --detach "$source" HEAD
touch -t 202001010000 "$source/src/main.rs"
echo untracked >"$source/untracked.txt"

cat >"$config" <<'TOML'
default_platform = "linux/amd64"
TOML
if [[ "${BUILDPOOL_PROBE_LEGACY:-0}" != 1 ]]; then
    echo 'source_scoped_caches = ["target"]' >>"$config"
fi
cat >>"$config" <<TOML
[[workers]]
name = "dagger-test"
provider = "aws"
platform = "linux/amd64"
slots = 1
engine = "$engine"
TOML

unset BUILDPOOL_SERVER
export BUILDPOOL_API_TOKEN
BUILDPOOL_API_TOKEN=$(openssl rand -hex 32)
"$buildpool" --config "$config" --state-dir "$root/state" serve \
    --listen "$address" --workspace-root "$root" --database "$root/controller.sqlite" \
    >"$root/controller.log" 2>&1 &
controller=$!
for ((attempt = 1; ; attempt++)); do
    if "$buildpool" --server "$server" jobs list >/dev/null 2>&1; then
        break
    fi
    if [[ "$attempt" == 50 ]] || ! kill -0 "$controller" 2>/dev/null; then
        cat "$root/controller.log" >&2
        exit 1
    fi
    sleep 0.1
done

probe() {
    local phase=$1 expected=$2 result
    result="$root/$phase"
    # Keep the content-safe marker constant across edits and record the source
    # marker before writing it so a repeat checks real mutable cache reuse.
    "$buildpool" --server "$server" run --source "$source" \
        --image rust:1.100.1-bookworm --fresh --timeout-seconds 180 \
        --cache target=/probe-cache/target --cache shared=/probe-cache/shared \
        --env CARGO_TARGET_DIR=/probe-cache/target -- sh -ec '
            cat src/main.rs
            cargo run --offline --quiet
            for cache in target shared; do
                marker="/probe-cache/$cache/probe-marker"
                if [ -f "$marker" ]; then
                    printf "%s=%s\n" "$cache" "$(cat "$marker")"
                else
                    printf "%s=empty\n" "$cache"
                fi
            done
            for file in tracked.txt untracked.txt; do
                if [ -f "$file" ]; then
                    printf "%s=present\n" "$file"
                else
                    printf "%s=absent\n" "$file"
                fi
            done
            printf "%s\n" "$1" >/probe-cache/target/probe-marker
            echo warm >/probe-cache/shared/probe-marker
        ' probe "$expected" >"$result"
    echo "$phase"
    cat "$result"
    printf 'fn main() { println!("%s"); }\n%s\n' "$expected" "$expected" >"$root/expected"
    sed -n '1,2p' "$result" >"$root/actual"
    diff -u "$root/expected" "$root/actual"
}

probe baseline baseline
probe repeat baseline
sleep 1
printf 'fn main() { println!("edited"); }\n' >"$source/src/main.rs"
probe edited edited
sleep 1
git -C "$source" checkout -- src/main.rs
probe restored baseline
rm "$source/tracked.txt" "$source/untracked.txt"
probe removed-files baseline

assert_cache() {
    local phase=$1 target=$2 shared=$3
    printf 'target=%s\nshared=%s\n' "$target" "$shared" >"$root/expected"
    sed -n '3,4p' "$root/$phase" >"$root/actual"
    diff -u "$root/expected" "$root/actual"
}
assert_cache baseline empty empty
assert_cache repeat baseline warm
assert_cache edited empty warm
assert_cache restored baseline warm
assert_cache removed-files empty warm

printf 'tracked.txt=present\nuntracked.txt=present\n' >"$root/expected"
sed -n '5,6p' "$root/restored" >"$root/actual"
diff -u "$root/expected" "$root/actual"
printf 'tracked.txt=absent\nuntracked.txt=absent\n' >"$root/expected"
sed -n '5,6p' "$root/removed-files" >"$root/actual"
diff -u "$root/expected" "$root/actual"
