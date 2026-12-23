#!/bin/bash
# Provision the private profile, or reapply its engine definition to an existing one.
# Never change the developer Docker context.
set -euo pipefail
cd "$(dirname "$0")/../.."
export COLIMA_HOME=/Volumes/Containers/colima
test -d "$COLIMA_HOME"
base="$HOME/Library/Application Support/Buildpool"
test -s "$base/egress.pem"
profile="$COLIMA_HOME/buildpool"
vm=(ssh -F "$COLIMA_HOME/_lima/colima-buildpool/ssh.config" lima-colima-buildpool)
# Take the engine definition, firewall, service definitions, pin and DNS wrapper from the same checkout.
bootstrap=ops/worker/bootstrap.sh
git diff --quiet HEAD -- "$bootstrap" || { echo "Use a clean bootstrap" >&2; exit 1; }
# engine_script takes only the `engine_options=(...)` assignment, so an option added elsewhere would be lost.
check_engine_options() {
    if grep -Eq 'engine_options(\+=|\[[^]]*\]\+?=)' "$bootstrap"; then
        echo "Set every engine option in the engine_options=(...) assignment of $bootstrap" >&2
        return 1
    fi
}
# The guest script that creates or replaces the engine.
engine_script() {
    sed -n '/^ENGINE_IMAGE=/p; /^engine_stop_seconds=/p; /^engine_options=(/,/)$/p' "$bootstrap"
    cat ops/studio/engine.sh
}
# The same for an existing VM, which may still have systemd's shorter stop limit for Docker.
reapply_script() {
    local dropin
    dropin=$(sed -n '/^cat >\/etc\/systemd\/system\/docker\.service\.d\/buildpool\.conf/,/^EOF$/p' "$bootstrap")
    if [[ $dropin != *$'\nTimeoutStopSec='* ]]; then
        echo "No Docker stop limit found in $bootstrap" >&2
        return 1
    fi
    echo 'set -euo pipefail'
    printf '%s\n' "$dropin"
    echo 'systemctl daemon-reload'
    engine_script
}
check_engine_options
if test -e "$profile"; then
    # Built first: a bootstrap it cannot read stops the run before the VM is touched.
    script=$(reapply_script)
    colima status -p buildpool >/dev/null 2>&1 || colima start buildpool --activate=false
    "${vm[@]}" sudo bash -s -- dagger-engine < ops/studio/guest-dns.sh
    printf '%s\n' "$script" | "${vm[@]}" 'cat > reapply.sh && bash -n reapply.sh && sudo bash reapply.sh'
    # The engine creates its socket a few seconds after a restart. The loop runs in the guest.
    # shellcheck disable=SC2016
    "${vm[@]}" 'set -e; systemctl is-active buildpool-firewall buildpool-egress
        for _ in $(seq 30); do test -S /var/lib/buildpool-engine/engine.sock && break; sleep 1; done
        test -S /var/lib/buildpool-engine/engine.sock; ! findmnt -t virtiofs'
    exit 0
fi
colima start buildpool --activate=false --template=false --cpus 12 --memory 24 --disk 160 \
    --mount none --ssh-agent=false --port-forwarder none --vm-type vz --runtime docker
# The bootstrap allows egress DNS only to the resolver in resolv.conf.
"${vm[@]}" sudo bash -s -- --before-firewall < ops/studio/guest-dns.sh
"${vm[@]}" 'set -e; if findmnt -t virtiofs; then exit 1; fi; mkdir -m700 bp-src'
git archive HEAD | "${vm[@]}" 'cd bp-src && tar xf -'
# The Docker mount expands PWD on the guest.
# shellcheck disable=SC2016
"${vm[@]}" 'cd bp-src && docker run --rm -v "$PWD:/src" -w /src rust:1.100.1-bookworm bash -ec "
    cargo test --locked -p buildpool-egress
    cargo build --release --locked -p buildpool-egress
"'
openssl pkey -in "$base/egress.pem" -pubout | "${vm[@]}" 'cat > egress.pub'
{
    cat <<'SETUP'
set -euo pipefail
BUILDPOOL_EGRESS_PUBLIC_KEY=$(cat egress.pub)
install -m755 bp-src/target/release/buildpool-egress /usr/local/bin/buildpool-egress
SETUP
    sed -n "/^ENGINE_IMAGE=/,/^cat >\\/etc\\/docker\\/daemon.json/{ /^cat >\\/etc\\/docker\\/daemon.json/!p; }" "$bootstrap" |
        sed 's|resolver_file=/run/systemd/resolve/resolv.conf|resolver_file=/etc/resolv.conf|'
    echo 'install -d -m 0755 /etc/buildpool/dagger-bin'
    sed -n '/^  cat >\/etc\/buildpool\/dagger-bin\/dnsmasq/,/^  chmod 0755 \/etc\/buildpool\/dagger-bin\/dnsmasq/p' "$bootstrap"
    cat <<'START'
test -x /etc/buildpool/dagger-bin/dnsmasq
nft -c -f /etc/buildpool/buildpool.nft
systemctl daemon-reload
systemctl enable --now buildpool-firewall
systemctl add-wants docker.service buildpool-egress.service
systemctl restart docker
install -d -m 0750 -g docker /var/lib/buildpool-engine
START
    engine_script
    cat <<'FINISH'
systemctl enable --now buildpool-egress
for _ in {1..60}; do
    if test -S /var/lib/buildpool-engine/engine.sock && ss -lnt | grep -q '10.87.0.1:3128'; then
        rm -rf bp-src
        exit 0
    fi
    sleep 1
done
exit 1
FINISH
} | "${vm[@]}" 'cat > setup.sh && bash -n setup.sh && sudo bash setup.sh'
