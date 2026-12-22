#!/bin/bash
# Run as root in a Buildpool Colima guest:
#   bash -s -- ENGINE_CONTAINER < guest-dns.sh
#   bash -s -- --before-firewall < guest-dns.sh   (provisioning only)
#
# Colima points /etc/resolv.conf at a dnsmasq bound to the guest's DHCP
# address. Guests on the shared user-v2 network get a different address
# when they boot in a different order, and Colima skips its DNS refresh once
# apt lists a newer dnsmasq. The stale listener then breaks every lookup.
# Use the network's own resolver from Lima's cloud-init data instead: it does
# not depend on boot order. The egress firewall allows DNS only to that
# resolver, so check the loaded rule too.
set -euo pipefail
trap 'echo "guest-dns: failed at line $LINENO" >&2' ERR
engine=
firewall=1
case "${1:?engine container or --before-firewall}" in
    --before-firewall) firewall=0 ;;
    *) engine=$1 ;;
esac

resolver=$(sed -n 's/^LIMA_CIDATA_SLIRP_DNS=\([0-9.]*\)$/\1/p' /mnt/lima-cidata/lima.env)
if [[ ! $resolver =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
    echo "guest-dns: no IPv4 resolver in Lima cloud-init data" >&2
    exit 1
fi

if [[ $(dpkg-query -W -f '${Status}' dnsmasq 2>/dev/null || true) == "install ok installed" ]]; then
    # Colima rewrites resolv.conf while this package is installed.
    systemctl disable --now dnsmasq
    DEBIAN_FRONTEND=noninteractive apt-get -o DPkg::Lock::Timeout=120 purge -y -q dnsmasq \
        </dev/null >/dev/null
fi
want="nameserver $resolver"
if [[ -L /etc/resolv.conf ]] || [[ $(grep '^nameserver' /etc/resolv.conf 2>/dev/null) != "$want" ]]; then
    printf '# Managed by Buildpool ops/studio/guest-dns.sh\n%s\n' "$want" >/etc/resolv.conf.buildpool
    mv -f /etc/resolv.conf.buildpool /etc/resolv.conf
fi

if ((firewall)); then
    if ! rules=$(nft list chain inet buildpool egress_output 2>/dev/null); then
        echo "guest-dns: egress firewall is not loaded" >&2
        exit 1
    fi
    pattern="ip daddr (\\{ )?${resolver//./\\.}( \\})? meta l4proto \\{ tcp, udp \\} th dport 53 accept"
    if ! grep -Eq "$pattern" <<<"$rules"; then
        echo "guest-dns: egress firewall does not allow DNS to $resolver; reprovision the guest firewall" >&2
        exit 1
    fi
fi

# Docker copies resolv.conf into a host-network container when it starts.
# Restart a running engine whose copy is stale. Leave a stopped one stopped:
# its owner checks it before starting it. The bootstrap's engine_stop_seconds:
# an engine created without --stop-timeout would be killed after 10 seconds.
if [[ -n $engine ]] && [[ $(docker container inspect -f '{{.State.Running}}' "$engine" 2>/dev/null || true) == true ]]; then
    copy=$(docker container inspect -f '{{.ResolvConfPath}}' "$engine")
    if [[ $(grep '^nameserver' "$copy" 2>/dev/null) != "$want" ]]; then
        docker restart -t 120 "$engine" >/dev/null
    fi
fi

if ! timeout 10 getent ahostsv4 registry-1.docker.io >/dev/null; then
    echo "guest-dns: $resolver does not resolve registry-1.docker.io" >&2
    exit 1
fi
