#!/usr/bin/env bash
# The egress proxy must learn its EC2 instance ID from IMDSv2 as root at every
# start, and must not start without it. Needs neither EC2 nor systemd; `curl`
# is a stub here.
set -euo pipefail

bootstrap=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../ops/worker" && pwd)/bootstrap.sh
fail() {
    printf '%s\n' "$1" >&2
    exit 1
}

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# Prints the body of the heredoc that the bootstrap writes to a file.
written() {
    awk -v start="cat >$1 <<'EOF'" '$0 == start {inside=1; next} /^EOF$/ {inside=0} inside {print}' "$bootstrap"
}
script=/usr/local/libexec/buildpool-egress-worker
written "$script" >"$work/identity"
[[ -s "$work/identity" ]] || fail "The bootstrap does not write $script."

mkdir "$work/bin"
cat >"$work/bin/curl" <<'EOF'
#!/usr/bin/env bash
case "$*" in
  *'--request PUT'*'/latest/api/token') [[ "$TOKEN" ]] && printf '%s' "$TOKEN" ;;
  *'/latest/meta-data/instance-id')
    [[ "$(cat)" == "header = \"X-aws-ec2-metadata-token: $TOKEN\"" ]] || exit 22
    [[ "$INSTANCE" ]] && printf '%s' "$INSTANCE" ;;
  *) exit 2 ;;
esac
EOF
chmod 0755 "$work/bin/curl"

identity() {
    rm -f "$work/env"
    TOKEN=$1 INSTANCE=$2 PATH="$work/bin:$PATH" bash "$work/identity" "$work/env" 2>"$work/error"
}
for id in i-0123456789abcdef0 i-01234567; do
    identity token== "$id" || fail "The instance ID $id was refused."
    [[ "$(<"$work/env")" == "BUILDPOOL_EGRESS_WORKER=$id" ]] || fail "Unexpected setting: $(<"$work/env")"
done
for answers in '|i-0123456789abcdef0' 'token|' 'token|<html>' 'token|i-0123' 'bad token|i-01234567' \
    $'token|i-01234567\nOTHER=1'; do
    if identity "${answers%%|*}" "${answers#*|}"; then fail "Metadata was accepted: $answers"; fi
    [[ ! -e "$work/env" ]] || fail "An identity was written from: $answers"
done
# A malformed token says why the proxy did not start.
identity 'bad token' i-01234567 && fail 'A malformed metadata token was accepted.'
grep -qxF 'the metadata service returned no valid session token' "$work/error" ||
    fail "A malformed metadata token gave no reason: $(<"$work/error")"

unit=$(written /etc/systemd/system/buildpool-egress.service)
# `+` runs the script as root. `-` lets it run before the file exists.
for line in "ExecStartPre=+$script /run/buildpool-egress.env" 'EnvironmentFile=-/run/buildpool-egress.env'; do
    grep -qxF -- "$line" <<<"$unit" || fail "The proxy's unit lacks: $line"
done
