"""Whether the guest's egress proxy trusts the key that the Linux pull agent signs with.

Only fingerprints of public keys are compared: the lowercase hex SHA-256 of the
key's SPKI DER, which the running proxy answers at /attest. openssl derives the
public half; the private key never reaches this process, a log or the guest."""
import hashlib
import re
import shlex
import subprocess

# macOS's own openssl cannot read Ed25519 keys.
OPENSSL = "/opt/homebrew/bin/openssl"
# The worker's default for [egress] proxy.
PROXY = "http://10.87.0.1:3128"


def signer(key, run=subprocess.run):
    """The fingerprint of the public half of the private key file."""
    try:
        out = run([OPENSSL, "pkey", "-in", key, "-pubout", "-outform", "DER"], stdin=subprocess.DEVNULL,
                  capture_output=True, timeout=10)
    except (OSError, subprocess.SubprocessError) as exc:
        raise RuntimeError(f"cannot run {OPENSSL} to derive the egress public key: {type(exc).__name__}") from exc
    # openssl's own message stays out of health.json: it is about the private key file.
    if out.returncode or not out.stdout:
        raise RuntimeError(f"{OPENSSL} cannot derive a public key from {key}")
    return hashlib.sha256(out.stdout).hexdigest()


def trusted(proxy, profile, colima_home, run=subprocess.run):
    """The fingerprint of the key that the proxy in the profile's guest trusts."""
    attest = shlex.quote(proxy.rstrip("/") + "/attest")
    try:
        out = run(["/usr/bin/ssh", "-F", str(colima_home / f"_lima/colima-{profile}/ssh.config"), "-S", "none",
                   "-o", "ControlMaster=no", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10",
                   f"lima-colima-{profile}", f"curl --fail --silent --noproxy '*' --max-time 5 {attest}"],
                  stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=20)
    except (OSError, subprocess.SubprocessError) as exc:
        raise RuntimeError(f"cannot ask the egress proxy in {profile} for its key: {type(exc).__name__}") from exc
    answer = out.stdout.strip()
    if out.returncode or not re.fullmatch(r"[0-9a-f]{64}", answer):
        raise RuntimeError(f"the egress proxy {proxy} in {profile} does not answer /attest (exit {out.returncode})")
    return answer


def check(key, proxy, profile, colima_home, run=subprocess.run):
    """Raise unless the guest's proxy accepts the tokens that the key signs."""
    ours, theirs = signer(key, run), trusted(proxy or PROXY, profile, colima_home, run)
    if ours != theirs:
        raise RuntimeError(f"the egress proxy in {profile} trusts public key {theirs[:12]}, but the agent signs with "
                           f"{ours[:12]}: it refuses every job that allows hosts")
