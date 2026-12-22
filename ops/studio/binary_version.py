"""Whether the pull agents' shared buildpool binary is new enough for what install writes."""
import re
import subprocess

# The oldest release the pull agents run with. Raise it in the change that makes
# pull-agent.sh or pull_agents.py need something newer. 0.14.0 is the first with
# --version: an older binary cannot say which release it is.
MINIMUM_VERSION = (0, 14, 0)
# `buildpool --version`: the crate version, then the commit when built from a checkout.
VERSION = re.compile(r"buildpool (\d+)\.(\d+)\.(\d+)(?: \([0-9a-f]+\))?")


def dotted(version):
    return ".".join(map(str, version))


def problem(binary):
    """Why binary must not serve the pull agents, or None. Never raises."""
    needed = f"the pull agents need buildpool {dotted(MINIMUM_VERSION)} or later at {binary}; replace it"
    try:
        out = subprocess.run([str(binary), "--version"], capture_output=True, text=True, errors="replace",
                             timeout=15, check=False)
    except (OSError, subprocess.SubprocessError) as exc:
        return f"cannot run {binary} --version ({exc}); {needed}"
    found = VERSION.fullmatch(out.stdout.strip()) if out.returncode == 0 else None
    if found is None:
        return f"unknown version (no usable --version, as in 0.13.0 and earlier): {needed}"
    version = tuple(map(int, found.groups()))
    if version < MINIMUM_VERSION:
        return f"version {dotted(version)} is too old: {needed}"
    return None
