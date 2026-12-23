"""Whether the pull agents' shared buildpool binary is new enough for what install writes."""
import re
import signal
import subprocess

# The oldest release the pull agents run with. Raise it in the change that makes
# pull-agent.sh or pull_agents.py need something newer. 0.15.0 is the first
# release with --version: an older one cannot say which release it is.
MINIMUM_VERSION = (0, 15, 0)
# `buildpool --version`: the crate version, then the commit when built from a checkout.
VERSION = re.compile(r"buildpool (\d{1,6})\.(\d{1,6})\.(\d{1,6})(?: \([0-9a-f]+\))?")
# Seconds that --version may take.
TIMEOUT = 15
# How much of an unexpected answer a message repeats.
SHOWN = 80


def dotted(version):
    return ".".join(map(str, version))


def shown(text):
    text = text.strip()
    return repr(text[:SHOWN]) + ("..." if len(text) > SHOWN else "")


def problem(binary):
    """Why binary must not serve the pull agents, or None. Never raises."""
    needed = f"the pull agents need buildpool {dotted(MINIMUM_VERSION)} or later at {binary}; replace it"
    try:
        out = subprocess.run([str(binary), "--version"], stdin=subprocess.DEVNULL, capture_output=True, text=True,
                             errors="replace", timeout=TIMEOUT, check=False)
    except (OSError, subprocess.SubprocessError) as exc:
        return f"cannot run {binary} --version ({exc}); {needed}"
    answer = shown(out.stdout or out.stderr)
    if out.returncode < 0:
        number = -out.returncode
        name = next((known.name for known in signal.Signals if known == number), "unnamed")
        return f"{binary} --version crashed with signal {number} ({name}), printed {answer}; {needed}"
    found = VERSION.fullmatch(out.stdout.strip()) if out.returncode == 0 else None
    if found is None:
        # 0.13.0 and earlier refuse --version.
        return f"unknown version (--version ended with exit code {out.returncode}, printed {answer}): {needed}"
    version = tuple(map(int, found.groups()))
    if version < MINIMUM_VERSION:
        return f"version {dotted(version)} is too old: {needed}"
    return None
