"""LaunchAgents for the pull agents that serve the cloud controller from this Mac."""
from contextlib import closing
import getpass
import os
from pathlib import Path
import plistlib
import re
import shutil
import sqlite3
import subprocess
import tomllib

# The cloud controller's pull origin. Change it here and reinstall.
CONTROLLER = "https://buildpool-ci-observer.tail3640a.ts.net:8443"

HOME = Path.home()
ROOT = HOME / ".local/state/buildpool-ohio"
WRAPPER = HOME / ".local/bin/buildpool-ohio"
KEYCHAIN = HOME / "Library/Keychains/login.keychain-db"
# The hand-made LaunchAgent that the Linux agent replaces.
HAND_MADE = "dev.buildpool.ohio"

# Agent name: directory below ROOT, Keychain service prefix, required provider
# and platform family of its one configured worker.
PROFILES = {
    "linux": ("", "dev.buildpool.ohio", "mac", "linux/"),
    "macos": ("macos", "dev.buildpool.ohio.macos", "mac", "darwin/"),
    "aws": ("aws", "dev.buildpool.ohio.aws", "aws", "linux/"),
}
# The cleanup of a cancelled job and its tunnel needs more than launchd's default.
LAUNCHD = dict(ExitTimeOut=60, ThrottleInterval=20, ProcessType="Background")


def home(name, root=ROOT):
    return root / PROFILES[name][0]


def keychain_item(service):
    """Whether the login Keychain holds the item, without reading its secret."""
    return subprocess.run(
        ["/usr/bin/security", "find-generic-password", "-s", service, "-a", getpass.getuser(), str(KEYCHAIN)],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=15).returncode == 0


def worker(name, root=ROOT):
    """The agent's one worker, checked against its profile."""
    _, _, provider, platform = PROFILES[name]
    workers = tomllib.loads((home(name, root) / "worker.toml").read_text()).get("workers", [])
    if len(workers) != 1:
        raise ValueError("configure exactly one worker")
    item = workers[0]
    slots = item.get("slots")
    if item.get("provider") != provider or not str(item.get("platform", "")).startswith(platform):
        raise ValueError(f"expected a {provider} worker for {platform}*")
    if type(slots) is not int or not 1 <= slots <= (1 if name == "linux" else 99):
        raise ValueError("invalid slot count" + (": the Linux agent has one engine socket" if name == "linux" else ""))
    if not isinstance(item.get("name"), str):
        raise ValueError("worker has no name")
    return item


def studio_macos(database):
    """Why the macOS agent must not run beside the Studio controller, or None.

    The controller's macOS worker and the agent share the Tart home. A database
    that cannot be read counts as still having the worker."""
    if not database.exists():
        return None
    try:
        with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True, timeout=1)) as db:
            (text,) = db.execute("SELECT toml FROM config").fetchone()
        workers = tomllib.loads(text).get("workers", [])
    except (sqlite3.Error, OSError, ValueError, TypeError) as exc:
        return f"cannot read the Studio controller configuration ({exc})"
    names = [w.get("name") for w in workers if isinstance(w, dict) and w.get("platform") == "darwin/arm64"]
    if names:
        return ("the Studio controller still has macOS worker " + ", ".join(map(str, names))
                + "; drain it and remove it from that configuration first")
    return None


def plan(database, root=ROOT, has_item=keychain_item):
    """The (agent, slot) pairs to run and why each other agent is left out."""
    runs, skipped = [], {}
    for name, (_, service, _, _) in PROFILES.items():
        if not (home(name, root) / "worker.toml").exists():
            skipped[name] = "not enrolled: no worker.toml"
            continue
        if not has_item(service + ".worker"):
            skipped[name] = f"not enrolled: no Keychain item {service}.worker"
            continue
        try:
            slots = worker(name, root)["slots"]
        except (OSError, ValueError) as exc:
            skipped[name] = f"invalid worker.toml: {exc}"
            continue
        reason = studio_macos(database) if name == "macos" else None
        if reason:
            skipped[name] = reason
            continue
        runs.extend((name, slot) for slot in range(1, slots + 1))
    return runs, skipped


def arguments(name, slot):
    return [str(WRAPPER), "--agent", name, "worker", str(slot)]


def owned(agents):
    """Installed pull-agent tasks, by the ProgramArguments this module writes."""
    found = {}
    for plist in agents.glob("dev.buildpool.pull-*.plist"):
        args = plistlib.loads(plist.read_bytes()).get("ProgramArguments", [])
        if len(args) == 5 and args[:2] == [str(WRAPPER), "--agent"] and args[2] in PROFILES:
            found[plist.stem.removeprefix("dev.buildpool.")] = (args[2], int(args[4]))
    return found


def bootout(agents, label):
    subprocess.run(["launchctl", "bootout", f"gui/{os.getuid()}/{label}"], capture_output=True)
    (agents / (label + ".plist")).unlink(missing_ok=True)


def place(source, destination, mode):
    staged = destination.with_name(destination.name + ".new")
    shutil.copyfile(source, staged)
    staged.chmod(mode)
    staged.replace(destination)


def install(agent, agents, database, source):
    """Install the wrapper and one LaunchAgent per enrolled slot.

    agent(task, arguments, extra) writes and loads dev.buildpool.<task>."""
    if not (ROOT / "buildpool").exists():
        print("Pull agents: skipped, no agent binary in", ROOT)
        return
    WRAPPER.parent.mkdir(parents=True, exist_ok=True)
    backup = ROOT / "buildpool-ohio.pre-bp-0jo.13"
    if WRAPPER.exists() and not backup.exists() and "services.py install" not in WRAPPER.read_text():
        shutil.copy2(WRAPPER, backup)
    # Rename, never rewrite in place: a running bash reads its script lazily.
    place(source / "guest-dns.sh", ROOT / "guest-dns.sh", 0o600)
    place(source / "pull-engine-check.sh", ROOT / "engine-check.sh", 0o600)
    url = ROOT / "controller-url"
    url.with_suffix(".new").write_text(CONTROLLER)
    url.with_suffix(".new").replace(url)
    place(source / "pull-agent.sh", WRAPPER, 0o700)
    runs, skipped = plan(database)
    for name, reason in skipped.items():
        print(f"Pull agent {name}: {reason}")
    hand_made = agents / (HAND_MADE + ".plist")
    if ("linux", 1) in runs and hand_made.exists() and plistlib.loads(hand_made.read_bytes()).get("ProgramArguments") == [str(WRAPPER), "worker"]:
        bootout(agents, HAND_MADE)
    wanted = {f"pull-{name}-{slot}": (name, slot) for name, slot in runs}
    for task in owned(agents).keys() - wanted.keys():
        bootout(agents, "dev.buildpool." + task)
    for task, (name, slot) in wanted.items():
        agent(task, arguments(name, slot), LAUNCHD)


def running(label):
    out = subprocess.run(["launchctl", "list", label], capture_output=True, text=True, timeout=10)
    if out.returncode != 0 or not re.search(r'"PID" = \d+;', out.stdout):
        raise RuntimeError(f"{label} is not running")


def check(name, slot, label, root=ROOT, alive=running):
    alive(label)
    marker = home(name, root) / "state" / f"{worker(name, root)['name']}.{slot}.unclean"
    if marker.exists():
        raise RuntimeError(f"slot {slot} is quarantined after an uncertain cleanup")


def checks(agents, engine_probe):
    """A health check for each installed pull-agent slot."""
    found = {}
    for task, (name, slot) in sorted(owned(agents).items()):
        def probe(name=name, slot=slot, label="dev.buildpool." + task):
            check(name, slot, label)
            if name == "linux":
                engine_probe(ROOT / "engine.sock")
        found[task.replace("-", "_")] = probe
    return found
