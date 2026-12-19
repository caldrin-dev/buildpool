"""LaunchAgents for the pull agents that serve the cloud controller from this Mac.

Install never stops a running agent because of an error: it stops an agent's
slots only when its worker.toml is gone or no longer configures them. Health
fails whenever an enrolled agent (one with a worker.toml) is not running."""
from contextlib import closing
import os
from pathlib import Path
import plistlib
import pwd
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
# The hand-made LaunchAgent that the Linux agent replaces, and the files of
# that setup which the managed agents no longer use.
HAND_MADE = "dev.buildpool.ohio"
HAND_MADE_FILES = ("studio-guest-dns.sh", "studio-engine-check.sh", "worker.log")
# The one-time backup of the hand-made setup, below ROOT.
BACKUP = "pre-bp-0jo.13"
# security(1) exits with errSecItemNotFound when the item does not exist.
NOT_FOUND = 44

# Agent name: directory below ROOT, Keychain service prefix, required provider,
# platform family of its one configured worker and its most slots.
PROFILES = {
    "linux": ("", "dev.buildpool.ohio", "mac", "linux/", 1),
    "macos": ("macos", "dev.buildpool.ohio.macos", "mac", "darwin/", 2),
    "aws": ("aws", "dev.buildpool.ohio.aws", "aws", "linux/", 99),
}
# The cleanup of a cancelled job and its tunnel needs more than launchd's default.
LAUNCHD = dict(ExitTimeOut=60, ThrottleInterval=20)
# Failures that leave an agent or slot as it is and fail the install.
ERRORS = (RuntimeError, OSError, ValueError, subprocess.SubprocessError)


def home(name, root=ROOT):
    return root / PROFILES[name][0]


def keychain_item(service):
    """Whether the login Keychain holds the item, without reading its secret.

    Only errSecItemNotFound means absent: a locked or unreachable Keychain raises."""
    user = pwd.getpwuid(os.getuid()).pw_name
    try:
        code = subprocess.run(
            ["/usr/bin/security", "find-generic-password", "-s", service, "-a", user, str(KEYCHAIN)],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=15).returncode
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError(f"Keychain lookup of {service} timed out") from exc
    if code == NOT_FOUND:
        return False
    if code:
        raise RuntimeError(f"Keychain lookup of {service} failed with exit {code}")
    return True


def worker(name, root=ROOT):
    """The agent's one worker, checked against its profile."""
    _, _, provider, platform, most = PROFILES[name]
    workers = tomllib.loads((home(name, root) / "worker.toml").read_text()).get("workers", [])
    if len(workers) != 1:
        raise ValueError("configure exactly one worker")
    item = workers[0]
    slots = item.get("slots")
    if item.get("provider") != provider or not str(item.get("platform", "")).startswith(platform):
        raise ValueError(f"expected a {provider} worker for {platform}*")
    if type(slots) is not int or not 1 <= slots <= most:
        raise ValueError(f"invalid slot count: the {name} agent runs 1 to {most} slots")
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
    """Slots per agent to run, agents not enrolled, and enrolled agents held by an error.

    An agent is enrolled when its worker.toml exists. A held agent keeps the
    slots it has installed, as they are."""
    slots, skipped, held = {}, {}, {}
    for name, (_, service, *_) in PROFILES.items():
        if not (home(name, root) / "worker.toml").exists():
            skipped[name] = "not enrolled: no worker.toml"
            continue
        try:
            count = worker(name, root)["slots"]
            if not has_item(service + ".worker"):
                raise RuntimeError(f"no Keychain item {service}.worker")
        except ERRORS as exc:
            held[name] = str(exc)
            continue
        reason = studio_macos(database) if name == "macos" else None
        if reason:
            held[name] = reason
            continue
        slots[name] = count
    return slots, skipped, held


def arguments(name, slot):
    return [str(WRAPPER), "--agent", name, "worker", str(slot)]


def owned(agents):
    """Installed pull-agent tasks, by the ProgramArguments this module writes,
    and why each other dev.buildpool.pull-* plist is not one."""
    found, bad = {}, {}
    for plist in sorted(agents.glob("dev.buildpool.pull-*.plist")):
        task = plist.stem.removeprefix("dev.buildpool.")
        try:
            args = plistlib.loads(plist.read_bytes()).get("ProgramArguments")
            if not (isinstance(args, list) and len(args) == 5 and args[:2] == [str(WRAPPER), "--agent"]
                    and args[2] in PROFILES and args[3] == "worker"
                    and re.fullmatch(r"[1-9][0-9]?", str(args[4])) and task == f"pull-{args[2]}-{args[4]}"):
                raise ValueError("not a pull-agent slot written by services.py install")
        except (plistlib.InvalidFileException, ValueError, OSError, AttributeError) as exc:
            bad[task] = f"{plist.name}: {exc}"
            continue
        found[task] = (args[2], int(args[4]))
    return found, bad


def domain():
    return f"gui/{os.getuid()}"


def loaded(label):
    return subprocess.run(["launchctl", "print", f"{domain()}/{label}"], capture_output=True,
                          timeout=10).returncode == 0


def bootout(agents, label):
    """Stop label and remove its plist, or raise and keep the plist while it is still loaded."""
    out = subprocess.run(["launchctl", "bootout", f"{domain()}/{label}"], capture_output=True, text=True,
                         timeout=120)
    if loaded(label):
        raise RuntimeError(f"{label} is still loaded after launchctl bootout (exit {out.returncode}: "
                           f"{(out.stderr or '').strip()}); kept its plist")
    (agents / (label + ".plist")).unlink(missing_ok=True)


def write(destination, data, mode):
    """Replace destination by rename, never in place: a running bash reads its script lazily."""
    staged = destination.with_name(destination.name + ".new")
    staged.write_bytes(data)
    staged.chmod(mode)
    staged.replace(destination)


def retirable(agents):
    """None without a hand-made Linux agent, else whether it runs the wrapper as install expects."""
    plist = agents / (HAND_MADE + ".plist")
    if not plist.exists():
        return None
    try:
        return plistlib.loads(plist.read_bytes()).get("ProgramArguments") == [str(WRAPPER), "worker"]
    except (plistlib.InvalidFileException, ValueError, OSError, AttributeError):
        return False


def retire(agents, start):
    """Replace the hand-made Linux agent with the slot that start() loads.

    Its plist is kept in the backup and loaded again if start() fails."""
    plist = agents / (HAND_MADE + ".plist")
    kept = ROOT / BACKUP / plist.name
    kept.parent.mkdir(mode=0o700, exist_ok=True)
    shutil.copy2(plist, kept)
    bootout(agents, HAND_MADE)
    try:
        start()
    except ERRORS as exc:
        try:
            bootout(agents, "dev.buildpool.pull-linux-1")
        except ERRORS as stuck:
            raise RuntimeError(f"starting pull-linux-1 failed ({exc}) and it stays loaded ({stuck}); "
                               f"{HAND_MADE} not restored, its plist is in {kept.parent}") from exc
        shutil.copy2(kept, plist)
        back = subprocess.run(["launchctl", "bootstrap", domain(), str(plist)], capture_output=True, text=True,
                              timeout=30)
        restored = "restored" if back.returncode == 0 else f"restoring it failed too: {back.stderr.strip()}"
        raise RuntimeError(f"starting pull-linux-1 failed ({exc}); {HAND_MADE} {restored}") from exc
    for name in HAND_MADE_FILES:
        if (ROOT / name).exists():
            (ROOT / name).replace(ROOT / BACKUP / name)


def install(agent, agents, database, source, has_item=keychain_item):
    """Install the wrapper and one LaunchAgent per enrolled slot; 1 when anything was left as it is.

    agent(task, arguments, extra) writes and loads dev.buildpool.<task>."""
    if not (ROOT / "buildpool").exists():
        print("Pull agents: skipped, no agent binary in", ROOT)
        return 0
    WRAPPER.parent.mkdir(parents=True, exist_ok=True)
    backup = ROOT / BACKUP / WRAPPER.name
    if WRAPPER.exists() and not backup.exists() and "services.py install" not in WRAPPER.read_text():
        backup.parent.mkdir(mode=0o700, exist_ok=True)
        shutil.copy2(WRAPPER, backup)
    write(ROOT / "guest-dns.sh", (source / "guest-dns.sh").read_bytes(), 0o600)
    write(ROOT / "engine-check.sh", (source / "pull-engine-check.sh").read_bytes(), 0o600)
    write(ROOT / "controller-url", CONTROLLER.encode(), 0o600)
    write(WRAPPER, (source / "pull-agent.sh").read_bytes(), 0o700)
    slots, skipped, held = plan(database, ROOT, has_item)
    installed, errors = owned(agents)
    retiring = "linux" in slots and retirable(agents) is not None
    if retiring and not retirable(agents):
        held["linux"] = (f"{HAND_MADE}.plist does not run {WRAPPER} worker; "
                         "remove that LaunchAgent to enroll the Linux agent")
        del slots["linux"]
        retiring = False
    wanted = {f"pull-{name}-{slot}": (name, slot) for name, count in slots.items() for slot in range(1, count + 1)}
    for task, (name, _) in installed.items():
        if task not in wanted and name not in held:
            try:
                bootout(agents, "dev.buildpool." + task)
            except ERRORS as exc:
                errors[task] = str(exc)
    for task, (name, slot) in wanted.items():
        def start(task=task, name=name, slot=slot):
            agent(task, arguments(name, slot), LAUNCHD)
        try:
            if retiring and task == "pull-linux-1":
                retire(agents, start)
            else:
                start()
        except ERRORS as exc:
            errors[task] = str(exc)
    for name, reason in skipped.items():
        print(f"Pull agent {name}: {reason}")
    for name, reason in {**held, **errors}.items():
        print(f"Pull agent {name}: error, left as it is: {reason}")
    return int(bool(held or errors))


def running(label):
    out = subprocess.run(["launchctl", "list", label], capture_output=True, text=True, timeout=10)
    if out.returncode != 0 or not re.search(r'"PID" = \d+;', out.stdout):
        raise RuntimeError(f"{label} is not running")


def check(name, slot, agents, root=ROOT, alive=running):
    label = f"dev.buildpool.pull-{name}-{slot}"
    if not (home(name, root) / "worker.toml").exists():
        raise RuntimeError(f"{label} is installed but the {name} agent is not enrolled; run services.py install")
    item = worker(name, root)
    if slot > item["slots"]:
        raise RuntimeError(f"{label} is installed beyond the {item['slots']} configured slots")
    if not (agents / (label + ".plist")).exists():
        raise RuntimeError(f"{label} is not installed; run services.py install")
    alive(label)
    if (home(name, root) / "state" / f"{item['name']}.{slot}.unclean").exists():
        raise RuntimeError(f"slot {slot} is quarantined after an uncertain cleanup")


def checks(agents, engine_probe, root=ROOT, alive=running):
    """A health check per enrolled or installed pull-agent slot, bad plist and invalid worker.toml."""
    installed, bad = owned(agents)
    slots, found = dict(installed), {}

    def failing(reason):
        def fail():
            raise RuntimeError(reason)
        return fail

    for name in PROFILES:
        if not (home(name, root) / "worker.toml").exists():
            continue
        try:
            count = worker(name, root)["slots"]
        except (OSError, ValueError) as exc:
            found["pull_" + name] = failing(f"invalid worker.toml: {exc}")
            continue
        slots.update({f"pull-{name}-{slot}": (name, slot) for slot in range(1, count + 1)})
    for task, (name, slot) in slots.items():
        def probe(name=name, slot=slot):
            check(name, slot, agents, root, alive)
            if name == "linux":
                engine_probe(root / "engine.sock")
        found[task.replace("-", "_")] = probe
    for task, reason in bad.items():
        found[task.replace("-", "_")] = failing(reason)
    return dict(sorted(found.items()))
