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
import stat
import sqlite3
import subprocess
import time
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
# launchctl print exits with ESRCH (113) for a label that is not loaded.
NOT_LOADED = 113
# launchd's default ExitTimeOut, and the extra wait for a job to unload after it.
EXIT_TIMEOUT = 20
STOP_MARGIN = 15

# Agent name: directory below ROOT, Keychain service prefix, required provider,
# platform family of its one configured worker and its most slots.
PROFILES = {
    "linux": ("", "dev.buildpool.ohio", "mac", "linux/", 3),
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
    """The agent's one worker, checked against its profile; ValueError or OSError otherwise."""
    _, _, provider, platform, most = PROFILES[name]
    workers = tomllib.loads((home(name, root) / "worker.toml").read_text()).get("workers", [])
    if not isinstance(workers, list) or len(workers) != 1:
        raise ValueError("configure exactly one [[workers]] table")
    item = workers[0]
    if not isinstance(item, dict):
        raise ValueError("the worker must be a table")
    slots = item.get("slots")
    if item.get("provider") != provider or not str(item.get("platform", "")).startswith(platform):
        raise ValueError(f"expected a {provider} worker for {platform}*")
    if type(slots) is not int or not 1 <= slots <= most:
        raise ValueError(f"invalid slot count: the {name} agent runs 1 to {most} slots")
    if not isinstance(item.get("name"), str):
        raise ValueError("worker has no name")
    return item


def egress_key(name, root=ROOT):
    """The path of the agent's `[egress] signing_key`, or None without an [egress] table.

    Checks the path as the engine does, without opening the key: an absolute
    path to a regular file, not a symlink, with mode 0600. The key is never read."""
    egress = tomllib.loads((home(name, root) / "worker.toml").read_text()).get("egress")
    if egress is None:
        return None
    key = egress.get("signing_key") if isinstance(egress, dict) else None
    if not isinstance(key, str) or not os.path.isabs(key):
        raise ValueError("[egress] signing_key must be an absolute path")
    try:
        info = os.lstat(key)
    except OSError as exc:
        raise ValueError(f"[egress] signing_key {key} is not readable: {exc.strerror}") from exc
    if not stat.S_ISREG(info.st_mode) or stat.S_IMODE(info.st_mode) != 0o600:
        raise ValueError(f"[egress] signing_key {key} must be a regular file with mode 0600")
    return key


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
        names = [w.get("name") for w in workers if isinstance(w, dict) and w.get("platform") == "darwin/arm64"]
    except (sqlite3.Error, OSError, ValueError, TypeError) as exc:
        return f"cannot read the Studio controller configuration ({exc})"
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
            egress_key(name, root)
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
    """Whether launchd has label loaded; raise when launchctl cannot tell."""
    out = subprocess.run(["launchctl", "print", f"{domain()}/{label}"], capture_output=True, timeout=10)
    if out.returncode in (0, NOT_LOADED):
        return out.returncode == 0
    raise RuntimeError(f"launchctl print {label} failed with exit {out.returncode}")


def exit_timeout(plist):
    """The seconds launchd gives the job in plist to exit before it kills it."""
    try:
        value = plistlib.loads(plist.read_bytes()).get("ExitTimeOut")
    except (plistlib.InvalidFileException, ValueError, OSError, AttributeError):
        value = None
    return value if type(value) is int and value > 0 else EXIT_TIMEOUT


def stop(label, plist):
    """Boot label out and wait until launchd has unloaded it, or raise while it is still loaded.

    launchctl bootout can return EINPROGRESS (36) while the job is still
    exiting, so this waits for its exit timeout and some margin."""
    wait = exit_timeout(plist) + STOP_MARGIN
    out = subprocess.run(["launchctl", "bootout", f"{domain()}/{label}"], capture_output=True, text=True,
                         timeout=wait)
    deadline = time.monotonic() + wait
    while loaded(label):
        if time.monotonic() >= deadline:
            raise RuntimeError(f"{label} is still loaded {wait}s after launchctl bootout (exit "
                               f"{out.returncode}: {(out.stderr or '').strip()})")
        time.sleep(1)


def bootout(agents, label):
    """Stop label and remove its plist, or raise and keep the plist while it is still loaded."""
    plist = agents / (label + ".plist")
    try:
        stop(label, plist)
    except ERRORS as exc:
        raise RuntimeError(f"{exc}; kept its plist") from exc
    plist.unlink(missing_ok=True)


def write(destination, data, mode):
    """Replace destination by rename, never in place: a running bash reads its script lazily."""
    staged = destination.with_name(destination.name + ".new")
    staged.write_bytes(data)
    staged.chmod(mode)
    staged.replace(destination)


def hand_made(agents):
    """None without a hand-made Linux agent, "" when install can replace it, else why it cannot.

    Raises when launchctl cannot tell whether one without a plist is loaded."""
    plist = agents / (HAND_MADE + ".plist")
    if not plist.exists():
        return f"{HAND_MADE} is loaded without its plist; boot it out first" if loaded(HAND_MADE) else None
    try:
        args = plistlib.loads(plist.read_bytes()).get("ProgramArguments")
    except (plistlib.InvalidFileException, ValueError, OSError, AttributeError):
        args = None
    if args == [str(WRAPPER), "worker"]:
        return ""
    return (f"{HAND_MADE}.plist does not run {WRAPPER} worker; "
            "boot out and remove that LaunchAgent to enroll the Linux agent")


def retire(agents, start):
    """Replace the hand-made Linux agent with the slot that start() loads.

    Its plist is kept in the backup and loaded again if start() fails."""
    plist = agents / (HAND_MADE + ".plist")
    kept = ROOT / BACKUP / plist.name
    try:
        kept.parent.mkdir(mode=0o700, exist_ok=True)
        shutil.copy2(plist, kept)
    except OSError as exc:
        raise RuntimeError(f"cannot back up {plist.name} ({exc}); {HAND_MADE} left running") from exc
    bootout(agents, HAND_MADE)
    try:
        start()
    except ERRORS as exc:
        raise RuntimeError(f"starting pull-linux-1 failed ({exc}); {restore(agents, plist, kept)}") from exc
    for name in HAND_MADE_FILES:
        try:
            if (ROOT / name).exists():
                (ROOT / name).replace(ROOT / BACKUP / name)
        except OSError as exc:
            raise RuntimeError(f"pull-linux-1 started, but moving {name} to {kept.parent} failed: {exc}") from exc


def restore(agents, plist, kept):
    """Load the hand-made agent again from its backup after pull-linux-1 failed to start; say how it went.

    install never starts over a pull-linux-1 plist it did not write, so the one
    left here is the one start() wrote."""
    try:
        bootout(agents, "dev.buildpool.pull-linux-1")
    except ERRORS as stuck:
        return f"it stays loaded ({stuck}); {HAND_MADE} not restored, its plist is in {kept.parent}"
    try:
        shutil.copy2(kept, plist)
        back = subprocess.run(["launchctl", "bootstrap", domain(), str(plist)], capture_output=True, text=True,
                              timeout=30)
    except ERRORS as exc:
        return f"restoring {HAND_MADE} failed too: {exc}"
    if back.returncode:
        return f"restoring {HAND_MADE} failed too: exit {back.returncode}: {back.stderr.strip()}"
    return f"{HAND_MADE} restored"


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
    retiring = False
    if "linux" in slots:
        try:
            blocked = hand_made(agents)
        except ERRORS as exc:
            blocked = str(exc)
        if blocked:
            held["linux"] = blocked
            del slots["linux"]
        retiring = blocked == ""
    # A slot whose plist install did not write stays as it is, and so does
    # the hand-made agent when that slot is pull-linux-1.
    wanted = {f"pull-{name}-{slot}": (name, slot) for name, count in slots.items() for slot in range(1, count + 1)
              if f"pull-{name}-{slot}" not in errors}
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


def checks(agents, engine_probe, database, root=ROOT, alive=running):
    """A health check per enrolled or installed pull-agent slot and bad plist, and one per agent
    for an invalid worker.toml or, for macOS, a Studio controller that can still run macOS jobs."""
    installed, bad = owned(agents)
    slots, found, problems = dict(installed), {}, {}

    def failing(reason):
        def fail():
            raise RuntimeError(reason)
        return fail

    for name in PROFILES:
        if not (home(name, root) / "worker.toml").exists():
            continue
        problems[name] = []
        try:
            count = worker(name, root)["slots"]
            egress_key(name, root)
        except (OSError, ValueError) as exc:
            problems[name].append(f"invalid worker.toml: {exc}")
            continue
        slots.update({f"pull-{name}-{slot}": (name, slot) for slot in range(1, count + 1)})
    if "macos" in problems or any(name == "macos" for name, _ in slots.values()):
        problems.setdefault("macos", []).append(studio_macos(database))
    for name, reasons in problems.items():
        if any(reasons):
            found["pull_" + name] = failing("; ".join(filter(None, reasons)))
    for task, (name, slot) in slots.items():
        def probe(name=name, slot=slot):
            check(name, slot, agents, root, alive)
            if name == "linux":
                engine_probe(root / "engine.sock")
        found[task.replace("-", "_")] = probe
    for task, reason in bad.items():
        found[task.replace("-", "_")] = failing(reason)
    return dict(sorted(found.items()))
