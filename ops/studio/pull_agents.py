"""LaunchAgents for the pull agents that serve the cloud controller from this Mac.

Install never stops a running agent because of an error: it stops an agent's
slots only when its worker.toml is gone or no longer configures them. Health
fails whenever an enrolled agent (one with a worker.toml) is not running."""
import hashlib
import os
import plistlib
import pwd
import re
import shutil
import socket
import sqlite3
import stat
import subprocess
import time
import tomllib
from contextlib import closing, contextmanager
from functools import partial
from pathlib import Path
from urllib.parse import urlsplit
from xml.parsers.expat import ExpatError

import binary_version
import egress_trust
import slot_locks

# The cloud controller's pull origin. Change it here and reinstall.
CONTROLLER = "https://buildpool.tail3640a.ts.net"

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
# The least time to wait for a job to exit, whatever its plist says: cancelling a
# Buildpool job takes up to a minute. And the extra wait for launchd to unload it.
EXIT_TIMEOUT = 60
STOP_MARGIN = 15
# How long install waits for busy slots, once for the engine and once for the slots.
RESTART_WAIT = 300
# An idle slot trusts its last engine probe for 5 seconds (engine_gate.rs), so install keeps
# the slots locked for longer than that once the old engine is gone. It then waits for the
# new engine to answer, for at most ENGINE_WAIT seconds.
ENGINE_FLOOR = 6
ENGINE_WAIT = 300
# The HTTP/2 client preface with an empty SETTINGS frame, which engine_gate.rs probes with too.
PREFACE = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0"

# Agent name: directory below ROOT, Keychain service prefix, required provider,
# platform family of its one configured worker and its most slots.
PROFILES = {
    "linux": ("", "dev.buildpool.ohio", "mac", "linux/", 3),
    "macos": ("macos", "dev.buildpool.ohio.macos", "mac", "darwin/", 2),
    "aws": ("aws", "dev.buildpool.ohio.aws", "aws", "linux/", 99),
}
# The cleanup of a cancelled job needs more than launchd's default.
LAUNCHD = {"ExitTimeOut": 60, "ThrottleInterval": 20}
# The Linux agent's slots share one engine. One LaunchAgent, not a slot, starts
# its Colima profile and owns the forward to ROOT/engine.sock.
ENGINE = "pull-linux-engine"
COLIMA_HOME = Path("/Volumes/Containers/colima")
# /usr/bin first, so that ssh is the system one; colima is in /opt/homebrew/bin.
ENGINE_PATH = "/usr/bin:/bin:/usr/sbin:/sbin:/opt/homebrew/bin"
# The Colima profile and engine container without colima.conf.
COLIMA_DEFAULT = {"profile": "bp-0jo", "container": "dagger-test"}
# A profile or container name, as the wrapper accepts it.
NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*")
# The Studio controller's own Linux worker drives this profile's engine through
# the LaunchAgent that runs run-worker.sh.
STUDIO_PROFILE = "buildpool"
STUDIO_WORKER = "dev.buildpool.worker"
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
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=15, check=False).returncode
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
        raise ValueError("the worker must be a table")  # noqa: TRY004 - bad file contents
    slots = item.get("slots")
    if item.get("provider") != provider or not str(item.get("platform", "")).startswith(platform):
        raise ValueError(f"expected a {provider} worker for {platform}*")
    if type(slots) is not int or not 1 <= slots <= most:
        raise ValueError(f"invalid slot count: the {name} agent runs 1 to {most} slots")
    if not isinstance(item.get("name"), str):
        raise ValueError("worker has no name")  # noqa: TRY004 - bad file contents
    if name == "linux" and item.get("engine") != f"unix://{root}/engine.sock":
        # The engine agent forwards the guest's engine to that socket; the worker gates its leasing on `engine`.
        raise ValueError(f'the engine must be "unix://{root}/engine.sock", the socket the engine agent forwards')
    return item


def egress_key(name, root=ROOT):
    """The path of the agent's `[egress] signing_key`, or None without an [egress] table.

    Checks what the worker's config loader checks before it reads the key: only
    the keys signing_key and proxy, an HTTP proxy URL without credentials or a
    path, and an absolute path to a regular file, not a symlink, with mode 0600,
    owned by and readable for this user. The key is never opened."""
    egress = tomllib.loads((home(name, root) / "worker.toml").read_text()).get("egress")
    if egress is None:
        return None
    if not isinstance(egress, dict):
        raise ValueError("[egress] must be a table")  # noqa: TRY004 - bad file contents
    unknown = sorted(set(egress) - {"signing_key", "proxy"})
    if unknown:
        raise ValueError("[egress] has unknown keys " + ", ".join(unknown) + "; it takes signing_key and proxy")
    if "proxy" in egress:
        proxy(egress["proxy"])
    key = egress.get("signing_key")
    if not isinstance(key, str) or not os.path.isabs(key):
        raise ValueError("[egress] signing_key must be an absolute path")
    try:
        info = os.lstat(key)
    except OSError as exc:
        raise ValueError(f"[egress] signing_key {key} cannot be checked: {exc.strerror}") from exc
    if not stat.S_ISREG(info.st_mode) or stat.S_IMODE(info.st_mode) != 0o600:
        raise ValueError(f"[egress] signing_key {key} must be a regular file with mode 0600")
    if info.st_uid != os.getuid() or not os.access(key, os.R_OK):
        raise ValueError(f"[egress] signing_key {key} must be owned by and readable for this user")
    return key


def proxy(value):
    """Raise ValueError unless value is an HTTP proxy URL as the worker accepts it."""
    try:
        url = urlsplit(value) if isinstance(value, str) else None
        valid = (url is not None and url.scheme == "http" and bool(url.hostname) and url.username is None
                 and url.password is None and url.path in ("", "/") and not url.query and not url.fragment
                 and "?" not in value and "#" not in value)
        # Reading the port raises ValueError for one out of range or not a number.
        valid = valid and (url.port is None or url.port > 0)
    except ValueError:
        valid = False
    if not valid:
        raise ValueError("[egress] proxy must be an HTTP host and optional port without credentials or a path")


def studio_workers(database, wanted):
    """Names of the Studio controller's workers for which wanted(worker) holds.

    None without a database, which the caller passes as None once the controller
    is retired; ValueError when it cannot be read."""
    if database is None or not database.exists():
        return None
    try:
        with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True, timeout=1)) as db:
            (text,) = db.execute("SELECT toml FROM config").fetchone()
        workers = tomllib.loads(text).get("workers", [])
        return [w.get("name") for w in workers if isinstance(w, dict) and wanted(w)]
    except (sqlite3.Error, OSError, ValueError, TypeError) as exc:
        raise ValueError(f"cannot read the Studio controller configuration ({exc})") from exc


def studio_macos(database):
    """Why the macOS agent must not run beside the Studio controller, or None.

    The controller's macOS worker and the agent share the Tart home. A database
    that cannot be read counts as still having the worker."""
    try:
        names = studio_workers(database, lambda w: w.get("platform") == "darwin/arm64")
    except ValueError as exc:
        return str(exc)
    if names:
        return ("the Studio controller still has macOS worker " + ", ".join(map(str, names))
                + "; drain it and remove it from that configuration first")
    return None


def studio_linux(database, profile):
    """Why the Linux agent must not use the Colima profile, or None.

    The Studio controller's own Linux worker drives the engine of STUDIO_PROFILE,
    and its run-worker.sh restarts that engine for stale guest DNS. A database
    that cannot be read counts as still having the worker."""
    if profile != STUDIO_PROFILE:
        return None
    try:
        names = studio_workers(database, lambda w: w.get("provider") == "mac"
                               and str(w.get("platform", "")).startswith("linux/"))
    except ValueError as exc:
        return str(exc)
    if names:
        return (f"the Studio controller still has Linux worker {', '.join(map(str, names))} on Colima profile "
                f"{profile}; drain it and remove it from that configuration first")
    try:
        running_worker = loaded(STUDIO_WORKER)
    except ERRORS as exc:
        return f"cannot tell whether {STUDIO_WORKER} is loaded ({exc})"
    if running_worker:
        return f"{STUDIO_WORKER} (run-worker.sh) still drives the {profile} engine; boot it out first"
    return None


def colima(root=ROOT):
    """The Linux agent's Colima profile and engine container: COLIMA_DEFAULT,
    changed by the lines of root/colima.conf; ValueError when that file is invalid
    or the profile does not exist under COLIMA_HOME."""
    choice = dict(COLIMA_DEFAULT)
    path = root / "colima.conf"
    if path.exists():
        seen = set()
        # Bytes, so that a CR is part of the value and refused rather than dropped.
        for line in path.read_bytes().decode().split("\n"):
            if not line or line.startswith("#"):
                continue
            key, sep, value = line.partition("=")
            if not sep or key not in choice:
                raise ValueError(f"unknown line in {path}: {line!r}")
            if key in seen:
                raise ValueError(f"duplicate {key} in {path}")
            if not NAME.fullmatch(value):
                raise ValueError(f"bad {key} in {path}: {value!r}")
            seen.add(key)
            choice[key] = value
    profile = choice["profile"]
    if profile == "default":
        raise ValueError(f"{path}: Colima's default profile has another instance name; name the profile")
    if not (COLIMA_HOME / profile / "colima.yaml").is_file():
        raise ValueError(f"no Colima profile {profile} in {COLIMA_HOME}")
    return profile, choice["container"]


def engine_arguments(database, root=ROOT):
    """ProgramArguments of the Linux agent's engine LaunchAgent; ValueError when
    colima.conf is invalid or names the profile the Studio controller still uses."""
    profile, container = colima(root)
    reason = studio_linux(database, profile)
    if reason:
        raise ValueError(reason)
    return [str(WRAPPER), "--agent", "linux", "engine", profile, container]


def digest(*parts):
    """A name for the scripts a job reads when it starts.

    Install records it in the job's plist, which it writes only when it starts
    the job, so a job on older scripts has a plist that differs from the new one."""
    return hashlib.sha256(b"".join(hashlib.sha256(part).digest() for part in parts)).hexdigest()


def engine_extra(scripts):
    return {"EnvironmentVariables": {"PATH": ENGINE_PATH, "COLIMA_HOME": str(COLIMA_HOME),
                                     "BUILDPOOL_SCRIPTS": scripts}}


def slot_extra(scripts):
    return dict(LAUNCHD, EnvironmentVariables={"BUILDPOOL_SCRIPTS": scripts})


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
            if name == "linux":
                engine_arguments(database, root)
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


def read_plist(path):
    """The dictionary in the plist at path; ValueError when it holds none."""
    data = path.read_bytes()
    try:
        value = plistlib.loads(data)
    # plistlib lets the errors of its parsers through: AttributeError is a malformed date.
    except (ExpatError, ValueError, AttributeError, TypeError, LookupError) as exc:
        raise ValueError(f"{path} is not a valid plist ({exc}); move it away first") from exc
    if not isinstance(value, dict):
        raise ValueError(f"{path} is not a plist with a dictionary; move it away first")  # noqa: TRY004 - bad file contents
    return value


def owned(agents):
    """Installed pull-agent slots, by the ProgramArguments this module writes,
    and why each other dev.buildpool.pull-* plist, the engine agent's included,
    is not one this module wrote. A valid engine agent is in neither."""
    found, bad = {}, {}
    for plist in sorted(agents.glob("dev.buildpool.pull-*.plist")):
        task = plist.stem.removeprefix("dev.buildpool.")
        try:
            args = read_plist(plist).get("ProgramArguments")
            if task == ENGINE:
                if not (isinstance(args, list) and len(args) == 6
                        and args[:4] == [str(WRAPPER), "--agent", "linux", "engine"]
                        and all(isinstance(a, str) and NAME.fullmatch(a) for a in args[4:])):
                    raise ValueError("not the Linux engine agent written by services.py install")
                continue
            if not (isinstance(args, list) and len(args) == 5 and args[:2] == [str(WRAPPER), "--agent"]
                    and args[2] in PROFILES and args[3] == "worker"
                    and re.fullmatch(r"[1-9][0-9]?", str(args[4])) and task == f"pull-{args[2]}-{args[4]}"):
                raise ValueError("not a pull-agent slot written by services.py install")
        except (ValueError, OSError) as exc:
            bad[task] = f"{plist.name}: {exc}"
            continue
        found[task] = (args[2], int(args[4]))
    return found, bad


def domain():
    return f"gui/{os.getuid()}"


def loaded(label):
    """Whether launchd has label loaded; raise when launchctl cannot tell."""
    out = subprocess.run(["launchctl", "print", f"{domain()}/{label}"], capture_output=True, timeout=10, check=False)
    if out.returncode in (0, NOT_LOADED):
        return out.returncode == 0
    raise RuntimeError(f"launchctl print {label} failed with exit {out.returncode}")


def exit_timeout(plist):
    """The seconds to give the job in plist to exit: its ExitTimeOut, and at least EXIT_TIMEOUT."""
    try:
        value = read_plist(plist).get("ExitTimeOut")
    except (ValueError, OSError):
        value = None
    return max(value, EXIT_TIMEOUT) if type(value) is int else EXIT_TIMEOUT


def stop(label, plist):
    """Boot label out and wait until launchd has unloaded it, or raise while it is still loaded.

    launchctl bootout can return EINPROGRESS (36) while the job is still
    exiting, so this waits for its exit timeout and some margin, counted from
    before the bootout."""
    wait = exit_timeout(plist) + STOP_MARGIN
    deadline = time.monotonic() + wait
    out = subprocess.run(["launchctl", "bootout", f"{domain()}/{label}"], capture_output=True, text=True,
                         timeout=wait, check=False)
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
        args = read_plist(plist).get("ProgramArguments")
    except (ValueError, OSError):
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
        write(plist, kept.read_bytes(), 0o600)
        back = subprocess.run(["launchctl", "bootstrap", domain(), str(plist)], capture_output=True, text=True,
                              timeout=30, check=False)
    except ERRORS as exc:
        return f"restoring {HAND_MADE} failed too: {exc}"
    if back.returncode:
        return f"restoring {HAND_MADE} failed too: exit {back.returncode}: {back.stderr.strip()}"
    return f"{HAND_MADE} restored"


def answers(path, limit=2):
    """Whether an engine serves the Unix socket at path.

    The probe of engine_gate.rs: an ssh forward accepts a connection whether or not
    the engine behind it runs, so only the server's own SETTINGS frame counts."""
    deadline = time.monotonic() + limit
    header = b""
    try:
        with socket.socket(socket.AF_UNIX) as stream:
            stream.settimeout(limit)
            stream.connect(str(path))
            stream.sendall(PREFACE)
            while len(header) < 9:
                stream.settimeout(max(deadline - time.monotonic(), 0))
                part = stream.recv(9 - len(header))
                if not part:
                    return False
                header += part
    except OSError:
        return False
    # Type 4 (SETTINGS), no ACK flag, stream 0.
    return header[3] == 4 and not header[4] & 1 and header[5:] == bytes(4)


class Silent(RuntimeError):
    """The restarted engine did not answer in time."""


@contextmanager
def hold_until_served(hold, path):
    """Restart the engine in this block, inside hold(), and keep holding until it answers at path.

    An idle slot that still trusts a probe of the old engine would lease a job into a
    dead socket, and that job is not retried. So the hold outlasts such a probe even when
    the restart failed. After it, the slots' own gate keeps them from leasing without an engine."""
    with hold():
        try:
            yield
        finally:
            deadline = time.monotonic() + ENGINE_WAIT
            time.sleep(ENGINE_FLOOR)
        while not answers(path):
            if time.monotonic() >= deadline:
                raise Silent(f"no engine answers at {path} after {ENGINE_WAIT}s")
            time.sleep(1)


def engine(agent, database, errors, scripts):
    """Start the Linux agent's engine LaunchAgent, or restart it when its Colima
    choice or scripts changed; why the Linux agent cannot run, or None.

    A restart cuts the jobs of every slot, so it waits until none runs one, and
    otherwise leaves the engine as it is with an entry in errors. The slots stay
    locked until the new engine answers, or for ENGINE_WAIT. Slot changes never
    touch it: it stops only when the Linux agent is no longer enrolled."""
    if ENGINE in errors:
        return errors.pop(ENGINE)
    try:
        slots = partial(slot_locks.hold, home("linux", ROOT) / "state", worker("linux", ROOT)["name"],
                        range(1, PROFILES["linux"][4] + 1), RESTART_WAIT)
        hold = partial(hold_until_served, slots, ROOT / "engine.sock")
        agent(ENGINE, engine_arguments(database, ROOT), engine_extra(scripts), hold)
    except slot_locks.Busy as exc:
        errors[ENGINE] = f"not restarted: {exc} after {RESTART_WAIT}s; run services.py install again"
    except Silent as exc:
        return f"the engine agent restarted, but {exc}"
    except ERRORS as exc:
        return f"the engine agent did not start: {exc}"
    return None


def start_all(starts, errors):
    """Call every start, and again while its slot is busy, for up to RESTART_WAIT seconds.

    An idle slot never waits for a busy one."""
    deadline = time.monotonic() + RESTART_WAIT
    announced = False
    while starts:
        busy = {}
        for task, start in starts.items():
            try:
                start()
            except slot_locks.Busy as exc:
                busy[task] = start, exc
            except ERRORS as exc:
                errors[task] = str(exc)
        if busy and time.monotonic() >= deadline:
            for task, (_, exc) in busy.items():
                errors[task] = f"not restarted: {exc} after {RESTART_WAIT}s; run services.py install again"
            return
        if busy and not announced:
            print("Waiting for", ", ".join(busy), "to finish their jobs before a restart", flush=True)
            announced = True
        if busy:
            time.sleep(slot_locks.RETRY)
        starts = {task: start for task, (start, _) in busy.items()}


def install(agent, agents, database, source, has_item=keychain_item):
    """Install the wrapper, one LaunchAgent per enrolled slot and the Linux agent's
    engine LaunchAgent; 1 when anything was left as it is.

    While binary_version refuses the shared binary, install says why once, the
    enrolled agents are held, and the wrapper and scripts that their jobs read
    stay as they are. With no agent enrolled that is not a failure.

    agent(task, arguments, extra, hold) writes and loads dev.buildpool.<task>, and
    restarts one that runs with another plist inside the context hold() returns."""
    if not (ROOT / "buildpool").exists():
        print("Pull agents: skipped, no agent binary in", ROOT)
        return 0
    url = CONTROLLER.encode()
    wrapper, guest_dns, engine_check = (
        (source / name).read_bytes() for name in ("pull-agent.sh", "guest-dns.sh", "pull-engine-check.sh"))
    outdated = binary_version.problem(ROOT / "buildpool")
    if outdated:
        print(f"Pull agent binary: {outdated}; the wrapper and scripts are not updated")
    else:
        WRAPPER.parent.mkdir(parents=True, exist_ok=True)
        backup = ROOT / BACKUP / WRAPPER.name
        if WRAPPER.exists() and not backup.exists() and "services.py install" not in WRAPPER.read_text():
            backup.parent.mkdir(mode=0o700, exist_ok=True)
            shutil.copy2(WRAPPER, backup)
        # The wrapper goes first: a slot reads no script, and only the engine agent,
        # which this install starts or restarts after the scripts are in place,
        # reads guest-dns.sh and engine-check.sh. No older wrapper reads a newer script.
        write(ROOT / "controller-url", url, 0o600)
        write(WRAPPER, wrapper, 0o700)
        write(ROOT / "guest-dns.sh", guest_dns, 0o600)
        write(ROOT / "engine-check.sh", engine_check, 0o600)
    slots, skipped, held = plan(database, ROOT, has_item)
    if outdated:
        held.update(dict.fromkeys(slots, "waits for a usable binary"))
        slots = {}
    installed, errors = owned(agents)
    retiring = False
    if "linux" in slots:
        try:
            blocked = hand_made(agents)
            if not blocked:
                # The engine agent starts before the slots, and before the hand-made agent is retired.
                blocked = engine(agent, database, errors,
                                 digest(wrapper, guest_dns, engine_check)) or blocked
        except ERRORS as exc:
            blocked = str(exc)
        if blocked:
            held["linux"] = blocked
            del slots["linux"]
        retiring = blocked == ""
    unenrolled = "linux" in skipped and (agents / f"dev.buildpool.{ENGINE}.plist").exists() and ENGINE not in errors
    # A slot whose plist install did not write stays as it is, and so does
    # the hand-made agent when that slot is pull-linux-1.
    wanted = {f"pull-{name}-{slot}": (name, slot) for name, count in slots.items() for slot in range(1, count + 1)
              if f"pull-{name}-{slot}" not in errors}
    names = {name: worker(name, ROOT)["name"] for name in slots}
    for task, (name, _) in installed.items():
        if task not in wanted and name not in held:
            try:
                bootout(agents, "dev.buildpool." + task)
            except ERRORS as exc:
                errors[task] = str(exc)
    if unenrolled:
        # The engine goes after the slots: a slot that is still draining leases against its socket.
        try:
            bootout(agents, f"dev.buildpool.{ENGINE}")
        except ERRORS as exc:
            errors[ENGINE] = str(exc)
    starts, extra = {}, slot_extra(digest(wrapper, url))
    for task, (name, slot) in wanted.items():
        hold = partial(slot_locks.hold, home(name, ROOT) / "state", names[name], [slot])
        start = partial(agent, task, arguments(name, slot), extra, hold)
        # The hand-made agent goes at once, with its job: retire() stops it before pull-linux-1 starts.
        starts[task] = partial(retire, agents, start) if retiring and task == "pull-linux-1" else start
    start_all(starts, errors)
    for name, reason in skipped.items():
        print(f"Pull agent {name}: {reason}")
    for name, reason in {**held, **errors}.items():
        print(f"Pull agent {name}: error, left as it is: {reason}")
    return int(bool(held or errors))


def running(label):
    out = subprocess.run(["launchctl", "list", label], capture_output=True, text=True, timeout=10, check=False)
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


def check_engine(agents, engine_probe, database, root=ROOT, alive=running):
    """The Linux agent's engine LaunchAgent runs the Colima choice of colima.conf and its engine answers."""
    label = f"dev.buildpool.{ENGINE}"
    if not (home("linux", root) / "worker.toml").exists():
        raise RuntimeError(f"{label} is installed but the linux agent is not enrolled; run services.py install")
    want = engine_arguments(database, root)
    plist = agents / (label + ".plist")
    if not plist.exists():
        raise RuntimeError(f"{label} is not installed; run services.py install")
    if read_plist(plist).get("ProgramArguments") != want:
        raise RuntimeError(f"{label} does not run {want[4]}/{want[5]} from colima.conf; run services.py install")
    alive(label)
    engine_probe(root / "engine.sock")


def check_egress(root=ROOT):
    """The proxy in the Linux agent's guest trusts the key the agent signs with."""
    egress = tomllib.loads((home("linux", root) / "worker.toml").read_text())["egress"]
    egress_trust.check(egress["signing_key"], egress.get("proxy"), colima(root)[0], COLIMA_HOME)


def checks(agents, engine_probe, database, root=ROOT, alive=running):
    """A health check for the shared binary's version, one per enrolled or installed
    pull-agent slot and bad plist, one per agent for an invalid worker.toml or, for
    macOS, a Studio controller that can still run macOS jobs, one for the trust in
    the Linux agent's egress key when it has one, and one for the Linux agent's
    engine, which all of its slots share."""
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
            if egress_key(name, root) and name == "linux":
                found["pull_linux_egress"] = partial(check_egress, root)
        except (OSError, ValueError) as exc:
            problems[name].append(f"invalid worker.toml: {exc}")
            continue
        slots.update({f"pull-{name}-{slot}": (name, slot) for slot in range(1, count + 1)})
    if "macos" in problems or any(name == "macos" for name, _ in slots.values()):
        problems.setdefault("macos", []).append(studio_macos(database))
    for name, reasons in problems.items():
        if any(reasons):
            found["pull_" + name] = failing("; ".join(filter(None, reasons)))
    # One binary serves every agent; without it, install skips them and their slot checks say what is down.
    if (problems or slots) and (root / "buildpool").exists():
        def binary():
            reason = binary_version.problem(root / "buildpool")
            if reason:
                raise RuntimeError(reason)
        found["pull_binary"] = binary
    for task, (name, slot) in slots.items():
        def probe(name=name, slot=slot):
            check(name, slot, agents, root, alive)
        found[task.replace("-", "_")] = probe
    if ENGINE not in bad and ((home("linux", root) / "worker.toml").exists()
                              or (agents / f"dev.buildpool.{ENGINE}.plist").exists()):
        found[ENGINE.replace("-", "_")] = lambda: check_engine(agents, engine_probe, database, root, alive)
    for task, reason in bad.items():
        found[task.replace("-", "_")] = failing(reason)
    return dict(sorted(found.items()))
