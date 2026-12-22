"""Install and run the Studio's local console, online snapshots and checks."""
import shlex
import sys

# An older interpreter must reach this message, so the check stays below the linter's minimum version.
if sys.version_info < (3, 11):  # noqa: UP036
    sys.exit("services.py needs Python 3.11 or later, and this is " + sys.version.split()[0]
             + ". Run it with: uv run --no-project --python 3.13 python "
             + shlex.join(["ops/studio/services.py", *sys.argv[1:]]))

import getpass
import json
import os
import plistlib
import re
import shutil
import sqlite3
import subprocess
import tempfile
import time
import tomllib
import urllib.request
from contextlib import closing, nullcontext
from pathlib import Path

import binary_version
import egress_trust
import pull_agents
import slot_locks

HOME = Path.home()
BASE = HOME / "Library/Application Support/Buildpool"
ROOT = BASE / "operations"
DB = BASE / "state/controller.sqlite"
BACKUPS = HOME / "Library/Application Support/Buildpool Backups"
LOG = HOME / "Library/Logs/Buildpool"
AGENTS = HOME / "Library/LaunchAgents"
PORT = 7380


def retired():
    """Whether this Mac has no Studio controller any more: no LaunchAgent, installed or loaded.

    One that is only stopped still has its plist. When launchd cannot tell, it is not retired."""
    label = "dev.buildpool.controller"
    if (AGENTS / (label + ".plist")).exists():
        return False
    try:
        return not pull_agents.loaded(label)
    except pull_agents.ERRORS:
        return False


def controller_database(gone):
    """The controller's database for the pull agents, or None once it is retired: nothing serves its workers."""
    return None if gone else DB


def scheduled_backup():
    """Take a snapshot, or keep the last ones as they are once the controller is retired."""
    if retired():
        print("No Studio controller is installed: no snapshot taken, existing ones kept")
        return 0
    return backup(DB, BACKUPS)


def backup(database=DB, directory=BACKUPS, keep=7):
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    stamp = time.strftime("%Y%m%d-%H%M%S", time.gmtime())
    destination = directory / f"controller-{stamp}.sqlite"
    with tempfile.TemporaryDirectory(dir=directory) as work:
        path = Path(work) / "snapshot.sqlite"
        with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as source, \
                closing(sqlite3.connect(path)) as copy:
            source.backup(copy, pages=512)
            copy.execute("PRAGMA journal_mode=DELETE")
            if copy.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
                raise RuntimeError("snapshot integrity check failed")
            copy.execute("SELECT version FROM config").fetchone()
            jobs = copy.execute("SELECT count(*) FROM jobs").fetchone()[0]
            drained = not copy.execute(
                "SELECT EXISTS(SELECT 1 FROM jobs WHERE finished_ms IS NULL) OR EXISTS(SELECT 1 FROM leases)"
            ).fetchone()[0]
        path.chmod(0o600)
        path.replace(destination)
        if drained:
            clean = Path(work) / "clean"
            os.link(destination, clean)
            clean.replace(directory / "last-drained.sqlite")
    for old in sorted(directory.glob("controller-????????-??????.sqlite"), reverse=True)[keep:]:
        old.unlink()
    print(destination, jobs, "jobs")
    return destination


# These probes belong to this installation, not to remote console entries.
WORKER_CHECKS = {
    ("studio", "linux/arm64"): "linux_engine",
    ("studio-macos", "darwin/arm64"): "macos_base",
}


def slot_profile(mode, cpu, memory_mib):
    if mode == "shared" and cpu is None and memory_mib is None:
        return {"mode": mode}
    if (mode in ("shared", "vm", "limited") and type(cpu) is int and cpu > 0
            and type(memory_mib) is int and memory_mib > 0):
        return {"mode": mode, "cpu": cpu, "memory_mib": memory_mib}
    return None


def vm_resources(kind):
    if kind == "linux_engine":
        output = subprocess.check_output(
            ["/opt/homebrew/bin/colima", "list", "--json"], timeout=10,
            env=dict(os.environ, COLIMA_HOME="/Volumes/Containers/colima",
                     PATH="/opt/homebrew/bin:/usr/bin:/bin:/usr/sbin:/sbin"),
        )
        for line in output.splitlines():
            profile = json.loads(line)
            if profile["name"] == "buildpool":
                return slot_profile("shared", profile["cpus"], profile["memory"] // 1048576)
    elif kind == "macos_base":
        output = subprocess.check_output(
            ["/opt/homebrew/bin/tart", "get", "buildpool-golden-gate", "--format", "json"],
            timeout=15, env=dict(os.environ, TART_HOME="/Volumes/Containers/buildpool-tart"),
        )
        profile = json.loads(output)
        return slot_profile("vm", profile["CPU"], profile["Memory"])
    return None


def instance_resources(database):
    # Older observers omit slot limits. Only standalone instances have an
    # exact ID here. Never guess a fleet member's profile from its size.
    with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True, timeout=0.1)) as db:
        identity, config = db.execute(
            "SELECT lower(hex(value)), toml FROM controller_state CROSS JOIN config "
            "WHERE key='observer.id.v1' AND config.id=1"
        ).fetchone()
    profiles = {}
    for item in tomllib.loads(config).get("aws", {}).get("instances", []):
        limits = item.get("slot_resources")
        profile = (slot_profile("limited", limits.get("cpus"), limits.get("memory_mib"))
                   if limits is not None else slot_profile("shared", None, None))
        profiles["ec2-" + item["instance_id"]] = profile
    return identity, profiles


def add_worker_checks(snapshot):
    try:
        report = json.loads((ROOT / "health.json").read_text())
    except (OSError, ValueError):
        return
    if not isinstance(report, dict) or type(report.get("observed_at")) is not int:
        return
    checks = report.get("checks")
    if not isinstance(checks, dict):
        return
    resources = report.get("resources", {})
    for worker in snapshot["workers"]:
        if not isinstance(worker, dict) or not isinstance(worker.get("id"), str):
            continue
        key = WORKER_CHECKS.get((worker["id"], worker.get("platform"))) if worker.get("provider") == "mac" else None
        resource_key = key
        if (worker.get("provider") == "aws" and report.get("controller_id")
                and report["controller_id"] == snapshot.get("controller_id")):
            resource_key = worker["id"]
        if resource_key and isinstance(resources, dict) and 0 <= time.time() - report["observed_at"] <= 600:
            spec = resources.get(resource_key)
            if isinstance(spec, dict):
                profile = slot_profile(spec.get("mode"), spec.get("cpu"), spec.get("memory_mib"))
                if profile:
                    worker["slot_profile"] = profile
        if key and worker.get("state") == "unknown" and type(checks.get(key)) is bool:
            worker["local_check"] = {"kind": key, "passed": checks[key], "observed_ms": report["observed_at"] * 1000}


def console():
    # services.py and the console gateway are installed side by side.
    import serve

    def read(controller, resource, start, end):
        value = serve.fetch(controller, resource, start, end)
        if resource == "snapshot" and controller.origin == "http://127.0.0.1:7347":
            add_worker_checks(value)
        return value

    token = subprocess.check_output([
        "/usr/bin/security", "find-generic-password", "-s", "dev.buildpool.observer-token",
        "-a", getpass.getuser(), "-w", str(HOME / "Library/Keychains/login.keychain-db")
    ], text=True).strip()
    os.environ["BUILDPOOL_STUDIO_OBSERVER"] = token
    return serve.main(["--config", str(ROOT / "control.toml")], reader=read)


def live():
    end = int(time.time() * 1000)
    url = f"http://127.0.0.1:{PORT}/api/state?from_ms={end-3600000}&to_ms={end}"
    for _ in range(6):
        with urllib.request.urlopen(url, timeout=6) as response:
            view = json.load(response)["controllers"][0]
        if view["status"] == "live":
            return
        time.sleep(1)
    raise RuntimeError("controller snapshot unavailable")


def engine():
    ssh = "/Volumes/Containers/colima/_lima/colima-buildpool/ssh.config"
    # Jobs and the controller's readiness probe pull images by name, so a
    # guest that cannot resolve a registry is not a working engine (bp-bdv).
    subprocess.run(["/usr/bin/ssh", "-o", "BatchMode=yes", "-F", ssh, "lima-colima-buildpool",
                    ("systemctl is-active --quiet buildpool-firewall && "
                     "systemctl is-active --quiet buildpool-egress && "
                     "ss -lnt | grep -q '10.87.0.1:3128' && "
                     "timeout 5 getent ahostsv4 registry-1.docker.io >/dev/null")], check=True, timeout=15)
    dagger_query(HOME / ".local/state/buildpool/engine.sock")


def dagger_query(socket):
    subprocess.run([str(BASE / "bin/dagger"), "query"], input=b"{version}\n",
                   cwd=ROOT, check=True, timeout=25, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                   env=dict(os.environ, _EXPERIMENTAL_DAGGER_RUNNER_HOST="unix://" + str(socket),
                            DAGGER_NO_NAG="1"))


def recent():
    if not any(p.stat().st_mtime > time.time() - 93600 for p in BACKUPS.glob("controller-*.sqlite")):
        raise RuntimeError("no snapshot in 26 hours")


def health():
    errors = {}
    gone = retired()
    checks = {} if gone else {"controller_and_console": live, "linux_engine": engine, "backup": recent}
    if gone and (AGENTS / "dev.buildpool.worker.plist").exists():
        checks["linux_engine"] = engine
    if (ROOT / "macos-enabled").exists():
        checks["macos_base"] = lambda: subprocess.run(
            ["/opt/homebrew/bin/tart", "get", "buildpool-golden-gate"], check=True, timeout=15,
            env=dict(os.environ, TART_HOME="/Volumes/Containers/buildpool-tart"),
            stdout=subprocess.DEVNULL)
    # Pull-agent state fails a check, never the health run.
    try:
        checks.update(pull_agents.checks(AGENTS, dagger_query, controller_database(gone)))
    except Exception as exc:  # noqa: BLE001 - any failure here must still leave a health report
        def pull_agents_failed(reason=f"cannot list the pull agents: {exc}"):
            raise RuntimeError(reason)
        checks["pull_agents"] = pull_agents_failed
    for name, check in checks.items():
        try:
            check()
        except Exception as exc:  # noqa: BLE001 - a probe that fails in any way is a failed check
            errors[name] = str(exc)
    status = ROOT / "health.json"
    previous = json.loads(status.read_text())["errors"] if status.exists() else {}
    results = {name: name not in errors for name in checks}
    # Resource discovery is optional and must not change a probe result.
    identity, resources = None, {}
    try:
        if not gone:
            identity, resources = instance_resources(DB)
    except (sqlite3.Error, OSError, ValueError, KeyError, TypeError):
        pass
    for kind in WORKER_CHECKS.values():
        if results.get(kind):
            try:
                resources[kind] = vm_resources(kind)
            except (subprocess.SubprocessError, OSError, ValueError, KeyError, TypeError):
                pass
    report = json.dumps({"observed_at": int(time.time()), "checks": results, "errors": errors,
                         "resources": resources, "controller_id": identity,
                         "controller": "retired" if gone else "installed"})
    tmp = status.with_suffix(".tmp")
    tmp.write_text(report)
    tmp.replace(status)
    if set(previous) != set(errors):
        message = "Check " + ", ".join(errors) if errors else "All checks recovered"
        subprocess.run(["/usr/bin/osascript", "-e", f'display notification "{message}" with title "Buildpool"'],
                       check=False)
    if errors or previous:
        print(report)
    return int(bool(errors))


def same_owner(old, new):
    """Whether two ProgramArguments start the same installed program.

    For a services.py task the script decides: install may run under another
    interpreter than last time."""
    if new[1:2] == [str(ROOT / "services.py")]:
        return old[1:3] == new[1:3]
    return old[:2] == new[:2]


def agent(task, arguments, interval=None, extra=None, restart=True, hold=nullcontext):
    """Write and load dev.buildpool.<task>, stopping a loaded one inside the context hold() returns."""
    label = "dev.buildpool." + task
    plist = AGENTS / (label + ".plist")
    spec = {"Label": label, "ProgramArguments": arguments, "RunAtLoad": True,
            "StandardErrorPath": str(LOG / (task + ".err.log")),
            "StandardOutPath": str(LOG / (task + ".out.log"))}
    if interval:
        spec["StartInterval"] = interval
    else:
        spec.update(KeepAlive=True, ThrottleInterval=15)
    spec.update(extra or {})
    domain = f"gui/{os.getuid()}"
    if plist.exists():
        old = pull_agents.read_plist(plist)
        if not isinstance(old.get("ProgramArguments"), list):
            raise RuntimeError(f"{plist} has no ProgramArguments, so its owner is unknown; move it away first")
        if not same_owner(old["ProgramArguments"], arguments):
            raise RuntimeError(f"another installation owns {label}")
        # An unchanged job keeps running when asked to, rather than cancel its work.
        if not restart and old == spec and subprocess.run(
                ["launchctl", "print", domain + "/" + label],
                capture_output=True, timeout=10, check=False).returncode == 0:
            return
    else:
        hold = nullcontext
    with hold():
        if plist.exists():
            # Wait for launchd to unload the old job: bootstrapping over it fails.
            pull_agents.stop(label, plist)
        pull_agents.write(plist, plistlib.dumps(spec), 0o600)
        subprocess.run(["launchctl", "bootstrap", domain, str(plist)], check=True, timeout=30)


def refresh_worker_scripts(source, base):
    # The worker LaunchAgent reads these at its next start, so an update
    # takes effect at the next restart or reboot without stopping the worker.
    if not (base / "run-worker.sh").exists():
        return
    # run-worker.sh reads guest-dns.sh, so that one goes first.
    for name, mode in [("guest-dns.sh", 0o600), ("aws-credentials.sh", 0o700), ("run-worker.sh", 0o700)]:
        staged = base / (name + ".new")
        shutil.copyfile(source / name, staged)
        staged.chmod(mode)
        staged.replace(base / name)


def workspace_root(base, agents):
    """The workspace root the installed controller uses, for run-controller.sh to read.

    An installation from before the workspace-root file has it in the controller's
    LaunchAgent or written into its run-controller.sh. Raises when it is in neither
    or is not a directory."""
    recorded = base / "workspace-root"
    script = (base / "run-controller.sh").read_text()
    if recorded.exists():
        value = recorded.read_text().strip()
    elif "BUILDPOOL_WORKSPACE_ROOT" in script:
        plist = agents / "dev.buildpool.controller.plist"
        value = pull_agents.read_plist(plist).get("EnvironmentVariables", {}).get("BUILDPOOL_WORKSPACE_ROOT", "")
    else:
        match = re.search(r'--workspace-root "([^"]+)"', script)
        value = re.sub(r"^\$HOME(?=/)", lambda _: str(HOME), match[1]) if match else ""
    if not os.path.isabs(value) or not os.path.isdir(value):
        raise RuntimeError(f"cannot tell the controller's workspace root ({value or 'none found'}); "
                           f"write its absolute path to {recorded}")
    return value


def refresh_controller_script(source, base, agents):
    """Update run-controller.sh of an installed controller, which reads it at its next start.

    The file it reads goes first, so that a start at any moment works. The
    running controller is never stopped, and its LaunchAgent stays as it is."""
    if not (base / "run-controller.sh").exists():
        return
    pull_agents.write(base / "workspace-root", workspace_root(base, agents).encode(), 0o600)
    pull_agents.write(base / "run-controller.sh", (source / "run-controller.sh").read_bytes(), 0o700)


def install():
    """Install or update everything; 1 when a LaunchAgent was left as it is or did not start."""
    ui = Path(__file__).resolve().parents[2] / "control-ui"
    for path in [ROOT, AGENTS, LOG]:
        path.mkdir(mode=0o700, exist_ok=True, parents=True)
    refresh_worker_scripts(Path(__file__).resolve().parent, BASE)
    # The health agent may start at any moment, so a module goes before the ones that import it.
    for module in (binary_version.__file__, egress_trust.__file__, slot_locks.__file__, pull_agents.__file__, __file__):
        shutil.copy2(module, ROOT)
    shutil.copy2(ui / "serve.py", ROOT)
    shutil.copytree(ui / "static", ROOT / "static", dirs_exist_ok=True)
    (ROOT / "control.toml").write_text(f'''listen_port = {PORT}
[[controllers]]
label = "Studio"
url = "http://127.0.0.1:7347"
token_env = "BUILDPOOL_STUDIO_OBSERVER"
''')
    failed = False
    gone = retired()
    if not gone:
        try:
            refresh_controller_script(Path(__file__).resolve().parent, BASE, AGENTS)
        except pull_agents.ERRORS as exc:
            print(f"run-controller.sh: error, left as it is: {exc}")
            failed = True
    if gone:
        print("No Studio controller is installed: removing its console and backup agents, keeping its snapshots")
    for task, interval in [("console", None), ("backup", 86400), ("health", 300)]:
        try:
            if gone and task != "health":
                pull_agents.bootout(AGENTS, "dev.buildpool." + task)
                continue
            agent(task, [sys.executable, str(ROOT / "services.py"), task], interval)
        except pull_agents.ERRORS as exc:
            # The other agents do not depend on this one: never leave them down for it.
            print(f"dev.buildpool.{task}: error, run services.py install again: {exc}")
            failed = True
            continue
        if task == "backup":
            for _ in range(30):
                if any(BACKUPS.glob("controller-*.sqlite")):
                    break
                time.sleep(1)
    pull = pull_agents.install(
        lambda task, arguments, extra, hold: agent(task, arguments, extra=extra, restart=False, hold=hold),
        AGENTS, controller_database(gone), Path(__file__).resolve().parent)
    return int(failed or bool(pull))


if __name__ == "__main__":
    os.umask(0o077)
    action = {"install": install, "console": console, "backup": scheduled_backup, "health": health}[sys.argv[1]]
    result = action()
    sys.exit(result if isinstance(result, int) else 0)
