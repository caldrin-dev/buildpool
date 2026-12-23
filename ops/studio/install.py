"""Restore a stopped Studio installation from explicit binaries and a verified backup."""
import shlex
import sys

# An older interpreter must reach this message, so the check stays below the linter's minimum version.
if sys.version_info < (3, 11):  # noqa: UP036
    sys.exit("install.py needs Python 3.11 or later, and this is " + sys.version.split()[0]
             + ". Run it with: uv run --no-project --python 3.13 python "
             + shlex.join(["ops/studio/install.py", *sys.argv[1:]]))

import argparse
import os
import shutil
import sqlite3
import subprocess
import tomllib
from contextlib import closing
from pathlib import Path

import services

HERE = Path(__file__).resolve().parent
BASE = services.BASE
LOCAL = Path.home() / ".local"


def verify(path):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
        if db.execute("pragma integrity_check").fetchall() != [("ok",)]:
            raise ValueError("invalid snapshot")
        if db.execute("select count(*) from jobs where finished_ms is null").fetchone()[0]:
            raise ValueError("use a drained snapshot or reconcile unfinished jobs before restoring")
        if db.execute("select count(*) from leases").fetchone()[0]:
            raise ValueError("snapshot has outstanding leases")
        config = db.execute("select toml from config").fetchone()[0]
        tomllib.loads(config)
        return config


def copy(source, destination, mode):
    with source.open("rb") as src, destination.open("xb") as dest:
        shutil.copyfileobj(src, dest)
    destination.chmod(mode)


def restore(args):
    config = verify(args.snapshot.resolve())
    if BASE.exists() or any((services.AGENTS / f"dev.buildpool.{task}.plist").exists()
                            for task in ("worker", "controller")):
        raise SystemExit("existing Studio installation found, refusing to overwrite it")
    if not args.previous_stopped:
        raise SystemExit("stop the previous controller and pass --previous-stopped")
    workspace = args.workspace.resolve(strict=True)
    if not workspace.is_dir() or workspace in BASE.parents or BASE in workspace.parents:
        raise ValueError("select a dedicated source directory outside application state")
    settings = tomllib.loads(config)
    if settings.get("egress", {}).get("signing_key") != str(BASE / "egress.pem"):
        raise ValueError("snapshot uses a different signing key path")
    for item in ("api", "observer", "maintenance"):
        subprocess.run(["security", "find-generic-password", "-s", f"dev.buildpool.{item}-token",
                        "-a", services.getpass.getuser()], stdout=subprocess.DEVNULL, check=True)
    for relative in ("bin", "state"):
        (BASE / relative).mkdir(mode=0o700, parents=True)
    for directory in (LOCAL / "bin", LOCAL / "state/buildpool", services.LOG, services.AGENTS):
        directory.mkdir(parents=True, exist_ok=True)
    for name in ("buildpool", "dagger", "session-manager-plugin"):
        copy(args.binaries / name, BASE / "bin" / name, 0o700)
    copy(args.key, BASE / "egress.pem", 0o600)
    copy(args.snapshot, services.DB, 0o600)
    (BASE / "buildpool.toml").write_text(config)
    (BASE / "workspace-root").write_text(str(workspace))
    (BASE / "current").symlink_to(BASE / "bin/buildpool")
    (LOCAL / "bin/buildpool").symlink_to(BASE / "current")
    (LOCAL / "state/buildpool/engine.sock").symlink_to(BASE / "engine.sock")
    copy(HERE / "buildpool-studio", LOCAL / "bin/buildpool-studio", 0o700)
    for script in ("run-controller.sh", "run-worker.sh", "aws-credentials.sh"):
        copy(HERE / script, BASE / script, 0o700)
    copy(HERE / "guest-dns.sh", BASE / "guest-dns.sh", 0o600)
    subprocess.run([HERE / "linux.sh"], check=True)
    if any(w["platform"] == "darwin/arm64" for w in settings["workers"]):
        subprocess.run([HERE / "macos.sh"], check=True)
        services.ROOT.mkdir(exist_ok=True)
        (services.ROOT / "macos-enabled").touch()
    services.agent("worker", [str(BASE / "run-worker.sh")])
    # Longer than launchd's default: a stopping controller first ends its jobs,
    # and then waits up to 10 seconds for a database that is locked.
    services.agent("controller", [str(BASE / "run-controller.sh")], extra={"ExitTimeOut": 60})
    return services.install()


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ("snapshot", "binaries", "key", "workspace"):
        parser.add_argument("--" + option, type=Path, required=True)
    parser.add_argument("--previous-stopped", action="store_true")
    sys.exit(restore(parser.parse_args()))
