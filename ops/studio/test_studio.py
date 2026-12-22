from contextlib import closing, redirect_stdout
import importlib.util
import io
import json
import plistlib
import subprocess
import sys
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

import install
import services
from test_pull_agents import Launchd

spec = importlib.util.spec_from_file_location("tart", Path(__file__).resolve().parents[2] /
                                             "crates/buildpool/src/engine/tart.py")
tart = importlib.util.module_from_spec(spec)
spec.loader.exec_module(tart)


class Studio(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name)
        self.database = self.root / "controller.sqlite"
        self.backups = self.root / "backups"

    def database_fixture(self):
        db = sqlite3.connect(self.database)
        self.addCleanup(db.close)
        db.executescript("""
            pragma journal_mode=wal;
            create table config(version integer, toml text);
            insert into config values(1,'workers=[]');
            create table jobs(finished_ms integer);
            insert into jobs values(42);
            create table leases(id integer);
        """)
        return db

    def test_online_snapshot_and_retention(self):
        live = self.database_fixture()
        for count in range(9):
            with patch.object(services.time, "strftime", return_value=f"20261201-00000{count}"):
                latest = services.backup(self.database, self.backups)
        self.assertEqual(len(list(self.backups.glob("controller-*.sqlite"))), 7)
        self.assertEqual(latest.stat().st_mode & 0o777, 0o600)
        self.assertEqual(install.verify(latest), "workers=[]")
        self.assertEqual(install.verify(self.backups / "last-drained.sqlite"), "workers=[]")
        live.execute("delete from jobs")
        with closing(sqlite3.connect(latest)) as copy:
            self.assertEqual(copy.execute("select * from jobs").fetchall(), [(42,)])

    def test_failed_backup_preserves_previous(self):
        self.database_fixture()
        good = services.backup(self.database, self.backups)
        with self.assertRaises(sqlite3.Error):
            services.backup(self.root / "missing", self.backups)
        self.assertEqual(install.verify(good), "workers=[]")

    def test_reject_live_leases(self):
        live = self.database_fixture()
        live.execute("insert into leases values(1)")
        live.commit()
        with self.assertRaisesRegex(ValueError, "leases"):
            install.verify(services.backup(self.database, self.backups))

    def test_source_and_cache_boundaries(self):
        source = self.root / "source"
        source.mkdir()
        (source / ".env").write_text("private")
        (source / "main").write_text("hello")
        stage = self.root / "input"
        stage.mkdir()
        job = dict(source=str(source), caches={"target": "/workspace/target"},
                   argv=["true"], env={}, output=None)
        tree = tart.snapshot(job, stage, [".env"])
        self.assertFalse((tree / ".env").exists())
        request = dict(job=job, slot=1, worktree=str(source), scoped=["target"])
        with patch.object(tart, "HOME", self.root):
            def cache():
                return tart.mounts("buildpool-golden-gate", request, tree)
            first = cache()
            self.assertEqual(first, cache())
            (tree / "main").write_text("changed")
            self.assertNotEqual(first, cache())
            (tree / "main").write_text("hello")
            # Caches follow the submitting worktree (PR 89), not the job's source path.
            request["worktree"] += "-other"
            self.assertNotEqual(first, cache())

    def test_export_never_follows_guest_link_or_overwrites(self):
        secret = self.root / "secret"
        secret.write_text("x")
        link = self.root / "link"
        link.symlink_to(secret)
        destination = self.root / "out"
        with self.assertRaises(OSError):
            tart.export(link, destination)
        self.assertFalse(destination.exists())
        tart.export(secret, destination)
        with self.assertRaises(FileExistsError):
            tart.export(secret, destination)

    def test_guest_argv_env_and_nonzero_exit(self):
        share = self.root / "share"
        source = share / "input"
        (source / "tree").mkdir(parents=True)
        (share / "result").mkdir()
        value = "literal $HOME & * ' space"
        req = dict(argv=[sys.executable, "-c",
                         "import sys, os;print(sys.argv[1]);print(os.environ['ARG']);sys.exit(17)", value],
                   env={"ARG": value}, mounts=[], output=None)
        (source / "command.json").write_text(json.dumps(req))
        code = tart.GUEST.replace("/Volumes/My Shared Files", str(share))
        output = subprocess.check_output([sys.executable, "-I", "-c", code],
                                         env={"HOME": str(self.root)}, text=True)
        self.assertEqual(output.splitlines(), [value, value])
        self.assertEqual((share / "result/exit").read_text(), "17")

    def test_install_refreshes_worker_scripts_only_on_an_installed_studio(self):
        # bp-ili: a fixed run-worker.sh and guest-dns.sh must reach an existing installation.
        source, base = self.root / "source", self.root / "base"
        source.mkdir()
        base.mkdir()
        (source / "run-worker.sh").write_text("new worker")
        (source / "guest-dns.sh").write_text("new dns")
        (source / "aws-credentials.sh").write_text("new aws")
        services.refresh_worker_scripts(source, base)
        self.assertEqual(list(base.iterdir()), [])
        (base / "run-worker.sh").write_text("old worker")
        services.refresh_worker_scripts(source, base)
        self.assertEqual((base / "run-worker.sh").read_text(), "new worker")
        self.assertEqual((base / "run-worker.sh").stat().st_mode & 0o777, 0o700)
        self.assertEqual((base / "guest-dns.sh").read_text(), "new dns")
        self.assertEqual((base / "guest-dns.sh").stat().st_mode & 0o777, 0o600)
        self.assertEqual((base / "aws-credentials.sh").stat().st_mode & 0o777, 0o700)
        self.assertEqual(sorted(p.name for p in base.iterdir()), ["aws-credentials.sh", "guest-dns.sh", "run-worker.sh"])

    def installed(self, launchd):
        """services.install() against launchd and directories of this test only; its exit code and output."""
        out = io.StringIO()
        self.assertFalse(self.root.is_relative_to(Path.home()), "a test must never install into the real home")
        paths = dict(BASE=self.root, ROOT=self.root / "operations", AGENTS=self.root / "agents",
                     LOG=self.root / "logs", BACKUPS=self.backups, DB=self.database)
        with patch.multiple(services, **paths), patch.object(services.pull_agents, "ROOT", self.root / "ohio"), \
                patch.object(services.pull_agents, "WRAPPER", self.root / "bin/buildpool-ohio"), \
                launchd.patched(), redirect_stdout(out):
            return services.install(), out.getvalue()

    def test_install_refreshes_the_worker_scripts_below_the_patched_base(self):
        # A default argument would keep the real BASE, and a test would write to the real installation.
        (self.root / "run-worker.sh").write_text("old worker")
        self.assertEqual(self.installed(Launchd())[0], 0)
        self.assertNotEqual((self.root / "run-worker.sh").read_text(), "old worker")

    def test_an_agent_that_does_not_stop_leaves_the_others_running(self):
        # bp-0jo.23: a stuck console aborted install and left backup and health down.
        launchd = Launchd()
        self.assertEqual(self.installed(launchd)[0], 0)
        launchd.stuck.add("dev.buildpool.console")
        launchd.calls.clear()
        code, out = self.installed(launchd)
        self.assertEqual(code, 1)
        self.assertIn("dev.buildpool.console: error, run services.py install again", out)
        self.assertEqual([Path(c[-1]).stem for c in launchd.calls if c[1] == "bootstrap"],
                         ["dev.buildpool.backup", "dev.buildpool.health"])

    def test_install_may_run_under_another_interpreter_but_not_over_another_installation(self):
        launchd = Launchd()
        self.assertEqual(self.installed(launchd)[0], 0)
        plist = self.root / "agents/dev.buildpool.health.plist"
        spec = plistlib.loads(plist.read_bytes())
        plist.write_bytes(plistlib.dumps(dict(spec, ProgramArguments=["/old/python3", *spec["ProgramArguments"][1:]])))
        self.assertEqual(self.installed(launchd)[0], 0)
        self.assertEqual(plistlib.loads(plist.read_bytes())["ProgramArguments"][0], sys.executable)
        plist.write_bytes(plistlib.dumps(dict(spec, ProgramArguments=[sys.executable, "/other/services.py", "health"])))
        code, out = self.installed(launchd)
        self.assertEqual(code, 1)
        self.assertIn("another installation owns dev.buildpool.health", out)

    def test_the_installed_copy_runs_without_the_checkout(self):
        self.assertEqual(self.installed(Launchd())[0], 0)
        result = subprocess.run([sys.executable, "-B", "-c", "import services"], cwd=self.root / "operations",
                                capture_output=True, text=True, env={"HOME": str(self.root)})
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_an_old_python_is_refused_with_the_command_to_use(self):
        # bp-bab: macOS ships Python 3.9, which has no tomllib.
        for name in ("services.py", "install.py"):
            script = Path(services.__file__).with_name(name)
            code = (f"import runpy, sys; sys.version_info = (3, 9, 6); sys.modules['tomllib'] = None; "
                    f"runpy.run_path({str(script)!r}, run_name='__main__')")
            result = subprocess.run([sys.executable, "-B", "-c", code], capture_output=True, text=True,
                                    env={"HOME": str(self.root)})
            self.assertEqual(result.returncode, 1)
            self.assertIn("uv run --no-project --python 3.13 python ops/studio/" + name, result.stderr)
            self.assertNotIn("Traceback", result.stderr)

    def test_health_rejects_stale_snapshot(self):
        with patch.object(services, "BACKUPS", self.backups):
            with self.assertRaises(RuntimeError):
                services.recent()
            self.database_fixture()
            services.backup(self.database, self.backups)
            services.recent()
            with patch.object(services.time, "time", return_value=10**12):
                with self.assertRaises(RuntimeError):
                    services.recent()

    def test_console_only_shares_matching_worker_check_results(self):
        workers = [dict(provider="mac", id="studio", platform="linux/arm64", state="unknown"),
                   dict(provider="mac", id="studio-macos", platform="darwin/arm64", state="unknown")]
        workers.extend([dict(workers[0], state="stopped"), dict(workers[0], id="different")])
        snapshot = {"workers": workers}
        with patch.object(services, "ROOT", self.root):
            services.add_worker_checks(snapshot)
            status = self.root / "health.json"
            status.write_text(json.dumps({"observed_at": 42, "errors": {}}))
            services.add_worker_checks(snapshot)
            self.assertFalse(any("local_check" in worker for worker in workers))
            status.write_text(json.dumps({"observed_at": 42, "checks": {"linux_engine": False},
                                          "errors": {"linux_engine": "private diagnostic"}}))
            services.add_worker_checks(snapshot)
            self.assertEqual(workers[0]["local_check"], {"kind": "linux_engine", "passed": False, "observed_ms": 42000})
            self.assertNotIn("private diagnostic", json.dumps(snapshot))
            self.assertFalse(any("local_check" in worker for worker in workers[1:]))
            status.write_text(json.dumps({"observed_at": 45, "checks": {"macos_base": True}}))
            services.add_worker_checks(snapshot)
            self.assertTrue(workers[1]["local_check"]["passed"])

    def test_resource_profiles_match_the_local_controller_and_only_publish_limits(self):
        db = self.database_fixture()
        db.executescript("""
            alter table config add column id integer default 1;
            create table controller_state(key, value);
            insert into controller_state values('observer.id.v1', x'ab');
            update config set toml='[aws]
profile = "private"
[[aws.instances]]
instance_id = "i-1"
[[aws.instances]]
instance_id = "i-2"
slot_resources = { cpus = 6, memory_mib = 12288 }';
        """)
        identity, resources = services.instance_resources(self.database)
        self.assertEqual(identity, 'ab')
        self.assertEqual(resources["ec2-i-1"], {"mode": "shared"})
        self.assertEqual(resources["ec2-i-2"], {"mode": "limited", "cpu": 6, "memory_mib": 12288})
        self.assertNotIn("private", json.dumps(resources))
        worker = {"id": "ec2-i-1", "provider": "aws"}
        with patch.object(services, "ROOT", self.root):
            (self.root / "health.json").write_text(json.dumps(dict(
                controller_id=identity, resources=resources, checks={}, observed_at=int(services.time.time()))))
            services.add_worker_checks({"controller_id": "cd", "workers": [worker]})
            self.assertNotIn("slot_profile", worker)
            services.add_worker_checks({"controller_id": "ab", "workers": [worker]})
            self.assertEqual(worker["slot_profile"], {"mode": "shared"})

    def test_vm_resources_use_per_vm_and_shared_units(self):
        with patch.object(services.subprocess, "check_output",
                          return_value=b'{"name":"buildpool","cpus":12,"memory":25769803776}'):
            self.assertEqual(services.vm_resources("linux_engine"),
                             {"mode": "shared", "cpu": 12, "memory_mib": 24576})
        with patch.object(services.subprocess, "check_output", return_value=b'{"CPU":6,"Memory":16384}'):
            self.assertEqual(services.vm_resources("macos_base"),
                             {"mode": "vm", "cpu": 6, "memory_mib": 16384})
