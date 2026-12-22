import importlib.util
import io
import json
import plistlib
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import closing, redirect_stdout
from pathlib import Path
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
        job = {"source": str(source), "caches": {"target": "/workspace/target"},
               "argv": ["true"], "env": {}, "output": None}
        tree = tart.snapshot(job, stage, [".env"])
        self.assertFalse((tree / ".env").exists())
        request = {"job": job, "slot": 1, "worktree": str(source), "scoped": ["target"]}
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
        req = {"argv": [sys.executable, "-c",
                         "import sys, os;print(sys.argv[1]);print(os.environ['ARG']);sys.exit(17)", value],
               "env": {"ARG": value}, "mounts": [], "output": None}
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
        paths = {"BASE": self.root, "ROOT": self.root / "operations", "AGENTS": self.root / "agents",
                 "LOG": self.root / "logs", "BACKUPS": self.backups, "DB": self.database}
        with patch.multiple(services, **paths), patch.object(services.pull_agents, "ROOT", self.root / "ohio"), \
                patch.object(services.pull_agents, "WRAPPER", self.root / "bin/buildpool-ohio"), \
                launchd.patched(), redirect_stdout(out):
            services.AGENTS.mkdir(exist_ok=True)
            controller = services.AGENTS / "dev.buildpool.controller.plist"
            if not controller.exists():
                # An installed controller; test_retired_controller.py covers a Studio without one.
                controller.write_bytes(plistlib.dumps({"Label": controller.stem, "ProgramArguments": ["x"]}))
            return services.install(), out.getvalue()

    def test_install_refreshes_the_worker_scripts_below_the_patched_base(self):
        # A default argument would keep the real BASE, and a test would write to the real installation.
        (self.root / "run-worker.sh").write_text("old worker")
        self.assertEqual(self.installed(Launchd())[0], 0)
        self.assertNotEqual((self.root / "run-worker.sh").read_text(), "old worker")

    def controller(self, script, environ=None):
        """An installed controller with that run-controller.sh; its LaunchAgent."""
        plist = self.root / "agents/dev.buildpool.controller.plist"
        plist.parent.mkdir(exist_ok=True)
        plist.write_bytes(plistlib.dumps({"Label": plist.stem, "EnvironmentVariables": environ or {},
                                          "ProgramArguments": [str(self.root / "run-controller.sh")]}))
        (self.root / "workspace-root").unlink(missing_ok=True)
        (self.root / "run-controller.sh").write_text(script)
        return plist

    def test_install_refreshes_the_controller_script_with_its_workspace_root(self):
        # bp-aux: the installed script named the directory, and the new one needed it from the LaunchAgent.
        trees = self.root / "work trees"
        trees.mkdir()
        repo = Path(services.__file__).with_name("run-controller.sh").read_bytes()
        inherited = 'serve --workspace-root "${BUILDPOOL_WORKSPACE_ROOT:?workspace root missing}" --max-in-flight 8'
        for script, environ in [(f'serve --workspace-root "{trees}" --max-in-flight 8', None),
                                ('serve --workspace-root "$HOME/work trees" --max-in-flight 8', None),
                                (inherited, {"BUILDPOOL_WORKSPACE_ROOT": str(trees)})]:
            with self.subTest(script=script):
                plist = self.controller(script, environ)
                before, launchd = plist.read_bytes(), Launchd()
                launchd.loaded.add(plist.stem)
                with patch.object(services, "HOME", self.root):
                    code, out = self.installed(launchd)
                    self.assertEqual((code, (self.root / "run-controller.sh").read_bytes()), (0, repo), out)
                    self.assertEqual(self.installed(launchd)[0], 0, "a second install reads the recorded root")
                self.assertEqual((self.root / "workspace-root").read_text(), str(trees))
                self.assertEqual((self.root / "run-controller.sh").stat().st_mode & 0o777, 0o700)
                self.assertEqual(plist.read_bytes(), before)
                self.assertFalse([c for c in launchd.calls if "dev.buildpool.controller" in c[-1]
                                  and c[1] in ("bootout", "bootstrap", "kickstart")], "never restarts the controller")

    def test_install_keeps_a_controller_script_whose_workspace_root_it_cannot_tell(self):
        gone = self.root / "gone"
        for script in ("serve", f'serve --workspace-root "{gone}"', 'serve --workspace-root "$OTHER/x"',
                       'serve --workspace-root "${BUILDPOOL_WORKSPACE_ROOT:?}"'):
            with self.subTest(script=script):
                self.controller(script)
                code, out = self.installed(Launchd())
                self.assertEqual((code, (self.root / "run-controller.sh").read_text()), (1, script))
                self.assertIn("run-controller.sh: error, left as it is", out)
                self.assertFalse((self.root / "workspace-root").exists())
                self.assertTrue((self.root / "agents/dev.buildpool.health.plist").exists(), "the rest is installed")

    def test_install_records_the_workspace_root_before_it_replaces_the_controller_script(self):
        # The new script needs the file: a controller that starts between the two writes must find what it reads.
        script = f'serve --workspace-root "{self.root}"'
        self.controller(script)
        write = services.pull_agents.write

        def fails(destination, data, mode):
            if destination.name == "run-controller.sh":
                raise OSError("disk full")
            write(destination, data, mode)

        with patch.object(services.pull_agents, "write", fails):
            code, out = self.installed(Launchd())
        self.assertEqual((code, (self.root / "run-controller.sh").read_text()), (1, script))
        self.assertIn("run-controller.sh: error, left as it is: disk full", out)
        self.assertEqual((self.root / "workspace-root").read_text(), str(self.root))

    def test_the_controller_starts_without_a_workspace_root_in_its_environment(self):
        # launchd restarts a loaded job with the environment it was loaded with, whatever its plist says now.
        base = self.root / "Library/Application Support/Buildpool"
        base.mkdir(parents=True)
        trees = self.root / "work trees"
        trees.mkdir()
        security = self.root / "security"
        security.write_text("#!/bin/sh\necho token\n")
        (base / "current").write_text('#!/bin/sh\nprintf "%s\\n" "$@"\n')
        for path in (security, base / "current"):
            path.chmod(0o700)
        # Never the real Keychain: the script names security by its full path.
        script = Path(services.__file__).with_name("run-controller.sh").read_text()
        self.assertIn("/usr/bin/security", script)
        copy = base / "run-controller.sh"
        copy.write_text(script.replace("/usr/bin/security", f'"{security}"'))

        def start():
            return subprocess.run(["/bin/bash", str(copy)], capture_output=True, text=True,
                                  env={"HOME": str(self.root)}, check=False)

        self.assertNotEqual(start().returncode, 0, "no recorded root")
        (base / "workspace-root").write_text(str(trees))
        result = start()
        self.assertEqual(result.returncode, 0, result.stderr)
        argv = result.stdout.splitlines()
        self.assertEqual(argv[argv.index("--workspace-root") + 1], str(trees))
        trees.rmdir()
        result = start()
        self.assertEqual((result.returncode, result.stdout), (1, ""))
        self.assertIn(f"the workspace root '{trees}'", result.stderr)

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

    def test_a_bad_plist_is_reported_and_the_other_agents_are_installed(self):
        launchd = Launchd()
        self.assertEqual(self.installed(launchd)[0], 0)
        plist = self.root / "agents/dev.buildpool.console.plist"
        for data in (b"<?xml version='1.0'?><plist><dict>", b"junk", b"", plistlib.dumps(["x"]),
                     plistlib.dumps({"Label": plist.stem}), plistlib.dumps({"ProgramArguments": 5})):
            with self.subTest(data=data):
                plist.write_bytes(data)
                launchd.calls.clear()
                code, out = self.installed(launchd)
                self.assertEqual((code, plist.read_bytes()), (1, data))
                self.assertIn("dev.buildpool.console: error", out)
                self.assertIn("move it away first", out)
                self.assertEqual([Path(c[-1]).stem for c in launchd.calls if c[1] == "bootstrap"],
                                 ["dev.buildpool.backup", "dev.buildpool.health"])

    def test_an_interrupted_write_keeps_the_previous_plist(self):
        launchd = Launchd()
        self.assertEqual(self.installed(launchd)[0], 0)
        plist = self.root / "agents/dev.buildpool.console.plist"
        before, write_bytes = plist.read_bytes(), Path.write_bytes

        def full(path, data):
            if path.name.startswith(plist.name):
                write_bytes(path, data[:20])
                raise OSError("disk full")
            return write_bytes(path, data)

        with patch.object(Path, "write_bytes", full):
            code, out = self.installed(launchd)
        self.assertEqual((code, plist.read_bytes()), (1, before), out)

    def test_the_installed_copy_runs_without_the_checkout(self):
        self.assertEqual(self.installed(Launchd())[0], 0)
        result = subprocess.run([sys.executable, "-B", "-c", "import services"], cwd=self.root / "operations",
                                capture_output=True, text=True, env={"HOME": str(self.root)}, check=False)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_an_old_python_is_refused_with_the_command_to_use(self):
        # bp-bab: macOS ships Python 3.9, which has no tomllib.
        for name, arguments, shown in (("services.py", ["install"], " install"), ("services.py", [], ""),
                                       ("install.py", ["--key", "a b"], " --key 'a b'")):
            script = Path(services.__file__).with_name(name)
            code = (f"import runpy, sys; sys.version_info = (3, 9, 6); sys.argv[1:] = {arguments!r}; sys.modules['tomllib'] = None; "
                    f"runpy.run_path({str(script)!r}, run_name='__main__')")
            result = subprocess.run([sys.executable, "-B", "-c", code], capture_output=True, text=True,
                                    env={"HOME": str(self.root)}, check=False)
            self.assertEqual(result.returncode, 1)
            self.assertIn("uv run --no-project --python 3.13 python ops/studio/" + name + shown + "\n", result.stderr)
            self.assertNotIn("Traceback", result.stderr)

    def test_health_rejects_stale_snapshot(self):
        with patch.object(services, "BACKUPS", self.backups):
            with self.assertRaises(RuntimeError):
                services.recent()
            self.database_fixture()
            services.backup(self.database, self.backups)
            services.recent()
            with patch.object(services.time, "time", return_value=10**12), self.assertRaises(RuntimeError):
                services.recent()

    def test_console_only_shares_matching_worker_check_results(self):
        workers = [{"provider": "mac", "id": "studio", "platform": "linux/arm64", "state": "unknown"},
                   {"provider": "mac", "id": "studio-macos", "platform": "darwin/arm64", "state": "unknown"}]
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
            (self.root / "health.json").write_text(json.dumps({
                "controller_id": identity, "resources": resources, "checks": {}, "observed_at": int(services.time.time())}))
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
