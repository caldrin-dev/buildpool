from pathlib import Path
import plistlib
import sqlite3
import subprocess
import tempfile
import unittest
from contextlib import closing, redirect_stdout
import io
from unittest.mock import patch

import pull_agents
import services

HERE = Path(__file__).resolve().parent
LINUX = '[[workers]]\nname="studio"\nprovider="mac"\nplatform="linux/arm64"\nslots={slots}\nengine="unix:///x.sock"\n'
MACOS = '[[workers]]\nname="studio-macos"\nprovider="mac"\nplatform="darwin/arm64"\nslots={slots}\nengine="tart://buildpool-golden-gate"\n'
AWS = '[[workers]]\nname="studio-aws"\nprovider="{provider}"\nplatform="linux/amd64"\nslots=1\nengine="tailscale://t.ts.net:7400"\n'


class Launchd:
    """launchctl for the tests: the loaded labels, and labels that fail to boot out or bootstrap."""

    def __init__(self):
        self.loaded, self.stuck, self.refuse, self.calls = set(), set(), set(), []

    def __call__(self, argv, check=False, text=False, **_):
        argv = [str(a) for a in argv]
        self.calls.append(argv)
        verb, target = argv[1], argv[-1]
        label = Path(target).stem if verb == "bootstrap" else target.rsplit("/", 1)[-1]
        code = 0
        if verb == "bootstrap":
            code = 5 if label in self.refuse else 0
            if not code:
                self.loaded.add(label)
        elif verb == "bootout":
            code = 113 if label not in self.loaded else 5 if label in self.stuck else 0
            if not code:
                self.loaded.discard(label)
        elif verb in ("print", "list"):
            code = 0 if label in self.loaded else 113
        if check and code:
            raise subprocess.CalledProcessError(code, argv)
        out = '"PID" = 7;' if verb == "list" and not code else ""
        return subprocess.CompletedProcess(argv, code, out if text else out.encode(), "" if text else b"")

    def running(self, label):
        if label not in self.loaded:
            raise RuntimeError(f"{label} is not running")


class PullAgents(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.work = Path(work.name)
        self.root = self.work / "ohio"
        self.agents = self.work / "LaunchAgents"
        for path in (self.root / "macos", self.root / "aws", self.agents):
            path.mkdir(parents=True)
        self.wrapper = self.work / "bin/buildpool-ohio"
        self.backup = self.root / pull_agents.BACKUP
        self.launchd = Launchd()

    def ready(self):
        """An agent binary, so that install manages the agents."""
        (self.root / "buildpool").write_text("binary")
        self.wrapper.parent.mkdir(exist_ok=True)

    def slot(self, label, args):
        (self.agents / (label + ".plist")).write_bytes(plistlib.dumps(dict(Label=label, ProgramArguments=args)))
        self.launchd.loaded.add(label)

    def hand_made(self, args=None):
        self.slot("dev.buildpool.ohio", args or [str(self.wrapper), "worker"])

    def install(self, items=lambda _: True, database=None):
        with patch.object(pull_agents, "ROOT", self.root), patch.object(pull_agents, "WRAPPER", self.wrapper), \
                patch.object(services, "AGENTS", self.agents), patch.object(services, "LOG", self.work / "logs"), \
                patch.object(subprocess, "run", self.launchd), redirect_stdout(io.StringIO()):
            return pull_agents.install(
                lambda task, args, extra: services.agent(task, args, extra=extra, restart=False),
                self.agents, database or self.work / "retired.sqlite", HERE, items)

    def health(self, probe=lambda _: None):
        """The failing pull-agent checks and their errors."""
        errors = {}
        with patch.object(pull_agents, "WRAPPER", self.wrapper):
            for name, check in pull_agents.checks(self.agents, probe, self.root, self.launchd.running).items():
                try:
                    check()
                except Exception as exc:
                    errors[name] = str(exc)
        return errors

    def configure(self, name, text):
        (pull_agents.home(name, self.root) / "worker.toml").write_text(text)

    def studio(self, workers):
        database = self.work / "controller.sqlite"
        database.unlink(missing_ok=True)
        with closing(sqlite3.connect(database)) as db:
            db.execute("create table config(id integer, version integer, toml text)")
            db.execute("insert into config values(1, 1, ?)", (workers,))
            db.commit()
        return database

    def plan(self, database, items):
        return pull_agents.plan(database, self.root, lambda service: items(service.split(".")[-2]))

    def test_plan_runs_valid_agents_and_holds_enrolled_ones_with_an_error(self):
        clear = self.work / "clear.sqlite"
        self.studio('[[workers]]\nname="studio"\nplatform="linux/arm64"\n').rename(clear)
        busy = self.studio('[[workers]]\nname="studio-macos"\nplatform="darwin/arm64"\n')

        def locked(agent):
            if agent == "macos":
                raise RuntimeError("Keychain lookup failed with exit 36")
            return True

        rows = [
            # (linux slots, macOS slots, aws provider, Keychain, Studio database, runs, held agents)
            (1, 2, "aws", lambda _: True, clear, {"linux": 1, "macos": 2, "aws": 1}, set()),
            (1, 2, "aws", lambda a: a != "aws", clear, {"linux": 1, "macos": 2}, {"aws"}),
            (1, 2, "aws", locked, clear, {"linux": 1, "aws": 1}, {"macos"}),
            (1, 2, "aws", lambda _: True, busy, {"linux": 1, "aws": 1}, {"macos"}),
            (2, 3, "mac", lambda _: True, self.work / "retired.sqlite", {}, {"linux", "macos", "aws"}),
        ]
        for linux, macos, provider, items, database, runs, held in rows:
            with self.subTest(linux=linux, macos=macos, provider=provider, database=database.name):
                self.configure("linux", LINUX.format(slots=linux))
                self.configure("macos", MACOS.format(slots=macos))
                self.configure("aws", AWS.format(provider=provider))
                got, skipped, holds = self.plan(database, items)
                self.assertEqual((got, skipped, set(holds)), (runs, {}, held))
        (self.root / "aws/worker.toml").unlink()
        self.assertEqual(set(self.plan(clear, lambda _: True)[1]), {"aws"})

    def test_keychain_item_is_absent_only_on_item_not_found(self):
        def exits(code):
            return lambda argv, **_: subprocess.CompletedProcess(argv, code)

        def hangs(argv, **_):
            raise subprocess.TimeoutExpired(argv, 15)

        for run, held in [(exits(0), True), (exits(44), False)]:
            with patch.object(subprocess, "run", run):
                self.assertIs(pull_agents.keychain_item("dev.buildpool.ohio.worker"), held)
        for run in (exits(36), exits(1), hangs):
            with patch.object(subprocess, "run", run), self.assertRaises(RuntimeError):
                pull_agents.keychain_item("dev.buildpool.ohio.worker")

    def test_macos_agent_waits_for_the_studio_controller_to_drop_its_macos_worker(self):
        self.assertIsNone(pull_agents.studio_macos(self.work / "missing.sqlite"))
        self.assertIsNone(pull_agents.studio_macos(self.studio('[[workers]]\nname="a"\nplatform="linux/arm64"\n')))
        reason = pull_agents.studio_macos(self.studio('[[workers]]\nname="studio-macos"\nplatform="darwin/arm64"\n'))
        self.assertIn("studio-macos", reason)
        broken = self.work / "broken.sqlite"
        broken.write_text("not a database")
        self.assertIsNotNone(pull_agents.studio_macos(broken))

    def test_install_replaces_the_hand_made_agent_and_keeps_unchanged_slots_running(self):
        self.configure("linux", LINUX.format(slots=1))
        self.assertEqual(self.install(), 0)
        self.assertFalse(self.wrapper.exists(), "no agent binary: nothing installed")
        (self.root / "buildpool").write_text("binary")
        self.wrapper.parent.mkdir()
        self.wrapper.write_text("hand-made")
        for name in pull_agents.HAND_MADE_FILES:
            (self.root / name).write_text(name)
        self.hand_made()
        self.slot("dev.buildpool.ohio.ci", ["/usr/bin/python3", "vm_worker.py"])
        self.slot("dev.buildpool.pull-macos-2", [str(self.wrapper), "--agent", "macos", "worker", "2"])
        self.assertEqual(self.install(), 0)
        self.assertEqual((self.root / "controller-url").read_text(), pull_agents.CONTROLLER)
        self.assertEqual((self.backup / "buildpool-ohio").read_text(), "hand-made")
        self.assertEqual(self.wrapper.read_bytes(), (HERE / "pull-agent.sh").read_bytes())
        self.assertEqual(self.wrapper.stat().st_mode & 0o777, 0o700)
        self.assertEqual(sorted(p.name for p in self.agents.iterdir()),
                         ["dev.buildpool.ohio.ci.plist", "dev.buildpool.pull-linux-1.plist"])
        self.assertEqual(self.launchd.loaded, {"dev.buildpool.ohio.ci", "dev.buildpool.pull-linux-1"})
        spec = plistlib.loads((self.agents / "dev.buildpool.pull-linux-1.plist").read_bytes())
        self.assertEqual(spec["ProgramArguments"], [str(self.wrapper), "--agent", "linux", "worker", "1"])
        self.assertEqual((spec["KeepAlive"], spec["ExitTimeOut"]), (True, 60))
        self.assertNotIn("ProcessType", spec)
        self.assertEqual(sorted(p.name for p in self.backup.iterdir()),
                         sorted(["buildpool-ohio", "dev.buildpool.ohio.plist", *pull_agents.HAND_MADE_FILES]))
        self.launchd.calls.clear()
        self.assertEqual(self.install(), 0)
        self.assertFalse([c for c in self.launchd.calls if c[1] in ("bootout", "bootstrap")])
        self.assertEqual((self.backup / "buildpool-ohio").read_text(), "hand-made")

    def test_install_keeps_an_enrolled_agent_it_cannot_plan_and_health_fails(self):
        self.ready()
        self.configure("linux", LINUX.format(slots=1))
        self.assertEqual(self.install(), 0)
        self.configure("macos", MACOS.format(slots=1))
        self.assertEqual(self.install(), 0)
        cases = [
            ("linux", lambda: self.configure("linux", LINUX.format(slots=2)), lambda _: True),
            ("macos", lambda: None, lambda service: service.endswith("ohio.worker")),
            ("macos", lambda: None, self.locked_keychain),
        ]
        for name, breaks, items in cases:
            with self.subTest(name=name, items=items):
                breaks()
                self.launchd.calls.clear()
                self.assertEqual(self.install(items), 1)
                self.assertFalse([c for c in self.launchd.calls if c[1] == "bootout"])
                self.assertEqual(self.launchd.loaded, {"dev.buildpool.pull-linux-1", "dev.buildpool.pull-macos-1"})
                self.configure("linux", LINUX.format(slots=1))
        self.configure("linux", "not toml [")
        self.assertEqual(self.install(), 1)
        self.assertIn("dev.buildpool.pull-linux-1", self.launchd.loaded)
        errors = self.health()
        self.assertIn("invalid worker.toml", errors["pull_linux"])
        self.assertNotIn("pull_macos_1", errors)

    def locked_keychain(self, service):
        raise RuntimeError(f"Keychain lookup of {service} failed with exit 36")

    def test_hand_made_agent_stays_unless_install_can_replace_it(self):
        self.ready()
        (self.root / "worker.log").write_text("log")
        self.configure("linux", LINUX.format(slots=1))
        self.hand_made()
        self.assertEqual(self.install(lambda _: False), 1, "no Keychain item: Linux agent held")
        self.assertEqual(self.launchd.loaded, {"dev.buildpool.ohio"})
        self.hand_made(["/bin/bash", str(self.wrapper), "worker"])
        self.assertEqual(self.install(), 1, "unrecognised hand-made agent")
        self.assertEqual(self.launchd.loaded, {"dev.buildpool.ohio"})
        self.hand_made()
        self.launchd.stuck.add("dev.buildpool.ohio")
        self.assertEqual(self.install(), 1, "bootout left it loaded")
        self.assertEqual(self.launchd.loaded, {"dev.buildpool.ohio"})
        self.assertEqual(sorted(p.name for p in self.agents.iterdir()), ["dev.buildpool.ohio.plist"])
        self.launchd.stuck.clear()
        self.launchd.refuse.add("dev.buildpool.pull-linux-1")
        self.assertEqual(self.install(), 1, "the new slot did not start")
        self.assertEqual(self.launchd.loaded, {"dev.buildpool.ohio"})
        self.assertEqual(sorted(p.name for p in self.agents.iterdir()), ["dev.buildpool.ohio.plist"])
        self.assertEqual(plistlib.loads((self.agents / "dev.buildpool.ohio.plist").read_bytes())["ProgramArguments"],
                         [str(self.wrapper), "worker"])
        self.assertTrue((self.root / "worker.log").exists(), "files of the hand-made setup stay until it is retired")
        self.assertIn("pull_linux_1", self.health())

    def test_a_bad_pull_agent_plist_fails_health_and_install_without_stopping_them(self):
        self.ready()
        self.configure("linux", LINUX.format(slots=1))
        self.assertEqual(self.install(), 0)
        (self.agents / "dev.buildpool.pull-aws-1.plist").write_text("not a plist")
        self.slot("dev.buildpool.pull-macos-1", [str(self.wrapper), "--agent", "macos", "worker", "x"])
        self.slot("dev.buildpool.pull-macos-2", [str(self.wrapper), "--agent", "macos", "worker", "1"])
        self.assertEqual(self.install(), 1)
        self.assertIn("dev.buildpool.pull-macos-1", self.launchd.loaded)
        self.assertIn("dev.buildpool.pull-linux-1", self.launchd.loaded)
        self.assertEqual(set(self.health()), {"pull_aws_1", "pull_macos_1", "pull_macos_2"})

    def test_unreadable_studio_database_blocks_a_new_macos_agent_and_keeps_a_running_one(self):
        self.ready()
        broken = self.work / "broken.sqlite"
        broken.write_text("not a database")
        self.configure("macos", MACOS.format(slots=2))
        self.assertEqual(self.install(database=broken), 1)
        self.assertEqual(self.launchd.loaded, set())
        self.assertEqual(set(self.health()), {"pull_macos_1", "pull_macos_2"})
        self.assertEqual(self.install(), 0)
        self.assertEqual(self.install(database=broken), 1)
        self.assertEqual(self.launchd.loaded, {"dev.buildpool.pull-macos-1", "dev.buildpool.pull-macos-2"})
        self.assertEqual(self.health(), {})
        (self.root / "macos/worker.toml").unlink()
        self.assertEqual(self.install(database=broken), 0, "de-enrolled: its slots go")
        self.assertEqual(self.launchd.loaded, set())

    def test_health_fails_a_missing_stopped_or_quarantined_slot(self):
        self.configure("macos", MACOS.format(slots=2))
        self.configure("linux", LINUX.format(slots=1))
        probed = []
        errors = self.health(probed.append)
        self.assertEqual(set(errors), {"pull_linux_1", "pull_macos_1", "pull_macos_2"})
        self.assertIn("not installed", errors["pull_macos_1"])
        for slot in ("linux-1", "macos-1", "macos-2"):
            name, number = slot.split("-")
            self.slot("dev.buildpool.pull-" + slot, [str(self.wrapper), "--agent", name, "worker", number])
        self.launchd.loaded = {"dev.buildpool.pull-linux-1", "dev.buildpool.pull-macos-1"}
        errors = self.health(probed.append)
        self.assertEqual(set(errors), {"pull_macos_2"})
        self.assertEqual(probed, [self.root / "engine.sock"])
        self.launchd.loaded.add("dev.buildpool.pull-macos-2")
        (self.root / "macos/state").mkdir()
        (self.root / "macos/state/studio-macos.2.unclean").touch()
        self.assertIn("quarantined", self.health()["pull_macos_2"])

    def test_wrapper_rejects_bad_arguments_before_reading_credentials(self):
        root = self.work / "home/.local/state/buildpool-ohio"
        root.mkdir(parents=True)
        rows = [(["run", "--", "true"], False), (["--agent", "other", "run"], True),
                (["run", "--server=x", "--", "true"], True), (["worker", "0"], True),
                (["--agent", "aws", "worker", "1", "2"], True), (["status"], True)]
        for argv, url in rows:
            with self.subTest(argv=argv):
                if url:
                    (root / "controller-url").write_text("https://controller.example.ts.net")
                result = subprocess.run(["/bin/bash", HERE / "pull-agent.sh", *argv], capture_output=True,
                                        env={"HOME": str(self.work / "home"), "PATH": "/usr/bin:/bin"})
                self.assertEqual(result.returncode, 2 if url else 1, result.stderr)
