import fcntl
from pathlib import Path
import plistlib
import sqlite3
import subprocess
import tempfile
import time
import unittest
from contextlib import ExitStack, closing, redirect_stdout
import io
from unittest.mock import patch

import pull_agents
import services
import slot_locks

HERE = Path(__file__).resolve().parent
ENGINE = "dev.buildpool." + pull_agents.ENGINE
LINUX = '[[workers]]\nname="studio"\nprovider="mac"\nplatform="linux/arm64"\nslots={slots}\nengine="unix://ROOT/engine.sock"\n'
MACOS = '[[workers]]\nname="studio-macos"\nprovider="mac"\nplatform="darwin/arm64"\nslots={slots}\nengine="tart://buildpool-golden-gate"\n'
AWS = '[[workers]]\nname="studio-aws"\nprovider="{provider}"\nplatform="linux/amd64"\nslots=1\nengine="tailscale://t.ts.net:7400"\n'


class Launchd:
    """launchctl for the tests, with the exit codes of macOS 15 and later.

    bootout of a loaded label exits 36 (EINPROGRESS) and the job unloads after
    `delay` more print calls, or never for a label in `stuck`; bootout or print
    of a label that is not loaded exits 113 (ESRCH); print of a label in
    `broken` exits 5; bootstrap of a loaded label or one in `refuse` exits 5,
    and one in `hang` times out. The clock advances only by sleep()."""

    def __init__(self):
        self.loaded, self.stuck, self.refuse, self.broken, self.hang = set(), set(), set(), set(), set()
        self.pending, self.delay, self.now, self.calls = {}, 2, 0.0, []

    def __call__(self, argv, check=False, text=False, **_):
        argv = [str(a) for a in argv]
        self.calls.append(argv)
        verb, target = argv[1], argv[-1]
        label = Path(target).stem if verb == "bootstrap" else target.rsplit("/", 1)[-1]
        code = 0
        if verb == "bootstrap":
            if label in self.hang:
                raise subprocess.TimeoutExpired(argv, 30)
            code = 5 if label in self.refuse or label in self.loaded else 0
            if not code:
                self.loaded.add(label)
        elif verb == "bootout":
            code = 113 if label not in self.loaded else 36
            if code == 36 and label not in self.stuck:
                self.pending[label] = self.delay
        elif verb == "print" and label in self.broken:
            code = 5
        elif verb in ("print", "list"):
            if label in self.pending and verb == "print":
                self.pending[label] -= 1
                if self.pending[label] < 0:
                    del self.pending[label]
                    self.loaded.discard(label)
            code = 0 if label in self.loaded else 113
        if check and code:
            raise subprocess.CalledProcessError(code, argv)
        out = '"PID" = 7;' if verb == "list" and not code else ""
        return subprocess.CompletedProcess(argv, code, out if text else out.encode(), "" if text else b"")

    def running(self, label):
        if label not in self.loaded:
            raise RuntimeError(f"{label} is not running")

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds

    def patched(self):
        """subprocess.run and the clock replaced by this launchd."""
        stack = ExitStack()
        stack.enter_context(patch.object(subprocess, "run", self))
        stack.enter_context(patch.object(time, "monotonic", self.monotonic))
        stack.enter_context(patch.object(time, "sleep", self.sleep))
        return stack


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
        # Colima profiles of this test only, never the Studio's.
        self.colima_home = self.work / "colima"
        for profile in ("bp-0jo", "buildpool", "other"):
            (self.colima_home / profile).mkdir(parents=True)
            (self.colima_home / profile / "colima.yaml").write_text("")
        colima = patch.object(pull_agents, "COLIMA_HOME", self.colima_home)
        colima.start()
        self.addCleanup(colima.stop)

    def loaded(self):
        """The loaded labels other than the Linux engine agent, whose own tests check it."""
        return self.launchd.loaded - {ENGINE}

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
        """install's exit code; what it printed is in self.out."""
        self.out = io.StringIO()
        with patch.object(pull_agents, "ROOT", self.root), patch.object(pull_agents, "WRAPPER", self.wrapper), \
                patch.object(services, "AGENTS", self.agents), patch.object(services, "LOG", self.work / "logs"), \
                self.launchd.patched(), redirect_stdout(self.out):
            return pull_agents.install(
                lambda task, args, extra, hold: services.agent(task, args, extra=extra, restart=False, hold=hold),
                self.agents, database or self.work / "retired.sqlite", HERE, items)

    def health(self, probe=lambda _: None, database=None):
        """The failing pull-agent checks and their errors."""
        errors = {}
        database = database or self.work / "retired.sqlite"
        with patch.object(pull_agents, "WRAPPER", self.wrapper), self.launchd.patched():
            for name, check in pull_agents.checks(self.agents, probe, database, self.root,
                                                  self.launchd.running).items():
                try:
                    check()
                except Exception as exc:
                    errors[name] = str(exc)
        return errors

    def configure(self, name, text):
        (pull_agents.home(name, self.root) / "worker.toml").write_text(text.replace("ROOT", str(self.root)))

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
            (3, 2, "aws", lambda _: True, clear, {"linux": 3, "macos": 2, "aws": 1}, set()),
            (4, 3, "mac", lambda _: True, self.work / "retired.sqlite", {}, {"linux", "macos", "aws"}),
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

    def test_a_linux_engine_other_than_the_forwarded_socket_holds_the_agent(self):
        for engine in ("unix:///x.sock", "tart://buildpool-golden-gate", "tailscale://t.ts.net:7400"):
            with self.subTest(engine=engine):
                self.configure("linux", LINUX.format(slots=1).replace("unix://ROOT/engine.sock", engine))
                slots, _, held = self.plan(self.work / "retired.sqlite", lambda _: True)
                self.assertNotIn("linux", slots)
                self.assertIn(f'unix://{self.root}/engine.sock', held["linux"])
                self.assertIn("pull_linux", self.health())
        self.configure("linux", LINUX.format(slots=1))
        self.assertEqual(self.plan(self.work / "retired.sqlite", lambda _: True)[2], {})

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
        self.assertIn("cannot read", pull_agents.studio_macos(self.studio("workers = 5\n")))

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
                         ["dev.buildpool.ohio.ci.plist", "dev.buildpool.pull-linux-1.plist", ENGINE + ".plist"])
        self.assertEqual(self.launchd.loaded, {"dev.buildpool.ohio.ci", "dev.buildpool.pull-linux-1", ENGINE})
        engine = plistlib.loads((self.agents / (ENGINE + ".plist")).read_bytes())
        self.assertEqual(engine["ProgramArguments"],
                         [str(self.wrapper), "--agent", "linux", "engine", "bp-0jo", "dagger-test"],
                         "without colima.conf: today's profile and container")
        self.assertEqual({key: engine["EnvironmentVariables"][key] for key in ("PATH", "COLIMA_HOME")},
                         dict(PATH=pull_agents.ENGINE_PATH, COLIMA_HOME=str(self.colima_home)))
        starts = [Path(c[-1]).stem for c in self.launchd.calls if c[1] == "bootstrap"]
        self.assertLess(starts.index(ENGINE), starts.index("dev.buildpool.pull-linux-1"))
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
            ("linux", lambda: self.configure("linux", LINUX.format(slots=4)), lambda _: True),
            ("macos", lambda: None, lambda service: service.endswith("ohio.worker")),
            ("macos", lambda: None, self.locked_keychain),
        ]
        for name, breaks, items in cases:
            with self.subTest(name=name, items=items):
                breaks()
                self.launchd.calls.clear()
                self.assertEqual(self.install(items), 1)
                self.assertFalse([c for c in self.launchd.calls if c[1] == "bootout"])
                self.assertEqual(self.loaded(), {"dev.buildpool.pull-linux-1", "dev.buildpool.pull-macos-1"})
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
        # The hand-made agent runs the new wrapper at its next start, so the engine agent stays.
        self.assertEqual(self.install(), 1, "bootout left it loaded")
        self.assertEqual(self.launchd.loaded, {"dev.buildpool.ohio", ENGINE})
        self.assertEqual(sorted(p.name for p in self.agents.iterdir()), ["dev.buildpool.ohio.plist", ENGINE + ".plist"])
        self.launchd.stuck.clear()
        self.launchd.refuse.add("dev.buildpool.pull-linux-1")
        self.assertEqual(self.install(), 1, "the new slot did not start")
        self.assertEqual(self.launchd.loaded, {"dev.buildpool.ohio", ENGINE})
        self.assertEqual(sorted(p.name for p in self.agents.iterdir()), ["dev.buildpool.ohio.plist", ENGINE + ".plist"])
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
        self.assertEqual(self.loaded(), set())
        self.assertEqual(set(self.health()), {"pull_macos_1", "pull_macos_2"})
        self.assertEqual(self.install(), 0)
        self.assertEqual(self.install(database=broken), 1)
        self.assertEqual(self.loaded(), {"dev.buildpool.pull-macos-1", "dev.buildpool.pull-macos-2"})
        self.assertEqual(self.health(), {})
        errors = self.health(database=broken)
        self.assertEqual(set(errors), {"pull_macos"})
        self.assertIn("cannot read the Studio controller configuration", errors["pull_macos"])
        (self.root / "macos/worker.toml").unlink()
        self.assertEqual(self.install(database=broken), 0, "de-enrolled: its slots go")
        self.assertEqual(self.loaded(), set())

    def test_health_fails_a_missing_stopped_or_quarantined_slot(self):
        self.configure("macos", MACOS.format(slots=2))
        self.configure("linux", LINUX.format(slots=1))
        probed = []
        errors = self.health(probed.append)
        self.assertEqual(set(errors), {"pull_linux_1", "pull_linux_engine", "pull_macos_1", "pull_macos_2"})
        self.assertIn("not installed", errors["pull_macos_1"])
        self.assertIn("not installed", errors["pull_linux_engine"])
        for slot in ("linux-1", "macos-1", "macos-2"):
            name, number = slot.split("-")
            self.slot("dev.buildpool.pull-" + slot, [str(self.wrapper), "--agent", name, "worker", number])
        self.slot(ENGINE, [str(self.wrapper), "--agent", "linux", "engine", "bp-0jo", "dagger-test"])
        self.launchd.loaded = {"dev.buildpool.pull-linux-1", "dev.buildpool.pull-macos-1"}
        errors = self.health(probed.append)
        self.assertEqual(set(errors), {"pull_linux_engine", "pull_macos_2"})
        self.assertIn("not running", errors["pull_linux_engine"])
        self.assertEqual(probed, [])
        self.launchd.loaded.add(ENGINE)
        self.assertEqual(set(self.health(probed.append)), {"pull_macos_2"})
        self.assertEqual(probed, [self.root / "engine.sock"])
        self.launchd.loaded.add("dev.buildpool.pull-macos-2")
        (self.root / "macos/state").mkdir()
        (self.root / "macos/state/studio-macos.2.unclean").touch()
        self.assertIn("quarantined", self.health()["pull_macos_2"])

    def test_linux_agent_runs_three_slots_each_checked_for_health(self):
        self.ready()
        self.configure("linux", LINUX.format(slots=3))
        self.assertEqual(self.install(), 0)
        for slot in (1, 2, 3):
            self.assertIn(f"dev.buildpool.pull-linux-{slot}", self.launchd.loaded)
        self.assertEqual(self.health(), {})
        self.launchd.calls.clear()
        self.configure("linux", LINUX.format(slots=2))
        self.assertEqual(self.install(), 0)
        self.assertNotIn("dev.buildpool.pull-linux-3", self.launchd.loaded)
        self.assertEqual([c[1:] for c in self.launchd.calls if c[1] in ("bootout", "bootstrap")],
                         [["bootout", f"gui/{pull_agents.os.getuid()}/dev.buildpool.pull-linux-3"]],
                         "scaling down stops the slot and never the shared engine")
        self.configure("linux", LINUX.format(slots=4))
        self.assertEqual(self.install(), 1)
        self.assertIn("1 to 3 slots", self.out.getvalue())
        self.configure("linux", LINUX.format(slots=3))
        self.assertEqual(self.install(), 0)
        self.launchd.loaded.discard("dev.buildpool.pull-linux-2")
        probed = []
        self.assertEqual(set(self.health(probed.append)), {"pull_linux_2"})
        self.assertEqual(probed, [self.root / "engine.sock"], "one probe of the shared engine")
        (self.root / "worker.toml").unlink()
        self.assertEqual(self.install(), 0, "de-enrolled: the slots and the engine agent go")
        self.assertEqual((self.launchd.loaded, list(self.agents.iterdir())), (set(), []))
        self.assertEqual(self.health(), {})

    def test_egress_signing_key_is_checked_but_never_read_or_printed(self):
        key = self.work / "egress.pem"
        key.write_text("PRIVATE-KEY-BYTES")
        key.chmod(0o600)
        link = self.work / "link.pem"
        link.symlink_to(key)
        loose = self.work / "loose.pem"
        loose.write_text("x")
        loose.chmod(0o644)
        rows = [(f'[egress]\nsigning_key="{key}"\n', None), ("", None),
                (f'[egress]\nsigning_key="{key}"\nproxy="http://10.0.2.2:3128"\n', None),
                ('[egress]\nsigning_key="egress.pem"\n', "absolute"),
                (f'[egress]\nsigning_key="{self.work}/none.pem"\n', "cannot be checked"),
                (f'[egress]\nsigning_key="{loose}"\n', "mode 0600"),
                (f'[egress]\nsigning_key="{link}"\n', "mode 0600"),
                (f'[egress]\nsigning_key="{self.work}"\n', "mode 0600"),
                ("[egress]\nproxy='http://10.87.0.1:3128'\n", "absolute"),
                ("[[egress]]\nsigning_key='/x'\n", "must be a table"),
                (f'[egress]\nsigning_key="{key}"\nsignin_key="/x"\n', "unknown keys signin_key"),
                (f'[egress]\nsigning_key="{key}"\nproxy_url="http://h"\n', "unknown keys proxy_url")]
        for bad in ("x", "https://h:3128", "http://u:p@h:3128", "http://h:3128/path", "http://h?q", "http://h#f",
                    "http://h:99999", "http://:3128", 5):
            value = f'"{bad}"' if isinstance(bad, str) else bad
            rows.append((f'[egress]\nsigning_key="{key}"\nproxy={value}\n', "proxy must be an HTTP host"))
        rows.append((f'[egress]\nsigning_key="{key}"\nproxy="http://h"\n', None))
        self.ready()
        for extra, error in rows:
            with self.subTest(extra=extra):
                # TOML needs top-level keys before the first table: the egress table goes after the workers.
                self.configure("linux", LINUX.format(slots=1) + extra)
                held = self.plan(self.work / "retired.sqlite", lambda _: True)[2]
                if error:
                    self.assertIn(error, held["linux"])
                    self.assertIn("pull_linux", self.health())
                    self.assertNotIn("PRIVATE-KEY-BYTES", held["linux"])
                else:
                    self.assertEqual(held, {})
                    self.assertEqual(pull_agents.egress_key("linux", self.root) is not None, bool(extra))
        self.configure("linux", LINUX.format(slots=1) + f'[egress]\nsigning_key="{key}"\n')
        with patch.object(pull_agents.os, "getuid", lambda: 0 if pull_agents.os.geteuid() else 1):
            with self.assertRaisesRegex(ValueError, "owned by and readable for this user"):
                pull_agents.egress_key("linux", self.root)
        self.assertEqual(key.read_text(), "PRIVATE-KEY-BYTES")

    def test_colima_conf_is_checked_by_install_and_health(self):
        self.ready()
        self.configure("linux", LINUX.format(slots=1))
        self.assertEqual(self.install(), 0)
        conf = self.root / "colima.conf"
        rows = [("profile=../x\n", "bad profile"), ("container=a b\n", "bad container"),
                ("name=x\n", "unknown line"), ("profile\n", "unknown line"),
                ("profile=other\r\n", "bad profile"), ("profile=other\nprofile=bp-0jo\n", "duplicate profile"),
                ("profile=default\n", "default profile"), ("profile=missing\n", "no Colima profile missing"),
                (b"profile=\xff\n", "codec")]
        for text, error in rows:
            with self.subTest(text=text):
                conf.write_bytes(text if isinstance(text, bytes) else text.encode())
                self.launchd.calls.clear()
                self.assertEqual(self.install(), 1)
                self.assertIn(error, self.out.getvalue())
                self.assertFalse([c for c in self.launchd.calls if c[1] in ("bootout", "bootstrap")],
                                 "an invalid colima.conf leaves the engine agent and the slots as they are")
                self.assertIn(error, self.health()["pull_linux_engine"])
        conf.write_text("# the Studio's other VM\n\nprofile=other\ncontainer=dagger-engine")
        self.assertIn("does not run other/dagger-engine", self.health()["pull_linux_engine"])
        self.launchd.calls.clear()
        self.assertEqual(self.install(), 0, self.out.getvalue())
        self.assertEqual([c[-1].rsplit("/", 1)[-1].removesuffix(".plist") for c in self.launchd.calls
                          if c[1] in ("bootout", "bootstrap")], [ENGINE, ENGINE],
                         "a new Colima choice restarts the engine agent only")
        self.assertEqual(plistlib.loads((self.agents / (ENGINE + ".plist")).read_bytes())["ProgramArguments"][4:],
                         ["other", "dagger-engine"])
        self.assertEqual(self.health(), {})

    def test_linux_agent_stays_off_the_profile_the_studio_controller_still_uses(self):
        self.ready()
        self.configure("linux", LINUX.format(slots=1))
        (self.root / "colima.conf").write_text("profile=buildpool\ncontainer=dagger-engine\n")
        broken = self.work / "broken.sqlite"
        broken.write_text("not a database")
        clear = self.work / "clear.sqlite"
        self.studio('[[workers]]\nname="arm"\nprovider="aws"\nplatform="linux/arm64"\n').rename(clear)
        studio = self.studio('[[workers]]\nname="studio"\nprovider="mac"\nplatform="linux/arm64"\n'
                             '[[workers]]\nname="studio-macos"\nprovider="mac"\nplatform="darwin/arm64"\n')
        for database, worker_loaded, error in [(studio, False, "still has Linux worker studio"),
                                               (broken, False, "cannot read the Studio controller"),
                                               (clear, True, "dev.buildpool.worker (run-worker.sh) still drives")]:
            with self.subTest(database=database.name, worker_loaded=worker_loaded):
                self.launchd.loaded = {"dev.buildpool.worker"} if worker_loaded else set()
                self.assertEqual(self.install(database=database), 1)
                self.assertIn(error, self.out.getvalue())
                self.assertEqual(self.launchd.loaded, {"dev.buildpool.worker"} if worker_loaded else set())
                self.assertIn(error, self.health(database=database)["pull_linux_engine"])
        self.launchd.loaded = set()
        self.assertEqual(self.install(database=clear), 0, "an AWS linux/arm64 worker does not drive the Studio VM")
        self.assertEqual(self.launchd.loaded, {"dev.buildpool.pull-linux-1", ENGINE})
        self.assertIsNone(pull_agents.studio_linux(studio, "bp-0jo"), "other profiles do not share its engine")

    def test_a_foreign_engine_plist_holds_the_linux_agent_and_stays(self):
        self.ready()
        self.configure("linux", LINUX.format(slots=1))
        self.slot(ENGINE, [str(self.wrapper), "--agent", "linux", "engine", "../x", "c"])
        self.assertEqual(self.install(), 1)
        self.assertIn("not the Linux engine agent", self.out.getvalue())
        self.assertEqual(self.launchd.loaded, {ENGINE})
        self.assertIn("not the Linux engine agent", self.health()["pull_linux_engine"])
        (self.root / "worker.toml").unlink()
        self.assertEqual(self.install(), 1, "de-enrolled, but install did not write that plist")
        self.assertEqual(self.launchd.loaded, {ENGINE})

    def test_de_enrolling_stops_the_slots_before_the_engine_they_lease_against(self):
        self.ready()
        self.configure("linux", LINUX.format(slots=2))
        self.assertEqual(self.install(), 0, self.out.getvalue())
        self.assertEqual(self.launchd.loaded, {"dev.buildpool.pull-linux-1", "dev.buildpool.pull-linux-2", ENGINE})
        (self.root / "worker.toml").unlink()
        self.launchd.calls.clear()
        self.install()
        booted = [c[-1].rsplit("/", 1)[-1] for c in self.launchd.calls if c[1] == "bootout"]
        self.assertEqual(sorted(booted[:2]), ["dev.buildpool.pull-linux-1", "dev.buildpool.pull-linux-2"])
        self.assertEqual(booted[2:], [ENGINE])

    def test_bootout_waits_for_launchd_to_unload_the_job(self):
        self.ready()
        self.configure("linux", LINUX.format(slots=1))
        self.hand_made()
        self.launchd.delay = 30
        self.assertEqual(self.install(), 0, self.out.getvalue())
        self.assertEqual(self.loaded(), {"dev.buildpool.pull-linux-1"})
        self.assertGreaterEqual(self.launchd.now, 30)
        self.assertIn(["launchctl", "bootout", f"gui/{pull_agents.os.getuid()}/dev.buildpool.ohio"],
                      self.launchd.calls)
        (self.root / "worker.toml").unlink()
        self.assertEqual(self.install(), 0, "de-enrolled: its slot goes")
        self.assertEqual((self.launchd.loaded, list(self.agents.iterdir())), (set(), []))

    def test_bootout_gives_up_after_the_exit_timeout_and_keeps_the_plist(self):
        label = "dev.buildpool.pull-linux-1"
        for spec, waited in [(dict(ExitTimeOut=90), 105), (dict(ExitTimeOut=60), 75), (dict(ExitTimeOut=5), 75), ({}, 75),
                             (dict(ExitTimeOut="x"), 75)]:
            with self.subTest(spec=spec):
                self.launchd.now = 0
                (self.agents / (label + ".plist")).write_bytes(plistlib.dumps(dict(Label=label, **spec)))
                self.launchd.loaded.add(label)
                self.launchd.stuck.add(label)
                with self.launchd.patched(), self.assertRaisesRegex(RuntimeError, "still loaded.*kept its plist"):
                    pull_agents.bootout(self.agents, label)
                self.assertEqual(self.launchd.now, waited)
                self.assertTrue((self.agents / (label + ".plist")).exists())

    def test_a_slow_bootout_counts_against_the_wait(self):
        label = "dev.buildpool.pull-linux-1"
        self.launchd.loaded.add(label)
        self.launchd.stuck.add(label)
        call = self.launchd.__call__

        def slow(argv, **kwargs):
            if argv[1] == "bootout":
                self.launchd.sleep(50)
            return call(argv, **kwargs)

        with self.launchd.patched() as stack, self.assertRaisesRegex(RuntimeError, "still loaded"):
            stack.enter_context(patch.object(subprocess, "run", slow))
            pull_agents.stop(label, self.agents / (label + ".plist"))
        self.assertEqual(self.launchd.now, 75)

    def test_launchctl_print_is_unloaded_only_on_113(self):
        self.launchd.loaded.add("dev.buildpool.a")
        self.launchd.broken.add("dev.buildpool.b")
        with self.launchd.patched():
            self.assertTrue(pull_agents.loaded("dev.buildpool.a"))
            self.assertFalse(pull_agents.loaded("dev.buildpool.c"))
            with self.assertRaisesRegex(RuntimeError, "exit 5"):
                pull_agents.loaded("dev.buildpool.b")

    def test_hand_made_agent_loaded_without_its_plist_holds_the_linux_agent(self):
        self.ready()
        self.configure("linux", LINUX.format(slots=1))
        self.launchd.loaded.add("dev.buildpool.ohio")
        self.assertEqual(self.install(), 1)
        self.assertIn("loaded without its plist", self.out.getvalue())
        self.assertEqual(self.loaded(), {"dev.buildpool.ohio"})
        self.launchd.loaded.clear()
        self.launchd.broken.add("dev.buildpool.ohio")
        self.assertEqual(self.install(), 1, "launchctl cannot tell: hold")
        self.assertIn("launchctl print dev.buildpool.ohio failed", self.out.getvalue())
        self.assertEqual(self.loaded(), set())

    def test_macos_slot_fails_health_while_the_studio_controller_can_run_macos_jobs(self):
        self.configure("macos", MACOS.format(slots=1))
        self.slot("dev.buildpool.pull-macos-1", [str(self.wrapper), "--agent", "macos", "worker", "1"])
        busy = self.studio('[[workers]]\nname="studio-macos"\nplatform="darwin/arm64"\n')
        errors = self.health(database=busy)
        self.assertEqual(set(errors), {"pull_macos"})
        self.assertIn("studio-macos", errors["pull_macos"])
        (self.root / "macos/worker.toml").unlink()
        self.assertIn("pull_macos", self.health(database=busy), "installed but no longer enrolled")
        self.configure("macos", "workers = 5\n")
        self.assertEqual(self.health(database=busy)["pull_macos"],
                         "invalid worker.toml: configure exactly one [[workers]] table; "
                         + pull_agents.studio_macos(busy))
        self.configure("linux", LINUX.format(slots=1))
        self.slot("dev.buildpool.pull-linux-1", [str(self.wrapper), "--agent", "linux", "worker", "1"])
        self.slot(ENGINE, [str(self.wrapper), "--agent", "linux", "engine", "bp-0jo", "dagger-test"])
        (self.root / "macos/worker.toml").unlink()
        (self.agents / "dev.buildpool.pull-macos-1.plist").unlink()
        self.assertEqual(self.health(database=busy), {}, "no macOS agent: the Studio worker is fine")

    def test_worker_toml_of_the_wrong_shape_fails_install_and_health_without_crashing(self):
        self.ready()
        self.configure("linux", LINUX.format(slots=1))
        self.assertEqual(self.install(), 0)
        for text in ('workers = ["x"]\n', '[workers]\nname = "x"\n', "workers = 5\n"):
            with self.subTest(text=text):
                self.configure("linux", text)
                with self.assertRaises(ValueError):
                    pull_agents.worker("linux", self.root)
                self.assertEqual(self.install(), 1)
                self.assertEqual(self.loaded(), {"dev.buildpool.pull-linux-1"})
                errors = self.health()
                self.assertIn("invalid worker.toml", errors["pull_linux"])
                self.assertIn("pull_linux_1", errors)

    def test_health_reports_pull_agents_it_cannot_list(self):
        status = self.work / "operations"
        status.mkdir()
        with patch.object(services, "ROOT", status), patch.object(services, "DB", self.work / "none.sqlite"), \
                patch.object(services, "retired", lambda: False), \
                patch.object(services, "live", lambda: None), patch.object(services, "engine", lambda: None), \
                patch.object(services, "recent", lambda: None), \
                patch.object(pull_agents, "checks", side_effect=TypeError("boom")), \
                patch.object(subprocess, "run"), redirect_stdout(io.StringIO()):
            self.assertEqual(services.health(), 1)
        errors = services.json.loads((status / "health.json").read_text())["errors"]
        self.assertEqual(errors, {"pull_agents": "cannot list the pull agents: boom"})

    def test_a_changed_slot_restarts_once_launchd_has_unloaded_it(self):
        self.ready()
        self.configure("linux", LINUX.format(slots=1))
        self.assertEqual(self.install(), 0)
        with patch.object(pull_agents, "LAUNCHD", dict(pull_agents.LAUNCHD, ThrottleInterval=30)):
            self.assertEqual(self.install(), 0, self.out.getvalue())
        self.assertEqual(self.loaded(), {"dev.buildpool.pull-linux-1"})
        spec = plistlib.loads((self.agents / "dev.buildpool.pull-linux-1.plist").read_bytes())
        self.assertEqual(spec["ThrottleInterval"], 30)

    def restarted(self):
        """The labels the last install booted out."""
        return [c[-1].rsplit("/", 1)[-1] for c in self.launchd.calls if c[1] == "bootout"]

    def busy(self, state, name):
        """Hold a slot's lock as the worker of a running job does."""
        state.mkdir(exist_ok=True)
        file = open(state / f"{name}.lock", "w")
        self.addCleanup(file.close)
        fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return file

    def scripts(self, **changed):
        """A copy of the scripts install reads, with a line added to those in changed."""
        source = self.work / "source"
        source.mkdir(exist_ok=True)
        for name in ("pull-agent.sh", "guest-dns.sh", "pull-engine-check.sh"):
            (source / name).write_bytes((HERE / name).read_bytes() + changed.get(name[:5], "").encode())
        return patch(f"{__name__}.HERE", source)

    def test_a_new_wrapper_restarts_idle_slots_and_leaves_a_busy_one_with_its_job(self):
        self.ready()
        self.configure("macos", MACOS.format(slots=2))
        self.assertEqual(self.install(), 0)
        job = self.busy(self.root / "macos/state", "studio-macos-1")
        self.launchd.calls.clear()
        with self.scripts(**{"pull-": "# new"}):
            self.assertEqual(self.install(), 1)
            self.assertEqual(self.restarted(), ["dev.buildpool.pull-macos-2"])
            self.assertIn("pull-macos-1: error, left as it is: not restarted: slot 1 is busy after 300s",
                          self.out.getvalue())
            self.assertGreaterEqual(self.launchd.now, 300)
            self.assertLess(self.launchd.now, 310)
            self.launchd.calls.clear()
            job.close()
            self.assertEqual(self.install(), 0, "the next install restarts the slot it could not")
            self.assertEqual(self.restarted(), ["dev.buildpool.pull-macos-1"])
            self.launchd.calls.clear()
            self.assertEqual(self.install(), 0)
            self.assertEqual(self.restarted(), [])

    def test_a_slot_restarts_as_soon_as_its_job_ends_and_stays_locked_meanwhile(self):
        self.ready()
        self.configure("macos", MACOS.format(slots=1))
        self.assertEqual(self.install(), 0)
        state = self.root / "macos/state"
        # The job was leased before the worker was renamed in worker.toml.
        job = self.busy(state, "old-name-1")
        seen = []
        sleep, call = self.launchd.sleep, self.launchd.__call__

        def finish(seconds):
            sleep(seconds)
            if self.launchd.now >= 20:
                job.close()

        def run(argv, **kwargs):
            if argv[1] in ("bootout", "bootstrap"):
                seen.append((argv[1], slot_locks.take(state, "studio-macos", 1)))
            return call(argv, **kwargs)

        start = self.launchd.now
        with patch.object(self.launchd, "sleep", finish), self.scripts(**{"pull-": "# new"}):
            patched = self.launchd.patched

            def patches():
                stack = patched()
                stack.enter_context(patch.object(subprocess, "run", run))
                return stack

            with patch.object(self.launchd, "patched", patches):
                self.assertEqual(self.install(), 0, self.out.getvalue())
        self.assertEqual(seen, [("bootout", None), ("bootstrap", None)], "nothing can lease during the restart")
        self.assertLess(self.launchd.now - start, 40)
        self.assertIn("Waiting for pull-macos-1", self.out.getvalue())
        with slot_locks.hold(state, "studio-macos", [1]):
            pass  # install released the slot

    def test_new_guest_scripts_restart_the_engine_only_when_no_linux_slot_is_busy(self):
        self.ready()
        self.configure("linux", LINUX.format(slots=2))
        self.assertEqual(self.install(), 0)
        job = self.busy(self.root / "state", "studio-2")
        self.launchd.calls.clear()
        with self.scripts(**{"guest": "# new"}):
            self.assertEqual(self.install(), 1)
            self.assertEqual(self.restarted(), [], "the engine serves a running job; the slots read no guest script")
            self.assertIn("pull-linux-engine: error, left as it is: not restarted: slot 2 is busy", self.out.getvalue())
            job.close()
            self.assertEqual(self.install(), 0)
            self.assertEqual(self.restarted(), [ENGINE])

    def test_retire_never_touches_a_pull_linux_plist_it_did_not_write(self):
        self.ready()
        self.configure("linux", LINUX.format(slots=1))
        self.hand_made()
        self.slot("dev.buildpool.pull-linux-1", ["/usr/bin/other", "worker"])
        self.assertEqual(self.install(), 1)
        self.assertEqual(self.loaded(), {"dev.buildpool.ohio", "dev.buildpool.pull-linux-1"})
        self.assertFalse([c for c in self.launchd.calls if c[1] == "bootout"
                          or c[1] == "bootstrap" and Path(c[-1]).stem != ENGINE])
        spec = plistlib.loads((self.agents / "dev.buildpool.pull-linux-1.plist").read_bytes())
        self.assertEqual(spec["ProgramArguments"], ["/usr/bin/other", "worker"])
        self.configure("macos", MACOS.format(slots=1))
        self.slot("dev.buildpool.pull-macos-1", [str(self.wrapper), "--agent", "macos", "worker", "x"])
        self.launchd.calls.clear()
        self.assertEqual(self.install(), 1, "a wanted slot with a plist install did not write")
        self.assertFalse([c for c in self.launchd.calls if c[1] in ("bootout", "bootstrap")])
        self.assertIn("dev.buildpool.pull-macos-1", self.launchd.loaded)

    def test_retire_reports_what_went_wrong_and_where_the_hand_made_agent_is(self):
        self.ready()
        self.configure("linux", LINUX.format(slots=1))
        self.hand_made()
        self.launchd.refuse.add("dev.buildpool.pull-linux-1")
        self.launchd.hang.add("dev.buildpool.ohio")
        self.assertEqual(self.install(), 1)
        self.assertIn("restoring dev.buildpool.ohio failed too", self.out.getvalue())
        self.assertTrue((self.agents / "dev.buildpool.ohio.plist").exists())
        self.launchd.refuse.clear()
        self.launchd.hang.clear()
        self.launchd.loaded.add("dev.buildpool.ohio")
        (self.root / "worker.log").write_text("log")
        (self.backup / "worker.log").mkdir()
        self.assertEqual(self.install(), 1)
        self.assertIn("pull-linux-1 started, but moving worker.log", self.out.getvalue())
        self.assertEqual(self.loaded(), {"dev.buildpool.pull-linux-1"})
        self.launchd.loaded = {"dev.buildpool.ohio"}
        (self.agents / "dev.buildpool.pull-linux-1.plist").unlink()
        self.hand_made()
        (self.root / "worker.log").unlink()
        (self.backup / "dev.buildpool.ohio.plist").unlink()
        self.backup.chmod(0o500)
        self.addCleanup(self.backup.chmod, 0o700)
        self.assertEqual(self.install(), 1)
        self.assertIn("cannot back up dev.buildpool.ohio.plist", self.out.getvalue())
        self.assertEqual(self.loaded(), {"dev.buildpool.ohio"})
