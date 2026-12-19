from pathlib import Path
import plistlib
import sqlite3
import shutil
import subprocess
import tempfile
import time
import unittest
from contextlib import ExitStack, closing, redirect_stdout
import io
from unittest.mock import patch

import pull_agents
import services

HERE = Path(__file__).resolve().parent
LINUX = '[[workers]]\nname="studio"\nprovider="mac"\nplatform="linux/arm64"\nslots={slots}\nengine="unix:///x.sock"\n'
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
                lambda task, args, extra: services.agent(task, args, extra=extra, restart=False),
                self.agents, database or self.work / "retired.sqlite", HERE, items)

    def health(self, probe=lambda _: None, database=None):
        """The failing pull-agent checks and their errors."""
        errors = {}
        database = database or self.work / "retired.sqlite"
        with patch.object(pull_agents, "WRAPPER", self.wrapper):
            for name, check in pull_agents.checks(self.agents, probe, database, self.root,
                                                  self.launchd.running).items():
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
        errors = self.health(database=broken)
        self.assertEqual(set(errors), {"pull_macos"})
        self.assertIn("cannot read the Studio controller configuration", errors["pull_macos"])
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

    def test_linux_agent_runs_three_slots_each_checked_for_health(self):
        self.ready()
        self.configure("linux", LINUX.format(slots=3))
        self.assertEqual(self.install(), 0)
        for slot in (1, 2, 3):
            self.assertIn(f"dev.buildpool.pull-linux-{slot}", self.launchd.loaded)
        self.assertEqual(self.health(), {})
        self.configure("linux", LINUX.format(slots=2))
        self.assertEqual(self.install(), 0)
        self.assertNotIn("dev.buildpool.pull-linux-3", self.launchd.loaded)
        self.configure("linux", LINUX.format(slots=4))
        self.assertEqual(self.install(), 1)
        self.assertIn("1 to 3 slots", self.out.getvalue())
        self.configure("linux", LINUX.format(slots=3))
        self.assertEqual(self.install(), 0)
        self.launchd.loaded.discard("dev.buildpool.pull-linux-2")
        probed = []
        self.assertEqual(set(self.health(probed.append)), {"pull_linux_2"})
        self.assertEqual(probed, [self.root / "engine.sock"] * 2)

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
                (f'[egress]\nsigning_key="{self.work}/none.pem"\n', "not readable"),
                (f'[egress]\nsigning_key="{loose}"\n', "mode 0600"),
                (f'[egress]\nsigning_key="{link}"\n', "mode 0600"),
                (f'[egress]\nsigning_key="{self.work}"\n', "mode 0600"),
                ("[egress]\nproxy='x'\n", "absolute"), ("[[egress]]\nsigning_key='/x'\n", "absolute")]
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
        self.assertEqual(key.read_text(), "PRIVATE-KEY-BYTES")

    def test_wrapper_validates_the_linux_colima_choice_before_touching_colima(self):
        home = self.work / "home"
        root = home / ".local/state/buildpool-ohio"
        root.mkdir(parents=True)
        (root / "controller-url").write_text("https://controller.example.ts.net")
        stub = root / "buildpool"
        stub.write_text("#!/bin/bash\n")
        stub.chmod(0o755)
        keychains = home / "Library/Keychains"
        keychains.mkdir(parents=True)
        for text, code, message in [("profile=../x\n", 2, "bad value"), ("container=a b\n", 2, "bad value"),
                                    ("name=x\n", 2, "unknown line"),
                                    ("# a comment\n\nprofile=zz-no-such-profile\ncontainer=dagger-engine", 1, "")]:
            with self.subTest(text=text):
                (root / "colima.conf").write_text(text)
                result = subprocess.run(["/bin/bash", HERE / "pull-agent.sh", "worker", "2"], capture_output=True,
                                        text=True, env={"HOME": str(home), "PATH": "/usr/bin:/bin"})
                self.assertEqual(result.returncode, code, result.stderr)
                self.assertIn(message, result.stderr)

    def test_wrapper_rejects_bad_arguments_before_reading_credentials(self):
        root = self.work / "home/.local/state/buildpool-ohio"
        root.mkdir(parents=True)
        rows = [(["run", "--", "true"], False), (["--agent", "other", "run"], True),
                (["run", "--server=x", "--", "true"], True), (["worker", "0"], True),
                (["--agent", "aws", "worker", "1", "2"], True), (["status"], True),
                (["logs", "--state-dir=x", "7"], True), (["watch", "--server", "x", "7"], True),
                (["cancel", "--server=x", "7"], True), (["cancel", "--state-dir=x", "7"], True)]
        for argv, url in rows:
            with self.subTest(argv=argv):
                if url:
                    (root / "controller-url").write_text("https://controller.example.ts.net")
                result = subprocess.run(["/bin/bash", HERE / "pull-agent.sh", *argv], capture_output=True,
                                        env={"HOME": str(self.work / "home"), "PATH": "/usr/bin:/bin"})
                self.assertEqual(result.returncode, 2 if url else 1, result.stderr)

    @staticmethod
    def search_list():
        out = subprocess.run(["/usr/bin/security", "list-keychains", "-d", "user"],
                             capture_output=True, text=True, check=True).stdout
        return [line.strip().strip('"') for line in out.splitlines() if line.strip()]

    @classmethod
    def forget_keychain(cls, keychain):
        """Drop only this keychain from the current search list, never restoring a stale snapshot."""
        own = {str(keychain), str(keychain.resolve())}
        kept = [path for path in cls.search_list() if path not in own and str(Path(path).resolve()) not in own]
        subprocess.run(["/usr/bin/security", "list-keychains", "-d", "user", "-s", *kept],
                       capture_output=True, check=True)
        return own

    def cleanup_keychain(self, keychain):
        own = self.forget_keychain(keychain)
        subprocess.run(["/usr/bin/security", "delete-keychain", str(keychain)], capture_output=True)
        self.assertFalse(own & set(self.search_list()))

    def test_wrapper_runs_job_commands_with_the_fixed_agent_configuration(self):
        home = self.work / "home"
        root = home / ".local/state/buildpool-ohio"
        keychains = home / "Library/Keychains"
        keychains.mkdir(parents=True)
        root.mkdir(parents=True)
        (root / "controller-url").write_text("https://controller.example.ts.net")
        stub = root / "buildpool"
        stub.write_text('#!/bin/bash\nprintf "%s\\n" "$@" "token=$BUILDPOOL_SUBMIT_TOKEN" '
                        '"server=${BUILDPOOL_SERVER-unset}" >"$STUB_OUT"\n')
        stub.chmod(0o755)
        keychain = keychains / "login.keychain-db"
        self.addCleanup(self.cleanup_keychain, keychain)
        user = subprocess.run(["/usr/bin/id", "-un"], capture_output=True, text=True, check=True).stdout.strip()
        for command in (["create-keychain", "-p", "x", str(keychain)],
                        ["add-generic-password", "-s", "dev.buildpool.ohio.macos.submit", "-a", user, "-w",
                         "submit-secret", str(keychain)]):
            subprocess.run(["/usr/bin/security", *command], check=True, capture_output=True)
            if command[0] == "create-keychain":
                # The wrapper passes the keychain path explicitly, so it never needs the search list.
                self.forget_keychain(keychain)
        out = self.work / "argv"
        env = {"HOME": str(home), "PATH": "/usr/bin:/bin", "STUB_OUT": str(out), "BUILDPOOL_SERVER": "https://other"}
        fixed = ["--server", "https://controller.example.ts.net", "--config", str(root / "macos/worker.toml"),
                 "--state-dir", str(root / "macos/state"), "--dagger",
                 str(home / "Library/Application Support/Buildpool/bin/dagger")]
        tail = ["token=submit-secret", "server=unset"]
        rows = [(["logs", "--follow", "7"], ["logs", "--pull", "--follow", "7"]),
                (["watch", "7"], ["jobs", "watch", "--pull", "7"]),
                (["cancel", "7"], ["jobs", "cancel", "--pull", "7"]),
                (["run", "--", "make", "--config=x"], ["run", "--pull", "--", "make", "--config=x"])]
        for argv, expected in rows:
            with self.subTest(argv=argv):
                out.unlink(missing_ok=True)
                result = subprocess.run(["/bin/bash", HERE / "pull-agent.sh", "--agent", "macos", *argv],
                                        capture_output=True, env=env)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(out.read_text().splitlines(), [*fixed, *expected, *tail])
        subprocess.run(["/usr/bin/security", "add-generic-password", "-s", "dev.buildpool.ohio.aws.submit", "-a", user,
                        "-w", "aws-secret", str(keychain)], check=True, capture_output=True)
        out.unlink(missing_ok=True)
        result = subprocess.run(["/bin/bash", HERE / "pull-agent.sh", "--agent", "aws", "logs", "7"],
                                capture_output=True, env=env)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(out.read_text().splitlines(), [*fixed[:3], str(root / "aws/worker.toml"), "--state-dir",
                                                       str(root / "aws/state"), *fixed[6:], "logs", "--pull", "7",
                                                       "token=aws-secret", "server=unset"])
        # Usage and Keychain failures: no Keychain item exists under this HOME, so any read would fail.
        bare = self.work / "bare"
        (bare / ".local/state/buildpool-ohio").mkdir(parents=True)
        (bare / ".local/state/buildpool-ohio/controller-url").write_text("https://controller.example.ts.net")
        shutil.copy(stub, bare / ".local/state/buildpool-ohio/buildpool")
        bare_env = dict(env, HOME=str(bare))
        usage = [(["logs", "-h"], ["logs", "--pull", "-h"]), (["watch", "--help"], ["jobs", "watch", "--pull", "--help"]),
                 (["logs"], ["logs", "--pull"]), (["cancel"], ["jobs", "cancel", "--pull"])]
        for argv, expected in usage:
            with self.subTest(argv=argv):
                out.unlink(missing_ok=True)
                result = subprocess.run(["/bin/bash", HERE / "pull-agent.sh", "--agent", "macos", *argv],
                                        capture_output=True, env=bare_env)
                self.assertEqual(result.returncode, 0, result.stderr)
                lines = out.read_text().splitlines()
                self.assertEqual(lines[-len(expected) - 2:], [*expected, "token=", "server=unset"])
        for argv in (["logs", "7"], ["run", "--", "true"]):
            with self.subTest(argv=argv):
                out.unlink(missing_ok=True)
                result = subprocess.run(["/bin/bash", HERE / "pull-agent.sh", "--agent", "macos", *argv],
                                        capture_output=True, env=bare_env)
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse(out.exists(), "a Keychain failure must not exec the CLI")
        for command in ("logs", "watch", "cancel"):
            for option in (["--server", "x"], ["--server=x"], ["--config=x"], ["--state-dir", "x"], ["--state-dir=x"],
                           ["--dagger=x"], ["--", "--server"]):
                with self.subTest(command=command, option=option):
                    out.unlink(missing_ok=True)
                    result = subprocess.run(["/bin/bash", HERE / "pull-agent.sh", "--agent", "macos", command,
                                             *option, "7"], capture_output=True, env=env)
                    self.assertEqual(result.returncode, 2, result.stderr)
                    self.assertFalse(out.exists())

    def test_bootout_waits_for_launchd_to_unload_the_job(self):
        self.ready()
        self.configure("linux", LINUX.format(slots=1))
        self.hand_made()
        self.launchd.delay = 30
        self.assertEqual(self.install(), 0, self.out.getvalue())
        self.assertEqual(self.launchd.loaded, {"dev.buildpool.pull-linux-1"})
        self.assertGreaterEqual(self.launchd.now, 30)
        self.assertIn(["launchctl", "bootout", f"gui/{pull_agents.os.getuid()}/dev.buildpool.ohio"],
                      self.launchd.calls)
        (self.root / "worker.toml").unlink()
        self.assertEqual(self.install(), 0, "de-enrolled: its slot goes")
        self.assertEqual((self.launchd.loaded, list(self.agents.iterdir())), (set(), []))

    def test_bootout_gives_up_after_the_exit_timeout_and_keeps_the_plist(self):
        label = "dev.buildpool.pull-linux-1"
        for spec, waited in [(dict(ExitTimeOut=60), 75), ({}, 35), (dict(ExitTimeOut="x"), 35)]:
            with self.subTest(spec=spec):
                self.launchd.now = 0
                (self.agents / (label + ".plist")).write_bytes(plistlib.dumps(dict(Label=label, **spec)))
                self.launchd.loaded.add(label)
                self.launchd.stuck.add(label)
                with self.launchd.patched(), self.assertRaisesRegex(RuntimeError, "still loaded.*kept its plist"):
                    pull_agents.bootout(self.agents, label)
                self.assertEqual(self.launchd.now, waited)
                self.assertTrue((self.agents / (label + ".plist")).exists())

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
        self.assertEqual(self.launchd.loaded, {"dev.buildpool.ohio"})
        self.launchd.loaded.clear()
        self.launchd.broken.add("dev.buildpool.ohio")
        self.assertEqual(self.install(), 1, "launchctl cannot tell: hold")
        self.assertIn("launchctl print dev.buildpool.ohio failed", self.out.getvalue())
        self.assertEqual(self.launchd.loaded, set())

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
                self.assertEqual(self.launchd.loaded, {"dev.buildpool.pull-linux-1"})
                errors = self.health()
                self.assertIn("invalid worker.toml", errors["pull_linux"])
                self.assertIn("pull_linux_1", errors)

    def test_health_reports_pull_agents_it_cannot_list(self):
        status = self.work / "operations"
        status.mkdir()
        with patch.object(services, "ROOT", status), patch.object(services, "DB", self.work / "none.sqlite"), \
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
        self.assertEqual(self.launchd.loaded, {"dev.buildpool.pull-linux-1"})
        spec = plistlib.loads((self.agents / "dev.buildpool.pull-linux-1.plist").read_bytes())
        self.assertEqual(spec["ThrottleInterval"], 30)

    def test_retire_never_touches_a_pull_linux_plist_it_did_not_write(self):
        self.ready()
        self.configure("linux", LINUX.format(slots=1))
        self.hand_made()
        self.slot("dev.buildpool.pull-linux-1", ["/usr/bin/other", "worker"])
        self.assertEqual(self.install(), 1)
        self.assertEqual(self.launchd.loaded, {"dev.buildpool.ohio", "dev.buildpool.pull-linux-1"})
        self.assertFalse([c for c in self.launchd.calls if c[1] in ("bootout", "bootstrap")])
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
        self.assertEqual(self.launchd.loaded, {"dev.buildpool.pull-linux-1"})
        self.launchd.loaded = {"dev.buildpool.ohio"}
        (self.agents / "dev.buildpool.pull-linux-1.plist").unlink()
        self.hand_made()
        (self.root / "worker.log").unlink()
        (self.backup / "dev.buildpool.ohio.plist").unlink()
        self.backup.chmod(0o500)
        self.addCleanup(self.backup.chmod, 0o700)
        self.assertEqual(self.install(), 1)
        self.assertIn("cannot back up dev.buildpool.ohio.plist", self.out.getvalue())
        self.assertEqual(self.launchd.loaded, {"dev.buildpool.ohio"})
