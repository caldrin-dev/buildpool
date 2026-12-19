from pathlib import Path
import plistlib
import sqlite3
import subprocess
import tempfile
import unittest
from contextlib import closing
from unittest.mock import patch

import pull_agents
import services

HERE = Path(__file__).resolve().parent
LINUX = '[[workers]]\nname="studio"\nprovider="mac"\nplatform="linux/arm64"\nslots={slots}\nengine="unix:///x.sock"\n'
MACOS = '[[workers]]\nname="studio-macos"\nprovider="mac"\nplatform="darwin/arm64"\nslots=2\nengine="tart://buildpool-golden-gate"\n'
AWS = '[[workers]]\nname="studio-aws"\nprovider="{provider}"\nplatform="linux/amd64"\nslots=1\nengine="tailscale://t.ts.net:7400"\n'


class PullAgents(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.work = Path(work.name)
        self.root = self.work / "ohio"
        self.agents = self.work / "LaunchAgents"
        for path in (self.root / "macos", self.root / "aws", self.agents):
            path.mkdir(parents=True)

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

    def test_plan_runs_only_enrolled_valid_agents(self):
        clear = self.work / "clear.sqlite"
        self.studio('[[workers]]\nname="studio"\nplatform="linux/arm64"\n').rename(clear)
        busy = self.studio('[[workers]]\nname="studio-macos"\nplatform="darwin/arm64"\n')
        self.configure("macos", MACOS)
        rows = [
            # (linux slots, aws provider, Keychain items present, Studio database, expected runs, skipped agents)
            (1, "aws", {"linux", "macos", "aws"}, clear,
             [("linux", 1), ("macos", 1), ("macos", 2), ("aws", 1)], set()),
            (1, "aws", {"linux", "macos"}, clear, [("linux", 1), ("macos", 1), ("macos", 2)], {"aws"}),
            (1, "aws", {"linux", "macos", "aws"}, busy, [("linux", 1), ("aws", 1)], {"macos"}),
            (2, "mac", {"linux", "macos", "aws"}, self.work / "retired.sqlite",
             [("macos", 1), ("macos", 2)], {"linux", "aws"}),
        ]
        for slots, provider, items, database, runs, skipped in rows:
            with self.subTest(slots=slots, provider=provider, items=items, database=database.name):
                self.configure("linux", LINUX.format(slots=slots))
                self.configure("aws", AWS.format(provider=provider))
                services_held = {pull_agents.PROFILES[n][1] + ".worker" for n in items}
                got, left_out = pull_agents.plan(database, self.root, services_held.__contains__)
                self.assertEqual(got, runs)
                self.assertEqual(set(left_out), skipped)
        (self.root / "aws/worker.toml").unlink()
        self.assertIn("aws", pull_agents.plan(clear, self.root, lambda _: True)[1])

    def test_macos_agent_waits_for_the_studio_controller_to_drop_its_macos_worker(self):
        self.assertIsNone(pull_agents.studio_macos(self.work / "missing.sqlite"))
        self.assertIsNone(pull_agents.studio_macos(self.studio('[[workers]]\nname="a"\nplatform="linux/arm64"\n')))
        reason = pull_agents.studio_macos(self.studio('[[workers]]\nname="studio-macos"\nplatform="darwin/arm64"\n'))
        self.assertIn("studio-macos", reason)
        broken = self.work / "broken.sqlite"
        broken.write_text("not a database")
        self.assertIsNotNone(pull_agents.studio_macos(broken))

    def test_install_replaces_the_hand_made_agent_and_keeps_unchanged_slots_running(self):
        wrapper = self.work / "bin/buildpool-ohio"
        calls = []

        def run(argv, **_):
            calls.append([str(a) for a in argv])
            return subprocess.CompletedProcess(argv, 0, b"", b"")

        def write(name, args):
            (self.agents / (name + ".plist")).write_bytes(plistlib.dumps(dict(Label=name, ProgramArguments=args)))

        self.configure("linux", LINUX.format(slots=1))
        with patch.object(pull_agents, "ROOT", self.root), patch.object(pull_agents, "WRAPPER", wrapper), \
                patch.object(services, "AGENTS", self.agents), patch.object(services, "LOG", self.work / "logs"), \
                patch.object(subprocess, "run", run):
            def install():
                pull_agents.install(lambda task, args, extra: services.agent(task, args, extra=extra, restart=False),
                                    self.agents, self.work / "retired.sqlite", HERE)
            install()
            self.assertFalse(wrapper.exists(), "no agent binary: nothing installed")
            (self.root / "buildpool").write_text("binary")
            wrapper.parent.mkdir()
            wrapper.write_text("hand-made")
            write("dev.buildpool.ohio", [str(wrapper), "worker"])
            write("dev.buildpool.ohio.ci", ["/usr/bin/python3", "vm_worker.py"])
            write("dev.buildpool.pull-macos-2", [str(wrapper), "--agent", "macos", "worker", "2"])
            install()
            self.assertEqual((self.root / "controller-url").read_text(), pull_agents.CONTROLLER)
            self.assertEqual((self.root / "buildpool-ohio.pre-bp-0jo.13").read_text(), "hand-made")
            self.assertEqual(wrapper.read_bytes(), (HERE / "pull-agent.sh").read_bytes())
            self.assertEqual(wrapper.stat().st_mode & 0o777, 0o700)
            self.assertEqual(sorted(p.name for p in self.agents.iterdir()),
                             ["dev.buildpool.ohio.ci.plist", "dev.buildpool.pull-linux-1.plist"])
            spec = plistlib.loads((self.agents / "dev.buildpool.pull-linux-1.plist").read_bytes())
            self.assertEqual(spec["ProgramArguments"], [str(wrapper), "--agent", "linux", "worker", "1"])
            self.assertEqual((spec["KeepAlive"], spec["ExitTimeOut"]), (True, 60))
            booted_out = [c[-1].rsplit("/", 1)[-1] for c in calls if c[:2] == ["launchctl", "bootout"]]
            self.assertEqual(sorted(booted_out), ["dev.buildpool.ohio", "dev.buildpool.pull-macos-2"])
            calls.clear()
            install()
            self.assertFalse([c for c in calls if c[:2] in (["launchctl", "bootout"], ["launchctl", "bootstrap"])])
            self.assertEqual((self.root / "buildpool-ohio.pre-bp-0jo.13").read_text(), "hand-made")

    def test_health_fails_a_stopped_or_quarantined_slot(self):
        self.configure("macos", MACOS)

        def stopped(label):
            raise RuntimeError(label)

        with self.assertRaises(RuntimeError):
            pull_agents.check("macos", 1, "dev.buildpool.pull-macos-1", self.root, stopped)
        pull_agents.check("macos", 1, "dev.buildpool.pull-macos-1", self.root, lambda _: None)
        (self.root / "macos/state").mkdir()
        (self.root / "macos/state/studio-macos.2.unclean").touch()
        pull_agents.check("macos", 1, "dev.buildpool.pull-macos-1", self.root, lambda _: None)
        with self.assertRaisesRegex(RuntimeError, "quarantined"):
            pull_agents.check("macos", 2, "dev.buildpool.pull-macos-2", self.root, lambda _: None)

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
