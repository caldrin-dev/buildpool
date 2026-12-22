"""Health, console and backup without a Studio controller, and the egress key check.

Everything runs in a temporary directory with a fake launchctl, ssh and openssl."""
import hashlib
import io
import json
import plistlib
import sqlite3
import subprocess
import tempfile
import unittest
from contextlib import closing, redirect_stdout
from pathlib import Path
from unittest.mock import patch

import egress_trust
import pull_agents
import services
from test_pull_agents import LINUX, Launchd

CONTROLLER = "dev.buildpool.controller"


class Case(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name)
        self.assertFalse(self.root.is_relative_to(Path.home()), "a test must never install into the real home")
        self.agents, self.backups = self.root / "agents", self.root / "backups"
        self.launchd = Launchd()
        self.agents.mkdir()
        self.backups.mkdir()
        (self.backups / "controller-20261201-000000.sqlite").write_text("the last snapshot")

    def run_in(self, action):
        """action's result and output, with every path and launchctl replaced."""
        out = io.StringIO()
        paths = {"BASE": self.root, "ROOT": self.root / "operations", "AGENTS": self.agents, "LOG": self.root / "logs",
                 "BACKUPS": self.backups, "DB": self.root / "controller.sqlite"}
        with patch.multiple(services, **paths), \
                patch.multiple(pull_agents, ROOT=self.root / "ohio", WRAPPER=self.root / "bin/buildpool-ohio"), \
                self.launchd.patched(), redirect_stdout(out):
            return action(), out.getvalue()

    def plist(self, label):
        (self.agents / (label + ".plist")).write_bytes(plistlib.dumps({"Label": label, "ProgramArguments": ["x"]}))


class Retired(Case):
    def health(self, **probes):
        """The health exit code and report; every probe fails unless given."""
        def down(*_):
            raise RuntimeError("down")
        (self.root / "operations").mkdir(exist_ok=True)
        probes = {"live": down, "engine": down, "recent": down, **probes}
        with patch.multiple(services, **probes), patch.object(pull_agents, "checks", lambda *_: {}):
            code, _ = self.run_in(services.health)
        return code, json.loads((self.root / "operations/health.json").read_text())

    def test_health_passes_without_a_controller_and_fails_with_a_stopped_one(self):
        code, report = self.health()
        self.assertEqual((code, report["checks"], report["errors"]), (0, {}, {}))
        self.assertEqual(report["controller"], "retired")
        self.plist(CONTROLLER)
        code, report = self.health()
        self.assertEqual((code, set(report["errors"])), (1, {"controller_and_console", "linux_engine", "backup"}),
                         "its plist is there, so it is down and not retired")
        self.assertEqual(report["controller"], "installed")

    def test_a_controller_launchd_still_runs_or_cannot_report_is_not_retired(self):
        self.launchd.loaded.add(CONTROLLER)
        self.assertEqual(self.health()[0], 1)
        self.launchd.loaded.clear()
        self.launchd.broken.add(CONTROLLER)
        self.assertEqual(self.health()[0], 1)

    def test_the_linux_worker_is_checked_for_as_long_as_it_is_installed(self):
        self.plist("dev.buildpool.worker")
        code, report = self.health()
        self.assertEqual((code, set(report["errors"])), (1, {"linux_engine"}))

    def test_install_removes_console_and_backup_and_brings_them_back(self):
        self.plist(CONTROLLER)
        both = {"dev.buildpool.console", "dev.buildpool.backup"}
        self.assertEqual(self.run_in(services.install)[0], 0)
        self.assertEqual(self.launchd.loaded, {*both, "dev.buildpool.health"})
        (self.agents / (CONTROLLER + ".plist")).unlink()
        code, out = self.run_in(services.install)
        self.assertEqual(code, 0, out)
        self.assertEqual(self.launchd.loaded, {"dev.buildpool.health"})
        self.assertEqual([p.name for p in self.agents.iterdir()], ["dev.buildpool.health.plist"])
        self.assertIn("No Studio controller is installed", out)
        self.assertEqual(self.run_in(services.install)[0], 0, "nothing left to remove")
        self.plist(CONTROLLER)
        self.assertEqual(self.run_in(services.install)[0], 0)
        self.assertEqual(self.launchd.loaded, {*both, "dev.buildpool.health"})

    def studio_workers(self):
        """A controller database that still lists a macOS worker, and an enrolled macOS agent."""
        with closing(sqlite3.connect(self.root / "controller.sqlite")) as db:
            db.execute("create table config(toml text)")
            db.execute("insert into config values(?)", ('[[workers]]\nname="studio-macos"\nplatform="darwin/arm64"\n',))
            db.commit()
        (self.root / "ohio/macos").mkdir(parents=True)
        (self.root / "ohio/macos/worker.toml").write_text(
            '[[workers]]\nname="studio-macos"\nprovider="mac"\nplatform="darwin/arm64"\nslots=1\n')

    def test_the_database_of_a_retired_controller_holds_no_pull_agent(self):
        self.studio_workers()
        seen = []

        def install(_agent, _agents, database, _source):
            seen.append(pull_agents.studio_macos(database))
            return 0

        real = pull_agents.checks

        def checks(agents, probe, database):
            # checks() binds its root when it is defined, so patching ROOT does not reach it.
            return real(agents, probe, database, self.root / "ohio", self.launchd.running)

        def failing():
            with patch.object(services, "live", lambda: None), patch.object(services, "engine", lambda: None), \
                    patch.object(services, "recent", lambda: None), patch.object(pull_agents, "checks", checks):
                self.run_in(services.health)
            return json.loads((self.root / "operations/health.json").read_text())["errors"].get("pull_macos", "")

        (self.root / "operations").mkdir()
        with patch.object(pull_agents, "install", install):
            for installed in (True, False):
                with self.subTest(installed=installed):
                    if installed:
                        self.plist(CONTROLLER)
                    else:
                        (self.agents / (CONTROLLER + ".plist")).unlink()
                    self.run_in(services.install)
                    check = self.assertIn if installed else self.assertNotIn
                    check("still has macOS worker", failing())
                    check("still has macOS worker", seen[-1] or "")

    def test_install_leaves_the_script_of_a_retired_controller(self):
        script = self.root / "run-controller.sh"
        script.write_text("serve")
        code, out = self.run_in(services.install)
        self.assertEqual((code, script.read_text()), (0, "serve"), out)
        self.assertFalse((self.root / "workspace-root").exists())

    def test_install_reports_a_console_it_cannot_remove(self):
        self.plist("dev.buildpool.console")
        self.launchd.loaded.add("dev.buildpool.console")
        self.launchd.stuck.add("dev.buildpool.console")
        code, out = self.run_in(services.install)
        self.assertEqual(code, 1)
        self.assertIn("dev.buildpool.console: error", out)
        self.assertIn("dev.buildpool.health", self.launchd.loaded)

    def test_backup_keeps_the_last_snapshots_of_a_retired_controller(self):
        before = sorted(self.backups.iterdir())
        code, out = self.run_in(services.scheduled_backup)
        self.assertEqual((code, sorted(self.backups.iterdir())), (0, before))
        self.assertIn("No Studio controller is installed", out)
        self.plist(CONTROLLER)
        with self.assertRaises(services.sqlite3.Error):
            self.run_in(services.scheduled_backup)


class EgressTrust(Case):
    def setUp(self):
        super().setUp()
        self.key = self.root / "egress.pem"
        self.key.write_text("PRIVATE-KEY-BYTES")
        self.key.chmod(0o600)
        self.calls = []
        self.answer = hashlib.sha256(b"public der").hexdigest() + "\n"
        self.codes = {"openssl": 0, "ssh": 0}

    def tool(self, argv, **_):
        self.calls.append(argv)
        name = Path(argv[0]).name
        out = b"public der" if name == "openssl" else self.answer
        return subprocess.CompletedProcess(argv, self.codes[name], out, "PRIVATE-KEY-BYTES")

    def check(self, proxy=None):
        egress_trust.check(str(self.key), proxy, "other", self.root, self.tool)

    def test_the_same_key_passes_and_only_public_data_leaves_this_mac(self):
        self.check()
        self.assertEqual([Path(c[0]).name for c in self.calls], ["openssl", "ssh"])
        ssh = self.calls[1]
        self.assertEqual(ssh[2], str(self.root / "_lima/colima-other/ssh.config"))
        self.assertIn("http://10.87.0.1:3128/attest", ssh[-1])
        self.assertNotIn(str(self.key), " ".join(ssh))
        self.check("http://10.0.2.2:99/")
        self.assertTrue(self.calls[-1][-1].endswith("http://10.0.2.2:99/attest"))
        self.check("http://h;reboot")
        self.assertTrue(self.calls[-1][-1].endswith("'http://h;reboot/attest'"), "quoted for the guest's shell")

    def test_another_key_or_no_answer_fails_without_the_private_key_in_the_error(self):
        good = self.answer
        for answer, codes, error in [("0" * 64, {}, "trusts public key 000000000000"),
                                     ("<html>", {}, "does not answer /attest"),
                                     ("", {}, "does not answer /attest"),
                                     (good, {"ssh": 255}, "exit 255"),
                                     (good, {"openssl": 1}, "cannot derive a public key")]:
            with self.subTest(answer=answer, codes=codes):
                self.answer, self.codes = answer, {"openssl": 0, "ssh": 0, **codes}
                with self.assertRaisesRegex(RuntimeError, error) as caught:
                    self.check()
                self.assertNotIn("PRIVATE-KEY-BYTES", str(caught.exception))

        def hangs(argv, **_):
            raise subprocess.TimeoutExpired(argv, 10)

        with self.assertRaisesRegex(RuntimeError, "TimeoutExpired"):
            egress_trust.check(str(self.key), None, "other", self.root, hangs)

    @unittest.skipUnless(Path(egress_trust.OPENSSL).exists(), "needs Homebrew's openssl")
    def test_a_real_key_gives_the_fingerprint_of_its_public_half(self):
        self.key.unlink()
        subprocess.run([egress_trust.OPENSSL, "genpkey", "-algorithm", "ed25519", "-out", str(self.key)], check=True)
        der = subprocess.check_output([egress_trust.OPENSSL, "pkey", "-in", str(self.key), "-pubout", "-outform", "DER"])
        self.assertEqual(len(der), 44, "the SPKI DER of an Ed25519 key")
        self.assertEqual(egress_trust.signer(str(self.key)), hashlib.sha256(der).hexdigest())

    def test_health_checks_a_linux_agent_that_has_an_egress_key(self):
        ohio = self.root / "ohio"
        ohio.mkdir()
        (self.root / "colima/bp-0jo").mkdir(parents=True)
        (self.root / "colima/bp-0jo/colima.yaml").write_text("")
        text = LINUX.format(slots=1).replace("ROOT", str(ohio))
        seen = []
        with patch.object(pull_agents, "COLIMA_HOME", self.root / "colima"), \
                patch.object(egress_trust, "check", lambda *args: seen.append(args)):
            def checks():
                return pull_agents.checks(self.agents, lambda _: None, self.root / "none.sqlite", ohio, lambda _: None)
            (ohio / "worker.toml").write_text(text)
            self.assertNotIn("pull_linux_egress", checks(), "no [egress] table: nothing to trust")
            (ohio / "worker.toml").write_text(text + f'[egress]\nsigning_key="{self.key}"\nproxy="http://h:1"\n')
            checks()["pull_linux_egress"]()
            self.assertEqual(seen, [(str(self.key), "http://h:1", "bp-0jo", self.root / "colima")])
            self.key.chmod(0o644)
            self.assertNotIn("pull_linux_egress", checks(), "pull_linux already fails for the key file")


if __name__ == "__main__":
    unittest.main()
