"""The version check of the pull agents' shared binary, in temporary directories only."""
import os
import tempfile
import tomllib
import unittest
from pathlib import Path
from unittest.mock import patch

import binary_version
from test_pull_agents import LINUX, MACOS, PullCase

HERE = Path(__file__).resolve().parent
SLOT = "dev.buildpool.pull-linux-1"
NEW = f"buildpool {binary_version.dotted(binary_version.MINIMUM_VERSION)}"


class Binary(unittest.TestCase):
    """Real executables."""

    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.path = Path(work.name) / "buildpool"

    def problem(self, script, mode=0o700):
        self.path.write_text("#!/bin/sh\n" + script)
        self.path.chmod(mode)
        return binary_version.problem(self.path)

    def test_the_minimum_or_newer_passes_with_or_without_a_commit(self):
        for line in (NEW, NEW + " (0123456789ab)", "buildpool 0.100.0", "buildpool 1.0.0"):
            self.assertIsNone(self.problem(f"echo '{line}'\n"), line)

    def test_an_older_version_is_too_old(self):
        self.assertIn("version 0.13.9 is too old", self.problem("echo 'buildpool 0.13.9'\n"))

    def test_a_binary_without_the_flag_has_an_unknown_version(self):
        # What clap does in 0.13.0.
        refused = "echo \"error: unexpected argument '--version' found\" >&2\nexit 2\n"
        for script in (refused, "exit 0\n", "echo 'buildpool next'\n", f"echo '{NEW}'\nexit 1\n",
                       "printf '\\377\\n'\n"):
            self.assertIn("unknown version", self.problem(script), script)

    def test_a_binary_that_cannot_run_is_reported(self):
        self.assertIn("cannot run", self.problem("", mode=0o600))

    def test_a_refusal_names_the_exit_code_and_the_output(self):
        reason = self.problem("echo 'no such flag' >&2\nexit 2\n")
        self.assertIn("exit code 2", reason)
        self.assertIn("'no such flag'", reason)

    def test_long_output_is_truncated(self):
        reason = self.problem(f"echo {'x' * 500}\n")
        self.assertIn("x" * 80 + "'...", reason)
        self.assertNotIn("x" * 81, reason)

    def test_a_pre_release_is_shown_as_printed(self):
        reason = self.problem("echo 'buildpool 0.15.0-rc.1'\n")
        self.assertIn("unknown version", reason)
        self.assertIn("exit code 0", reason)
        self.assertIn("'buildpool 0.15.0-rc.1'", reason)

    def test_a_binary_killed_by_a_signal_has_crashed(self):
        # What macOS does to a binary with a bad code signature.
        reason = self.problem("kill -KILL $$\n")
        self.assertIn("crashed with signal 9 (SIGKILL)", reason)
        self.assertNotIn("unknown version", reason)

    def test_a_binary_that_hangs_times_out(self):
        with patch.object(binary_version, "TIMEOUT", 0.2):
            reason = self.problem("exec sleep 30\n")
        self.assertIn("cannot run", reason)
        self.assertIn("timed out", reason)

    def test_an_absurd_number_does_not_raise(self):
        self.assertIn("unknown version", self.problem(f"echo 'buildpool {'9' * 5000}.0.0'\n"))

    def test_the_binary_reads_nothing_from_the_caller(self):
        reads, writes = os.pipe()
        self.addCleanup(os.close, writes)
        saved = os.dup(0)
        self.addCleanup(os.close, saved)
        os.dup2(reads, 0)
        os.close(reads)
        try:
            with patch.object(binary_version, "TIMEOUT", 5):
                self.assertIsNone(self.problem(f"cat >/dev/null\necho '{NEW}'\n"))
        finally:
            os.dup2(saved, 0)

    def test_the_minimum_is_not_beyond_what_this_repository_builds(self):
        manifest = tomllib.loads((HERE.parents[1] / "Cargo.toml").read_text())
        built = tuple(map(int, manifest["workspace"]["package"]["version"].split(".")))
        self.assertLessEqual(binary_version.MINIMUM_VERSION, built)


class OldBinary(PullCase):
    def setUp(self):
        super().setUp()
        self.ready()
        (self.root / "worker.toml").write_text(LINUX.format(slots=1).replace("ROOT", str(self.root)))

    def test_install_leaves_running_agents_and_their_wrapper_as_they_are(self):
        self.assertEqual(self.install(), 0, self.out.getvalue())
        self.wrapper.write_text("the wrapper the slot runs")
        plist = (self.agents / (SLOT + ".plist")).read_bytes()
        self.launchd.calls.clear()
        self.launchd.version = None
        self.assertEqual(self.install(), 1)
        self.assertIn("Pull agent binary: unknown version", self.out.getvalue())
        self.assertIn("Pull agent linux: error, left as it is: waits for a usable binary", self.out.getvalue())
        self.assertEqual(self.wrapper.read_text(), "the wrapper the slot runs")
        self.assertEqual((self.agents / (SLOT + ".plist")).read_bytes(), plist)
        self.assertIn(SLOT, self.launchd.loaded)
        self.assertEqual([c for c in self.launchd.calls if c[1] in ("bootout", "bootstrap")], [])
        self.assertEqual(set(self.health()), {"pull_binary"})

    def test_install_does_not_start_agents_on_a_new_machine(self):
        self.launchd.version = "buildpool 0.13.0"
        self.assertEqual(self.install(), 1)
        self.assertIn("version 0.13.0 is too old", self.out.getvalue())
        self.assertEqual(self.launchd.loaded, set())
        self.assertFalse(self.wrapper.exists())
        self.assertIn("is too old", self.health()["pull_binary"])

    def binary_lines(self):
        return [line for line in self.out.getvalue().splitlines() if "is too old" in line]

    def test_the_binary_is_named_once_for_several_agents(self):
        self.configure("macos", MACOS.format(slots=1))
        self.launchd.version = "buildpool 0.13.0"
        self.assertEqual(self.install(), 1)
        self.assertEqual(len(self.binary_lines()), 1, self.out.getvalue())
        self.assertEqual(self.out.getvalue().count("waits for a usable binary"), 2, self.out.getvalue())

    def test_the_binary_is_named_when_no_agent_is_enrolled(self):
        (self.root / "worker.toml").unlink()
        self.launchd.version = "buildpool 0.13.0"
        self.assertEqual(self.install(), 0, self.out.getvalue())
        self.assertTrue(self.binary_lines()[0].startswith("Pull agent binary: "), self.out.getvalue())
        self.assertEqual(len(self.binary_lines()), 1)
        self.assertFalse(self.wrapper.exists())

    def test_the_binary_is_named_when_the_only_agent_is_held_for_another_reason(self):
        (self.root / "worker.toml").write_text("not = [toml")
        self.launchd.version = "buildpool 0.13.0"
        self.assertEqual(self.install(), 1)
        self.assertEqual(len(self.binary_lines()), 1, self.out.getvalue())
        self.assertNotIn("waits for a usable binary", self.out.getvalue())

    def test_an_agent_that_is_no_longer_enrolled_is_still_removed(self):
        self.assertEqual(self.install(), 0, self.out.getvalue())
        (self.root / "worker.toml").unlink()
        self.launchd.version = None
        self.assertEqual(self.install(), 0, self.out.getvalue())
        self.assertEqual(self.launchd.loaded, set())
        self.assertEqual(self.health(), {})


if __name__ == "__main__":
    unittest.main()
