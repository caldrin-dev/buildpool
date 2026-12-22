"""Restarts of the pull slots and their engine, which must never cut or lose a job."""
from pathlib import Path
import plistlib
import socket
import subprocess
import tempfile
import threading
import unittest
from unittest.mock import patch

import pull_agents
import slot_locks
from test_pull_agents import ENGINE, LINUX, MACOS, PullCase

ANSWERS = pull_agents.answers


class Restarts(PullCase):
    def test_a_changed_slot_restarts_once_launchd_has_unloaded_it(self):
        self.ready()
        self.configure("linux", LINUX.format(slots=1))
        self.assertEqual(self.install(), 0)
        with patch.object(pull_agents, "LAUNCHD", dict(pull_agents.LAUNCHD, ThrottleInterval=30)):
            self.assertEqual(self.install(), 0, self.out.getvalue())
        self.assertEqual(self.loaded(), {"dev.buildpool.pull-linux-1"})
        spec = plistlib.loads((self.agents / "dev.buildpool.pull-linux-1.plist").read_bytes())
        self.assertEqual(spec["ThrottleInterval"], 30)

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

    def test_a_new_controller_url_restarts_the_slots_and_not_the_engine(self):
        self.ready()
        self.configure("linux", LINUX.format(slots=2))
        self.assertEqual(self.install(), 0)
        self.launchd.calls.clear()
        with patch.object(pull_agents, "CONTROLLER", "https://other.example"):
            self.assertEqual(self.install(), 0, self.out.getvalue())
        self.assertEqual(self.restarted(), ["dev.buildpool.pull-linux-1", "dev.buildpool.pull-linux-2"])
        self.assertEqual((self.root / "controller-url").read_text(), "https://other.example")


class EngineRestart(PullCase):
    def setUp(self):
        super().setUp()
        self.ready()
        self.configure("linux", LINUX.format(slots=2))
        self.assertEqual(self.install(), 0)
        self.launchd.calls.clear()
        self.state = self.root / "state"
        self.state.mkdir(exist_ok=True)

    def free(self):
        """The Linux slots that could lease a job now."""
        taken = {slot: slot_locks.take(self.state, "studio", slot) for slot in (1, 2)}
        for files in taken.values():
            slot_locks.release(files or [])
        return [slot for slot, files in taken.items() if files is not None]

    def restart(self, up_after):
        """Install new guest scripts; the engine answers up_after seconds after its bootstrap.

        Returns the exit code, the seconds from the unloading to each probe, and the
        slots that were free at any launchctl call, sleep or probe of the engine restart."""
        probes, free, gone = [], set(), []
        call, sleep = self.launchd.__call__, self.launchd.sleep

        def run(argv, **kwargs):
            if ENGINE in str(argv[-1]) and argv[1] in ("bootout", "bootstrap"):
                free.update(self.free())
                if argv[1] == "bootstrap":
                    gone.append(self.launchd.now)
            return call(argv, **kwargs)

        def slept(seconds):
            sleep(seconds)
            free.update(self.free())

        def answers(path):
            self.assertEqual(path, self.root / "engine.sock")
            free.update(self.free())
            probes.append(self.launchd.now - gone[0])
            return probes[-1] >= up_after

        patched = self.launchd.patched

        def patches():
            stack = patched()
            stack.enter_context(patch.object(subprocess, "run", run))
            stack.enter_context(patch.object(pull_agents, "answers", answers))
            return stack

        with patch.object(self.launchd, "sleep", slept), patch.object(self.launchd, "patched", patches), \
                self.scripts(guest="# new"):
            return self.install(), probes, free

    def test_the_slots_stay_locked_until_the_new_engine_answers(self):
        code, probes, free = self.restart(up_after=40)
        self.assertEqual((code, free), (0, set()), self.out.getvalue())
        self.assertGreaterEqual(probes[-1], 40)
        self.assertEqual(self.free(), [1, 2], "released once it answers")

    def test_the_slots_stay_locked_for_longer_than_they_trust_an_old_probe(self):
        code, probes, free = self.restart(up_after=0)
        self.assertEqual((code, free, len(probes)), (0, set(), 1), self.out.getvalue())
        self.assertGreater(probes[0], 5, "engine_gate.rs trusts a probe for 5 seconds")

    def test_an_engine_that_never_answers_fails_the_install_and_frees_the_slots(self):
        code, probes, free = self.restart(up_after=float("inf"))
        self.assertEqual((code, free), (1, set()))
        self.assertAlmostEqual(probes[-1], pull_agents.ENGINE_WAIT, delta=2)
        self.assertIn("Pull agent linux: error, left as it is: the engine agent restarted, but no engine answers",
                      self.out.getvalue())
        self.assertEqual(self.free(), [1, 2])
        self.assertEqual(self.loaded(), {"dev.buildpool.pull-linux-1", "dev.buildpool.pull-linux-2"})

    def test_an_engine_that_does_not_start_still_outlasts_an_old_probe(self):
        self.launchd.refuse.add(ENGINE)
        start = self.launchd.now
        code, probes, free = self.restart(up_after=0)
        self.assertEqual((code, probes, free), (1, [], set()))
        self.assertGreater(self.launchd.now - start, 5)
        self.assertIn("the engine agent did not start", self.out.getvalue())
        self.assertEqual(self.free(), [1, 2])


class Probe(unittest.TestCase):
    def answer(self, reply):
        """Whether a server that reads the preface and sends reply counts as an engine."""
        with tempfile.TemporaryDirectory() as work, socket.socket(socket.AF_UNIX) as server:
            path = Path(work) / "engine.sock"
            server.bind(str(path))
            server.listen()
            done = threading.Event()

            def serve():
                stream, _ = server.accept()
                with stream:
                    if reply is not None:
                        self.assertEqual(stream.recv(64), pull_agents.PREFACE)
                        # In two parts: the probe must read on after a short one.
                        stream.sendall(reply[:5])
                        stream.sendall(reply[5:])
                        if not reply:
                            done.wait(5)

            thread = threading.Thread(target=serve)
            thread.start()
            try:
                return ANSWERS(path, limit=0.3)
            finally:
                done.set()
                thread.join()

    def test_only_an_http2_server_counts_as_an_engine(self):
        for reply, want in [(b"\0\0\x06\x04\0\0\0\0\0" + bytes(6), True), (b"\0\0\0\x04\x01\0\0\0\0", False),
                            (b"HTTP/1.1 400", False), (b"\0\0", False), (b"", False), (None, False)]:
            with self.subTest(reply=reply):
                self.assertIs(self.answer(reply), want)

    def test_a_missing_or_stale_socket_is_no_engine(self):
        with tempfile.TemporaryDirectory() as work:
            path = Path(work) / "engine.sock"
            self.assertFalse(ANSWERS(path))
            with socket.socket(socket.AF_UNIX) as server:
                server.bind(str(path))
            self.assertTrue(path.exists())
            self.assertFalse(ANSWERS(path))


if __name__ == "__main__":
    unittest.main()
