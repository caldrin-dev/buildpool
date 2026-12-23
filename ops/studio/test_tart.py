"""The Tart supervisor as a real process, against a stand-in for the tart binary."""
import contextlib
import fcntl
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

SUPERVISOR = (Path(__file__).resolve().parents[2] / "crates/buildpool/src/engine/tart.py").read_text()
BASE = "buildpool-golden-gate"

# A clone is a directory under vms, and its running guest a process recorded in
# it. Files in the Tart home change what the commands do.
TART = r"""
import os, signal, subprocess, sys, time
from pathlib import Path
home = Path(os.environ["TART_HOME"])
command, args = sys.argv[1], sys.argv[2:]
with (home / "log").open("a") as log:
    log.write(" ".join([command, *args[:2]]).split("\n")[0] + "\n")
vm = home / "vms" / args[1 if command == "clone" else 0]
def guest():
    try:
        pid = int((vm / "pid").read_text())
        os.kill(pid, 0)
        return pid
    except (OSError, ValueError):
        return None
if command == "clone":
    (home / "cloning").touch()
    while (home / "slow-clone").exists():
        time.sleep(0.02)
    vm.mkdir()
elif command in ("get", "delete") and (home / "broken").exists():
    sys.exit("tart is broken")
elif command == "get":
    sys.exit(0 if vm.is_dir() else 2)
elif command == "run":
    signal.signal(signal.SIGINT, lambda *_: sys.exit(0))
    shares = [a for a in args if a.startswith("--dir=result:")]
    (vm / "result").write_text(shares[0].split(":", 1)[1])
    if (home / "linger").exists():
        # A child that keeps every descriptor the guest was given.
        child = subprocess.Popen(["/bin/sleep", "60"], close_fds=False, stdin=subprocess.DEVNULL,
                                 stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        (home / "linger-pid").write_text(str(child.pid))
    (vm / "pid.new").write_text(str(os.getpid()))
    (vm / "pid.new").rename(vm / "pid")
    while True:
        time.sleep(60)
elif command == "exec":
    if guest() is None:
        sys.exit(1)
    if args[1] != "/bin/test":
        (vm / "busy").touch()
        while guest() and not (home / "finish").exists():
            time.sleep(0.02)
        Path((vm / "result").read_text(), "exit").write_text("7")
elif command == "stop":
    refused = home / "refuse-stop"
    if refused.exists():
        refused.unlink()
        sys.exit(1)
    running = guest()
    if running is None:
        sys.exit(2)
    try:
        os.kill(running, signal.SIGINT)
    except ProcessLookupError:
        pass  # It ended by itself in the meantime.
    while guest():
        time.sleep(0.02)
elif command == "delete":
    # As Tart does without the VM's config, whether or not the directory is there.
    if not vm.is_dir() or (vm / "no-config").exists():
        sys.exit(2)
    if guest():
        sys.exit("the VM is running")
    for path in vm.iterdir():
        path.unlink()
    vm.rmdir()
"""


class Supervisor(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name)
        self.home = self.root / "home"
        self.vms = self.home / "vms"
        self.addCleanup(self.kill_leftover_guests)
        self.vms.mkdir(parents=True)
        self.tart = self.root / "tart"
        self.tart.write_text(f"#!{sys.executable} -I\n{TART}")
        self.tart.chmod(0o700)

    def start(self, slot=1):
        """The supervisor of one job, started as the Rust driver starts it."""
        source, work = self.root / f"source{slot}", self.root / f"work{slot}"
        source.mkdir()
        work.mkdir()
        job = {"source": str(source), "argv": ["true"], "env": {}, "caches": {}, "output": None}
        (work / "request").write_text(json.dumps(
            {"job": job, "slot": slot, "worktree": "/repo", "scoped": [], "rules": []}))
        # Its own process group, as an agent under launchd has.
        with (self.root / f"stderr{slot}").open("w") as stderr:
            process = subprocess.Popen(
                ["/usr/bin/python3", "-I", "-c", SUPERVISOR, BASE, str(work)], stdin=subprocess.PIPE,
                env={"PATH": "/usr/bin:/bin", "TART_HOME": str(self.home), "BUILDPOOL_TART": str(self.tart)},
                stderr=stderr, start_new_session=True)
        self.addCleanup(self.end, process)
        return process

    def end(self, process):
        for path in ("slow-clone", "refuse-stop"):
            (self.home / path).unlink(missing_ok=True)
        process.stdin.close()
        process.wait(timeout=30)
        for slot in (1, 2):
            self.wait_for(lambda slot=slot: self.free(slot), "every process of the slot ends")

    def kill_leftover_guests(self):
        """A failed test must not leave its stand-in guests running."""
        for path in self.vms.glob("*/pid"):
            self.kill(int(path.read_text()))

    @staticmethod
    def kill(pid):
        """Ends a process, which may end by itself at any moment."""
        with contextlib.suppress(ProcessLookupError):
            os.kill(pid, signal.SIGKILL)

    def wait_for(self, condition, what):
        deadline = time.monotonic() + 30
        while not (value := condition()):
            self.assertLess(time.monotonic(), deadline, what)
            time.sleep(0.02)
        return value

    def lock(self, slot=1):
        return self.home / f"buildpool-slots/{BASE}-{slot}.lock"

    def free(self, slot=1):
        if not self.lock(slot).exists():
            return True
        with self.lock(slot).open() as file:
            try:
                fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return False
        return True

    def busy(self, slot=1):
        """The clone and guest process of the slot, once its command runs."""
        def running():
            name = self.lock(slot).read_text() if self.lock(slot).exists() else ""
            return name if name and (self.vms / name / "busy").exists() else None
        name = self.wait_for(running, "the command runs")
        return name, int((self.vms / name / "pid").read_text())

    @staticmethod
    def alive(pid):
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return False
        return True

    def commands(self, name):
        lines = (self.home / "log").read_text().splitlines()
        return [line.split()[0] for line in lines if name in line.split()]

    def guard_lines(self, slot=1):
        lines = (self.root / f"stderr{slot}").read_text().splitlines()
        return [line for line in lines if line.startswith("buildpool tart guard:")]

    def assert_taken_over(self, name, failure=None):
        """One line for the takeover, and one for the first stop that failed."""
        expected = [f"buildpool tart guard: the supervisor left clone {name}; stopping and deleting it"]
        if failure:
            expected.append(f"buildpool tart guard: tart stop {name} failed ({failure}); retrying")
        self.assertEqual(self.guard_lines(), expected)

    def assert_clean(self, name):
        self.assertFalse((self.vms / name).exists(), "the clone is deleted")
        self.assertEqual(self.lock().read_text(), "", "no clone is left recorded")

    def test_a_killed_supervisor_leaves_no_guest_and_no_other_guest_is_touched(self):
        killed, other = self.start(1), self.start(2)
        name, guest = self.busy(1)
        neighbour, neighbour_guest = self.busy(2)
        killed.kill()
        killed.wait()
        self.wait_for(self.free, "the slot is free again")
        self.assertFalse(self.alive(guest), "the slot is held until the guest has ended")
        self.assert_clean(name)
        self.assertEqual(self.commands(name)[-2:], ["stop", "delete"])
        self.assert_taken_over(name)
        self.assertEqual(self.guard_lines(2), [])
        self.assertTrue(self.alive(neighbour_guest))
        self.assertIsNone(other.poll())
        self.assertNotIn("stop", self.commands(neighbour))

    def test_a_refused_stop_is_tried_again(self):
        (self.home / "refuse-stop").touch()
        process = self.start()
        name, guest = self.busy()
        process.kill()
        self.wait_for(self.free, "the slot is free again")
        self.assertFalse(self.alive(guest))
        self.assert_clean(name)
        self.assertEqual(self.commands(name).count("stop"), 2)
        self.assert_taken_over(name, "exit 1")

    def test_the_guard_outlives_the_process_group_of_its_supervisor(self):
        process = self.start()
        name, guest = self.busy()
        os.killpg(process.pid, signal.SIGKILL)
        self.wait_for(self.free, "the slot is free again")
        self.assertFalse(self.alive(guest))
        self.assert_clean(name)

    def test_a_clone_that_outlives_its_supervisor_is_deleted_once_complete(self):
        (self.home / "slow-clone").touch()
        process = self.start()
        self.wait_for((self.home / "cloning").exists, "the clone starts")
        name = self.lock().read_text()
        process.kill()
        process.wait()
        self.wait_for(lambda: self.commands(name).count("stop") >= 2, "the guard keeps trying")
        self.assertFalse(self.free(), "the slot is held while the clone is made")
        (self.home / "slow-clone").unlink()
        self.wait_for(self.free, "the slot is free again")
        self.assert_clean(name)
        self.assertNotIn("run", self.commands(name))
        self.assert_taken_over(name, "exit 2")

    def test_an_orderly_end_frees_the_slot_at_exit_without_the_guard(self):
        for ending in ("finished", "cancelled", "terminated"):
            with self.subTest(ending):
                slot_work = self.root / "work1"
                process = self.start()
                name, guest = self.busy()
                if ending == "finished":
                    (self.home / "finish").touch()
                elif ending == "cancelled":
                    process.stdin.close()
                else:
                    process.terminate()
                code = process.wait(timeout=30)
                self.assertTrue(self.free(), "nothing holds the slot once the supervisor has exited")
                self.assertFalse(self.alive(guest))
                self.assert_clean(name)
                self.assertNotIn("stop", self.commands(name))
                self.assertEqual(self.guard_lines(), [])
                self.assertEqual(self.commands(name)[-1], "delete")
                self.assertEqual(code, 0 if ending == "finished" else 125)
                if ending == "finished":
                    self.assertEqual(json.loads((slot_work / "reply").read_text())["exit_code"], 7)
                (self.home / "finish").unlink(missing_ok=True)
                slot_work.rename(self.root / f"work-{ending}")
                (self.root / "source1").rmdir()

    def test_a_finished_job_does_not_wait_for_what_the_guest_process_left_behind(self):
        (self.home / "linger").touch()
        process = self.start()
        name, _ = self.busy()
        left = int((self.home / "linger-pid").read_text())

        self.addCleanup(self.kill, left)
        (self.home / "finish").touch()
        self.assertEqual(process.wait(timeout=20), 0)
        self.assertTrue(self.alive(left), "the supervisor did not wait for it to end")
        self.assertEqual(json.loads((self.root / "work1/reply").read_text())["exit_code"], 7)
        self.assert_clean(name)
        self.assertEqual(self.guard_lines(), [])

    def leave_clone(self):
        """A clone that an earlier holder of slot 1 recorded and never removed."""
        name = "bp-job-" + "0" * 32
        (self.vms / name).mkdir()
        (self.vms / name / "disk.img").touch()
        self.lock().parent.mkdir()
        self.lock().write_text(name)
        return name

    def run_to_the_end(self):
        (self.home / "finish").touch()
        self.assertEqual(self.start().wait(timeout=30), 0, (self.root / "stderr1").read_text())

    def test_a_recorded_clone_that_is_gone_is_forgotten(self):
        name = self.leave_clone()
        (self.vms / name / "disk.img").unlink()
        (self.vms / name).rmdir()
        self.run_to_the_end()
        self.assertEqual(self.commands(name), [], "there is nothing to ask Tart about")
        self.assert_clean(name)

    def test_a_clone_that_cannot_be_deleted_stays_recorded_for_the_next_run(self):
        name = self.leave_clone()
        (self.home / "broken").touch()
        self.assertNotEqual(self.start().wait(timeout=30), 0, "no new clone replaces the record")
        self.wait_for(self.free, "the guard gives up")
        self.assertEqual(self.lock().read_text(), name)
        self.assertTrue((self.vms / name).exists())
        self.assertEqual(self.commands(name).count("delete"), 2, "the supervisor, then its guard")
        stderr = (self.root / "stderr1").read_text()
        self.assertIn(f"clone {name} is still on disk, so it stays recorded: "
                      "tart delete exit 1: tart is broken", stderr)

        (self.home / "broken").unlink()
        (self.root / "work1").rename(self.root / "work-broken")
        (self.root / "source1").rmdir()
        self.run_to_the_end()
        self.assert_clean(name)

    def test_the_guard_keeps_the_record_of_a_clone_it_cannot_delete(self):
        process = self.start()
        name, guest = self.busy()
        (self.home / "broken").touch()
        process.kill()
        self.wait_for(self.free, "the guard gives up")
        self.assertFalse(self.alive(guest))
        self.assertEqual(self.lock().read_text(), name)
        self.assertTrue((self.vms / name).exists())
        self.assertIn("tart delete exit 1: tart is broken", (self.root / "stderr1").read_text())

        (self.home / "broken").unlink()
        process.wait()
        (self.root / "work1").rename(self.root / "work-killed")
        (self.root / "source1").rmdir()
        self.run_to_the_end()
        self.assert_clean(name)

    def test_what_tart_no_longer_takes_for_a_vm_does_not_hold_the_slot_for_ever(self):
        name = self.leave_clone()
        (self.vms / name / "no-config").touch()
        self.run_to_the_end()
        self.assertEqual(self.commands(name), ["delete"])
        self.assert_clean(name)


if __name__ == "__main__":
    unittest.main()
