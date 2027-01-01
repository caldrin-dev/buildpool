"""Exercise Tart's host disk lifecycle against real APFS clonefile and a fake VM."""
import importlib.util
import json
import os
import plistlib
import runpy
import signal
import subprocess
import sys
import tempfile
import unittest
import uuid
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("tart", Path(__file__).resolve().parents[2] /
                                             "crates/buildpool/src/engine/tart.py")
tart = importlib.util.module_from_spec(spec)
spec.loader.exec_module(tart)

# Mutate the attached image only. Persisting the template or a previous
# published disk directly would leak those bytes even after cancellation.
FAKE = r"""#!/bin/sh
set -eu
cd "${0%/*}"
case "$1" in
    clone) mkdir "vms/$3" ;;
    run)
        for arg in "$@"; do
            case "$arg" in
                --disk=*) disk=${arg#--disk=} ;;
                --dir=result:*) result=${arg#--dir=result:} ;;
                --dir=cache1:*) exit 1 ;;
            esac
        done
        head -c 1 "$disk" > before
        dd if=write of="$disk" conv=notrunc bs=1 count=1 2>/dev/null
        cp status "$result/exit"
        touch "vms/$2/ready"
        exec /bin/sleep 60 ;;
    exec)
        while [ ! -f "vms/$2/ready" ]; do :; done ;;
    delete)
        [ ! -e fail-delete ]
        unlink "vms/$2/ready"
        rmdir "vms/$2" ;;
    *) exit 1 ;;
esac
"""


class Guest(unittest.TestCase):
    def run_guest(self, *, wrong_volume=False, busy=False, initial=False, failures=(), change=None):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        home = Path(temporary.name).resolve()
        share = home / "share"
        (share / "input/tree").mkdir(parents=True)
        (share / "result").mkdir()
        volume = str(uuid.uuid4()).upper()
        command = {"argv": ["/bin/sh", "-ec", "test -d target && test ! -L target && touch target/built"],
                   "mounts": ["/workspace/target"], "env": {}, "output": None, "target_uuid": volume}
        (share / "input/command.json").write_text(json.dumps(command))
        self.built = home / "workspace/target/built"
        self.exit = share / "result/exit"
        self.info = {"VolumeUUID": "wrong" if wrong_volume else volume, "DeviceIdentifier": "disk9s1",
                     "FilesystemType": "apfs", "MountPoint": "/Volumes/Blank"}

        errors = iter(failures)

        def diskutil(args, timeout, stderr=None):
            self.assertEqual(args[0], "/usr/sbin/diskutil")
            if args[1] == "info":
                return plistlib.dumps(self.info)
            self.assertEqual(args[-1], "disk9s1")
            if args[1] == "unmount":
                self.assertEqual(args[2:], ["disk9s1"])
                if busy and self.built.exists():
                    raise subprocess.CalledProcessError(1, args)
                if self.built.exists() != initial:
                    detail = next(errors, None)
                    if detail is not None:
                        if change:
                            self.info.update(change)
                        if detail == "timeout":
                            raise subprocess.TimeoutExpired(args, timeout)
                        if isinstance(detail, tuple):
                            status, message = detail
                            raise subprocess.CalledProcessError(status, args, stderr=message if stderr else None)
                        raise subprocess.CalledProcessError(1, args, output=detail)
                self.info["MountPoint"] = ""
            else:
                self.assertEqual(args[1], "mount")
                self.assertFalse(self.info["MountPoint"])
                self.info["MountPoint"] = args[args.index("-mountPoint") + 1]
            return b""

        script = home / "guest.py"
        script.write_text(tart.GUEST.replace("'/Volumes/My Shared Files'", repr(str(share))))
        with patch.object(Path, "home", return_value=home), patch.object(Path, "is_mount", return_value=True), \
                patch.object(subprocess, "check_output", side_effect=diskutil):
            runpy.run_path(str(script))

    def test_guest_uses_the_real_directory_and_unmounts_before_reporting_success(self):
        self.run_guest()
        self.assertTrue(self.built.exists())
        self.assertFalse(self.info["MountPoint"])
        self.assertEqual(self.exit.read_text(), "0")

    def test_wrong_volume_never_runs_and_a_busy_disk_cannot_publish(self):
        with self.assertRaises(RuntimeError):
            self.run_guest(wrong_volume=True)
        self.assertFalse(self.built.exists())
        self.assertEqual(self.info["MountPoint"], "/Volumes/Blank")
        with self.assertRaises(subprocess.CalledProcessError):
            self.run_guest(busy=True)
        self.assertTrue(self.built.exists())
        self.assertFalse(self.exit.exists())

    # bp-7sk. A diskutil failure used to lose both the phase and the reason.
    BUSY = (b"Volume Test on disk9s1 failed to unmount: "
            b"'a device is (already) in use (kDAReturnBusy)' (PID 100)\n")

    def test_one_busy_unmount_can_clear_on_the_same_volume(self):
        for initial in (True, False):
            with self.subTest(initial=initial):
                self.run_guest(initial=initial, failures=[self.BUSY if initial else (1, self.BUSY)])
                self.assertEqual(self.exit.read_text(), "0")
                self.assertFalse(self.info["MountPoint"])

    def test_unmount_diagnostic_is_safe_and_never_publishes_on_failure(self):
        denied = (b"Volume Private on disk9s1 failed to unmount: "
                  b"'the operation is not allowed by the invoking user (kDAReturnNotPrivileged)' (PID 75)")
        for phase, reason, errors in [
                ("initial", "denied", [denied]),
                ("final", "busy", [self.BUSY, self.BUSY]),
                ("final", "unknown", [(-9, self.BUSY)]),
                ("final", "unknown", [self.BUSY.replace(b"disk9s1", b"disk8s1")]),
                ("final", "dissent", [b"Volume Test on disk9s1 failed to unmount: dissented by PID 12 (Private)"]),
                ("final", "unknown", [b"Private busy device"]),
                ("final", "timeout", ["timeout"])]:
            with self.subTest(phase=phase, reason=reason):
                with self.assertRaises((subprocess.CalledProcessError, RuntimeError)) as caught:
                    self.run_guest(initial=phase == "initial", failures=errors)
                diagnostic = str(caught.exception)
                self.assertIn(phase, diagnostic)
                self.assertIn(reason, diagnostic)
                self.assertNotIn("Private", diagnostic)
                self.assertEqual(self.built.exists(), phase == "final")
                self.assertFalse(self.exit.exists())

    def test_busy_unmount_never_follows_a_changed_target(self):
        for change in ({"VolumeUUID": "other"}, {"DeviceIdentifier": "disk8s1"},
                       {"MountPoint": "/Volumes/Other"}, {"FilesystemType": "hfs"}):
            with self.subTest(change=change):
                with self.assertRaises(RuntimeError):
                    self.run_guest(failures=[self.BUSY], change=change)
                self.assertFalse(self.exit.exists())


@unittest.skipUnless(sys.platform == "darwin", "requires Darwin clonefile")
class TargetDisk(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.source = self.root / "source"
        self.source.mkdir()
        self.home = self.root / "home"
        (self.home / "vms").mkdir(parents=True)
        binary = self.home / "tart"
        binary.write_text(FAKE)
        binary.chmod(0o700)
        self.volume = str(uuid.uuid4()).upper()
        root = self.home / "buildpool-apfs"
        root.mkdir(mode=0o700)
        self.folder = root / "v1"
        self.template = root / (self.volume + ".img")
        with self.template.open("xb") as image:
            image.write(b"-")
            image.truncate(16 << 30)
        self.template.chmod(0o600)
        self.space = SimpleNamespace(free=128 << 30)
        self.control = SimpleNamespace(select=lambda *_: ([], [], []))
        for context in (patch.object(tart, "TART", str(binary)),
                        patch.object(tart, "HOME", self.home),
                        patch.object(tart, "TARGET_UUID", self.volume),
                        patch.object(tart, "select", self.control),
                        patch.object(tart.shutil, "disk_usage", return_value=self.space)):
            context.start()
            self.addCleanup(context.stop)
        self.addCleanup(signal.signal, signal.SIGTERM, signal.getsignal(signal.SIGTERM))
        self.lock = tart.claim("buildpool-base", 1)
        self.addCleanup(os.close, self.lock)
        self.job = {"source": str(self.source), "caches": {"a": "/workspace/objects",
                    "target": "/workspace/target"}, "argv": ["true"], "env": {}, "output": None}
        self.request = {"job": self.job, "slot": 1, "worktree": "/repo", "scoped": ["target"],
                        "rules": ["ignored"]}

    def build(self, write, status=0):
        # Production starts each supervisor in its own process. Restore
        # the startup handler before forking the next stand-in VM.
        signal.signal(signal.SIGTERM, tart.cancel)
        work = Path(tempfile.mkdtemp(dir=self.root))
        (self.home / "write").write_text(write)
        (self.home / "status").write_text(str(status))
        with (work / "guard").open("wb") as guard:
            tart.supervise("buildpool-base", work, self.request, self.lock, guard.fileno())
        self.assertEqual(json.loads((work / "reply").read_text())["exit_code"], status)
        self.assertFalse(list(self.folder.glob("*.pending")))
        return (self.home / "before").read_text()

    def test_reuse_only_post_filter_inputs_in_the_same_worktree(self):
        self.assertEqual(self.build("a"), "-")
        (self.source / "ignored").write_text("change")
        self.assertEqual(self.build("b"), "a")
        self.request["worktree"] = "/other"
        self.assertEqual(self.build("c"), "-")
        self.request["worktree"] = "/repo"
        (self.source / "included").touch()
        self.assertEqual(self.build("d"), "-")
        (self.source / "included").unlink()
        self.assertEqual(self.build("e"), "b")

    def test_failed_cancelled_and_incompletely_deleted_vms_never_publish(self):
        self.assertEqual(self.build("a"), "-")
        self.assertEqual(self.build("b", status=7), "a")
        self.control.select = lambda *_: ([0], [], [])
        with self.assertRaises(SystemExit):
            self.build("c")
        self.assertEqual((self.home / "before").read_text(), "a")
        self.control.select = lambda *_: ([], [], [])
        failure = self.home / "fail-delete"
        failure.touch()
        with self.assertRaises(subprocess.CalledProcessError):
            self.build("d")
        failure.unlink()
        self.assertEqual(self.build("e"), "a")

    def test_rotate_revisions_and_bound_all_worktrees(self):
        for text in ("first", "second", "third"):
            (self.source / "revision").write_text(text)
            self.assertEqual(self.build(text), "-")
        self.assertEqual(len(list(self.folder.iterdir())), 2)
        (self.source / "revision").write_text("second")
        self.assertEqual(self.build("s"), "s")
        for path in ("/one", "/two", "/three"):
            self.request["worktree"] = path
            self.assertEqual(self.build("x"), "-")
        self.assertEqual(len(list(self.folder.iterdir())), 4)

    def test_reclaim_oldest_other_disk_until_actual_space_recovers(self):
        # bp-qit. The requested disk itself is the oldest saved revision.
        self.assertEqual(self.build("a"), "-")
        selected, = self.folder.glob("*.img")
        os.utime(selected, (1, 1))
        old, recent = [self.folder / (key * 64 + "-" + "0" * 64 + ".img") for key in "bc"]
        for when, disk in enumerate((old, recent), start=2):
            with disk.open("xb") as image:
                image.truncate(16 << 30)
            disk.chmod(0o600)
            os.utime(disk, (when, when))

        def space(_):
            return SimpleNamespace(free=(63 if old.exists() else 64) << 30)

        with patch.object(tart.shutil, "disk_usage", side_effect=space):
            self.assertEqual(self.build("b"), "a")
        self.assertEqual(set(self.folder.iterdir()), {selected, recent})

        # Sparse or cloned files may free no blocks. Refuse the launch once
        # every other saved revision is gone, preserving all in-flight disks.
        other = self.folder / ("d" * 64 + ".pending")
        with other.open("xb") as pending:
            pending.truncate(16 << 30)
        other.chmod(0o600)
        self.space.free = 127 << 30
        with self.assertRaises(RuntimeError):
            self.build("c")
        self.assertEqual(set(self.folder.iterdir()), {selected, other})
        with selected.open("rb") as image:
            self.assertEqual(image.read(1), b"b")

    def test_refuse_unscoped_unsafe_and_out_of_space_disks_before_launch(self):
        self.request["scoped"] = []
        with self.assertRaises(ValueError):
            self.build("x")
        self.request["scoped"] = ["target"]
        self.space.free = (64 << 30) - 1
        with self.assertRaises(RuntimeError):
            self.build("x")
        self.space.free = 64 << 30
        other = self.folder / ("b" * 64 + ".pending")
        with other.open("xb") as pending:
            pending.truncate(16 << 30)
        other.chmod(0o600)
        with self.assertRaises(RuntimeError):
            self.build("x")
        self.assertTrue(other.is_file())
        self.space.free = 128 << 30
        link = self.folder / ("a" * 64 + ".pending")
        link.symlink_to(self.template)
        with self.assertRaises(PermissionError):
            self.build("x")
        self.assertTrue(link.is_symlink())
        self.assertFalse((self.home / "before").exists())
