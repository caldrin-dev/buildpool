"""Embedded Tart supervisor. Only the lease's filtered snapshot and caches are shared."""
import ctypes
import fcntl
import hashlib
import json
import os
import re
import select
import shutil
import signal
import socket
import stat
import subprocess as sp
import sys
import tempfile
import threading
import time
import traceback
import uuid
from contextlib import contextmanager, suppress
from pathlib import Path

TART = os.environ.get("BUILDPOOL_TART", "/opt/homebrew/bin/tart")
HOME = Path(os.environ.get("TART_HOME", "/Volumes/Containers/buildpool-tart"))
TARGET_UUID = os.environ.get("BUILDPOOL_TART_TARGET_UUID")
CLONE = re.compile(r"bp-job-[0-9a-f]{32}")
GUEST = r"""
import json, os, pathlib, plistlib, re, shutil, subprocess, sys
share = pathlib.Path('/Volumes/My Shared Files')
src = share / 'input'
req = json.loads((src / 'command.json').read_text())
cwd = pathlib.Path.home() / 'workspace'

def disk(*args):
    capture = subprocess.PIPE if args[0] == 'unmount' else None
    return subprocess.check_output(['/usr/sbin/diskutil', *args], timeout=30, stderr=capture)

def volume():
    info = plistlib.loads(disk('info', '-plist', req['target_uuid']))
    if (info['VolumeUUID'].upper() != req['target_uuid'] or info['FilesystemType'] != 'apfs'
            or not re.fullmatch(r'disk[0-9]+s[0-9]+', info['DeviceIdentifier'])):
        raise RuntimeError('unexpected target volume')
    return info

class UnmountError(subprocess.CalledProcessError):
    def __init__(self, error, phase, reason):
        super().__init__(error.returncode, error.cmd)
        self.phase, self.reason = phase, reason

    def __str__(self):
        return f'APFS {self.phase} unmount failed ({self.reason}, diskutil exit {self.returncode})'

def unmount_reason(error, device):
    # Volume and process names are guest data. Only report fixed categories.
    # A dissent alone does not establish that Disk Arbitration returned busy.
    if error.returncode != 1:
        return 'unknown'
    detail = ((error.output or b'') + b'\n' + (error.stderr or b'')).strip()
    prefix = rb"Volume .* on " + device.encode() + rb" failed to unmount: "
    if re.fullmatch(prefix + rb"'[^'\n]*\(kDAReturnBusy\)' \(PID [0-9]+\)", detail):
        return 'busy'
    if b'(kDAReturnNotPrivileged)' in detail or b'(kDAReturnNotPermitted)' in detail:
        return 'denied'
    if b'dissented by PID ' in detail:
        return 'dissent'
    return 'unknown'

def unmount(info, phase):
    device = info['DeviceIdentifier']
    for attempt in range(2):
        try:
            disk('unmount', device)
            return
        except subprocess.TimeoutExpired:
            raise RuntimeError(f'APFS {phase} unmount timeout') from None
        except subprocess.CalledProcessError as error:
            reason = unmount_reason(error, device)
            if attempt or reason != 'busy':
                raise UnmountError(error, phase, reason) from None
        # A holder may have released the volume. Retry only an ordinary
        # unmount, and only after rechecking the UUID and original mount.
        current = volume()
        if current['DeviceIdentifier'] != device or current.get('MountPoint') != info['MountPoint']:
            raise RuntimeError(f'APFS {phase} unmount target changed')

def attach(dest):
    info = volume()
    device = info['DeviceIdentifier']
    if info.get('MountPoint'):
        if pathlib.Path(info['MountPoint']).parent != pathlib.Path('/Volumes'):
            raise RuntimeError('target disk mounted outside /Volumes')
        unmount(info, 'initial')
    dest.mkdir()
    disk('mount', 'nobrowse', '-mountPoint', str(dest), device)
    info = volume()
    if (info['MountPoint'] != str(dest) or info['DeviceIdentifier'] != device
            or not dest.is_mount() or not os.access(dest, os.W_OK)):
        raise RuntimeError('target volume not writable at expected mount')
    return device

shutil.copytree(src / 'tree', cwd, symlinks=True)
target = None
for index, name in enumerate(req['mounts']):
    dest = cwd / pathlib.Path(name).relative_to('/workspace')
    if dest.is_symlink() or dest.exists():
        raise RuntimeError('cache path already exists in workspace')
    dest.parent.mkdir(parents=True, exist_ok=True)
    if cwd.resolve() not in [dest.parent.resolve(), *dest.parent.resolve().parents]:
        raise RuntimeError('cache outside workspace')
    if req.get('target_uuid') and name == '/workspace/target':
        target = attach(dest)
    else:
        dest.symlink_to(share / ('cache%d' % index))
env = dict(os.environ, **req['env'])
result = subprocess.run(req['argv'], cwd=cwd, env=env, stdin=subprocess.DEVNULL)
out = share / 'result'
if not result.returncode and req['output']:
    path = cwd / req['output']
    if not path.is_file() or path.is_symlink() or cwd.resolve() not in path.resolve().parents:
        raise RuntimeError('output must be a regular workspace file')
    shutil.copyfile(path, out / 'artifact')
if target:
    info = volume()
    if info['DeviceIdentifier'] != target or info['MountPoint'] != str(cwd / 'target'):
        raise RuntimeError('target disk changed during build')
    unmount(info, 'final')
(out / 'exit').write_text(str(result.returncode if result.returncode >= 0 else 128-result.returncode))
"""


def tart(*args, **kwargs):
    return sp.run([TART, *args], check=True, timeout=30, **kwargs)


def elapsed(start):
    return int((time.monotonic() - start) * 1000)


def tree_key(root):
    digest = hashlib.sha256()
    for path in sorted(root.rglob("*")):
        info = path.lstat()
        digest.update(os.fsencode(path.relative_to(root)) + b"\0")
        digest.update(str(info.st_mode).encode() + b"\0")
        if path.is_symlink():
            digest.update(os.fsencode(os.readlink(path)) + b"\0")
        elif stat.S_ISREG(info.st_mode):
            digest.update(str(info.st_size).encode() + b"\0")
            with path.open("rb") as data:
                for chunk in iter(lambda: data.read(1048576), b""):
                    digest.update(chunk)
    return digest.hexdigest()


def snapshot(job, directory, rules, target_uuid=None):
    tree = directory / "tree"
    tree.mkdir()
    excludes = list(rules)
    for mount in job["caches"].values():
        excludes.append("/" + str(Path(mount).relative_to("/workspace")))
    sp.run(["/usr/bin/rsync", "-rltp", *["--exclude=" + x for x in excludes],
            "--", job["source"] + "/", str(tree)], check=True)
    command = {"argv": job["argv"], "env": job["env"], "mounts": list(job["caches"].values()),
               "output": job["output"]["path"] if job["output"] else None,
               "target_uuid": target_uuid}
    (directory / "command.json").write_text(json.dumps(command))
    return tree


def mounts(base, request, tree, disk=None):
    job = request["job"]
    source_key = tree_key(tree) if set(job["caches"]).intersection(request["scoped"]) else None
    result = []
    for index, (name, path) in enumerate(job["caches"].items()):
        if disk and name == "target":
            disk.prepare(source_key)
            result.append(f"--disk={disk.pending}")
            continue
        identity = [base, request["slot"], request["worktree"], name, path,
                    source_key if name in request["scoped"] else None]
        key = hashlib.sha256(json.dumps(identity).encode()).hexdigest()
        cache = HOME / "buildpool-caches" / key
        cache.mkdir(mode=0o700, parents=True, exist_ok=True)
        result.append(f"--dir=cache{index}:{cache}")
    return result


DISK_BYTES = 16 << 30
SAVED = re.compile(r"[a-f0-9]{64}-[a-f0-9]{64}\.img")
PENDING = re.compile(r"[a-f0-9]{64}\.pending")


def image(path):
    info = path.lstat()
    if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_nlink != 1
            or stat.S_IMODE(info.st_mode) != 0o600 or info.st_size != DISK_BYTES):
        raise PermissionError("expected a private 16 GiB image")
    return info


def private(path):
    info = path.lstat()
    if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid()
            or stat.S_IMODE(info.st_mode) != 0o700 or path.resolve(strict=True) != path):
        raise PermissionError("expected a private APFS cache directory")


def clone_image(source, dest):
    # Darwin clonefile(2), CLONE_NOFOLLOW_ANY. Never fall back to copying
    # the entire image or opening an existing destination.
    system = ctypes.CDLL(None, use_errno=True)
    if system.clonefile(os.fsencode(source), os.fsencode(dest), 0x0008):
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error))


class TargetDisk:
    """One writable clone per locked slot. Never mount a guest disk on the host."""

    def __init__(self, base, request, volume):
        if (str(uuid.UUID(volume)).upper() != volume or ':' in str(HOME)
                or request["job"]["caches"]["target"] != "/workspace/target"
                or "target" not in request["scoped"]):
            raise ValueError("APFS requires a volume UUID and source-scoped target")
        for name, path in request["job"]["caches"].items():
            if name != "target" and (path == "/workspace/target" or path.startswith("/workspace/target/")):
                raise ValueError("overlapping APFS target mount")
        root = HOME / "buildpool-apfs"
        private(root)
        self.template = root / (volume + ".img")
        image(self.template)
        self.folder = root / "v1"
        self.folder.mkdir(mode=0o700, exist_ok=True)
        private(self.folder)
        slot = hashlib.sha256(json.dumps([base, request["slot"]]).encode()).hexdigest()
        self.pending = self.folder / (slot + ".pending")
        identity = [slot, request["worktree"], volume, "target", "/workspace/target"]
        self.prefix = hashlib.sha256(json.dumps(identity).encode()).hexdigest() + "-"
        self.prepared = False

    @contextmanager
    def inventory(self):
        # Serialize only host admission and publication across slots. Active
        # guests always use their own pending file, never a saved image.
        fd = os.open(self.folder, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            saved, pending = [], 0
            for path in self.folder.iterdir():
                info = image(path)
                if PENDING.fullmatch(path.name):
                    pending += 1
                elif SAVED.fullmatch(path.name):
                    saved.append((info.st_mtime_ns, path))
                else:
                    raise ValueError("unexpected APFS cache entry")
            yield sorted(saved, reverse=True), pending
            os.fsync(fd)
        finally:
            os.close(fd)

    def prune(self, saved, keep):
        # Retain up to two revisions per worktree and four overall, including
        # the revision about to be published. Crash recovery runs this again.
        counts = {}
        retained = []
        ordered = [path for _, path in saved if path != keep]
        if keep is not None:
            ordered.insert(0, keep)
        for path in ordered:
            key = path.name.split("-")[0]
            if counts.get(key, 0) >= 2 or len(retained) >= 4:
                path.unlink()
            else:
                retained.append(path)
                counts[key] = counts.get(key, 0) + 1
        return [path for path in retained if path != keep]

    def prepare(self, source_key):
        self.saved = self.folder / (self.prefix + source_key + ".img")
        with self.inventory() as (saved, pending):
            # The previous owner can no longer have an attached disk once
            # we hold this slot's lock and have swept the old clone.
            if present(self.pending):
                self.pending.unlink()
                pending -= 1
            self.hit = present(self.saved)
            if pending >= 2:
                raise RuntimeError("insufficient APFS disk capacity")
            candidates = self.prune(saved, self.saved if self.hit else None)
            # Per active guest reserve 43 GiB for its boot clone, 16 GiB for
            # the target disk and 5 GiB for other writes. A sparse image may
            # share blocks with another clone, so measure after each eviction.
            while shutil.disk_usage(self.folder).free < (64 << 30) * (1 + pending):
                if not candidates:
                    raise RuntimeError("insufficient APFS disk capacity")
                candidates.pop().unlink()
            clone_image(self.saved if self.hit else self.template, self.pending)
            self.prepared = True
            image(self.pending)

    def commit(self):
        with self.inventory() as (saved, _):
            os.utime(self.pending, follow_symlinks=False)
            with regular(self.pending) as file:
                os.fsync(file.fileno())
            # SIGTERM is ignored while tearing down the guest. EOF during
            # that interval is still a cancellation, even on a clean exit.
            if select.select([0], [], [], 0)[0]:
                raise SystemExit(125)
            os.replace(self.pending, self.saved)
            self.prune(saved, self.saved)

    def discard(self):
        if self.prepared and present(self.pending):
            with self.inventory():
                self.pending.unlink()


def claim(base, slot):
    """Hold the slot for the whole run, so that no second guest starts on it."""
    slots = HOME / "buildpool-slots"
    slots.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd = os.open(slots / f"{base}-{int(slot)}.lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    # Retry briefly: a scheduler's probe holds the lock for an instant.
    for _ in range(20):
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return fd
        except BlockingIOError:
            time.sleep(0.1)
    os.close(fd)
    raise RuntimeError(f"Tart slot {slot} is still held by another supervisor")


def record(lock, name):
    os.ftruncate(lock, 0)
    os.pwrite(lock, name.encode(), 0)
    os.fsync(lock)


def recorded(lock):
    name = os.pread(lock, 64, 0).decode(errors="replace")
    return name if CLONE.fullmatch(name) else None


def sweep(lock):
    """Delete the clone that the slot's last holder recorded but never removed.

    Holding the lock proves that no supervisor or VM still uses it. Clones
    recorded nowhere, such as those of an older controller, are left alone.
    """
    stale = recorded(lock)
    if stale:
        discard(stale)
    record(lock, "")


def discard(name):
    """Delete a clone that no process uses any more.

    Returns only once its directory is gone, and raises otherwise, so that the
    caller keeps the record and a later run tries again.
    """
    clone = HOME / "vms" / name
    # A failing tart command says nothing about the clone: only its directory does.
    if not present(clone):
        return
    deleted = sp.run([TART, "delete", name], stdin=sp.DEVNULL, capture_output=True,
                     timeout=30, check=False)
    # Exit 2 is Tart's "does not exist". With the directory still there, Tart could
    # not open a VM in it, as after an interrupted delete. The slot lock and the
    # name, unique to one run, make it safe to remove.
    if deleted.returncode == 2 and present(clone):
        shutil.rmtree(clone)
    if present(clone):
        reason = deleted.stderr.decode(errors="replace").strip()[-512:]
        raise RuntimeError(f"clone {name} is still on disk, so it stays recorded: "
                           f"tart delete exit {deleted.returncode}: {reason}")


def present(path):
    """Whether something is at the path. An error other than absence is raised."""
    try:
        path.lstat()
    except FileNotFoundError:
        return False
    return True


@contextmanager
def guarded(lock):
    """Run the block with a guard process that cleans up if this one is killed.

    Yields a descriptor that every process working on the clone must inherit:
    the guard deletes the clone only once they have all closed it. The guard
    also holds the slot lock, so the slot stays held until it is done.
    """
    # Only this process holds the write end of the first pipe, so the guard
    # reads its end when this process dies, whatever killed it.
    supervisor, alive = os.pipe()
    users, using = os.pipe()
    # Until the guard ignores SIGTERM, the inherited handler would unwind it
    # into the supervisor's own code.
    signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGTERM})
    guard = os.fork()
    if guard == 0:
        try:
            signal.signal(signal.SIGTERM, signal.SIG_IGN)
            signal.pthread_sigmask(signal.SIG_UNBLOCK, {signal.SIGTERM})
            os.close(alive)
            os.close(using)
            os.read(supervisor, 1)
            recover(lock, users)
        except (OSError, RuntimeError, sp.SubprocessError):
            traceback.print_exc()
        finally:
            os._exit(0)
    # launchd kills what is left of an agent's process group.
    os.setpgid(guard, guard)
    signal.pthread_sigmask(signal.SIG_UNBLOCK, {signal.SIGTERM})
    os.close(supervisor)
    os.close(users)
    try:
        yield using
    finally:
        os.close(using)
        os.close(alive)
        # After a full cleanup the guard ends at once. Wait for it, so that it
        # no longer holds the slot lock when this process exits. After a failed
        # one, leave it to finish the work.
        if not recorded(lock):
            os.waitpid(guard, 0)


def recover(lock, users):
    """Finish what the supervisor left: stop its guest, then delete the clone.

    The name is unique to this run and was recorded under the lock that this
    process still holds, so it can only be this slot's own guest.
    """
    name = recorded(lock)
    # A name is recorded before any process gets the clone and cleared only once
    # it is deleted: without one there is nothing to do, and nothing to wait for.
    if not name:
        return
    report(f"the supervisor left clone {name}; stopping and deleting it")
    wait, failed = 0, False
    # A guest that is still starting cannot be stopped yet, so try again until
    # no process uses the clone.
    while not select.select([users], [], [], wait)[0]:
        try:
            code = sp.run([TART, "stop", name, "--timeout", "10"], stdin=sp.DEVNULL, stdout=sp.DEVNULL,
                          stderr=sp.DEVNULL, timeout=30, check=False).returncode
            failure = f"exit {code}" if code else None
        except (OSError, sp.TimeoutExpired) as error:
            failure = str(error)
        if failure and not failed:
            report(f"tart stop {name} failed ({failure}); retrying")
            failed = True
        wait = 1
    sweep(lock)


def report(message):
    # The cleanup must go on even if nobody reads the log any more.
    with suppress(OSError):
        print(f"buildpool tart guard: {message}", file=sys.stderr, flush=True)


def regular(path):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    if not stat.S_ISREG(os.fstat(fd).st_mode):
        os.close(fd)
        raise ValueError("guest returned a non-regular file")
    return os.fdopen(fd, "rb")


def export(artifact, destination):
    with regular(artifact) as src, tempfile.NamedTemporaryFile(dir=destination.parent) as tmp:
        shutil.copyfileobj(src, tmp)
        tmp.flush()
        os.link(tmp.name, destination)


def run(base, work):
    request = json.loads((work / "request").read_text())
    lock = claim(base, request["slot"])
    # The guard is forked before any thread starts.
    with guarded(lock) as using:
        threading.Thread(target=watch, daemon=True).start()
        supervise(base, work, request, lock, using)


def supervise(base, work, request, lock, using):
    job = request["job"]
    sweep(lock)
    volume = TARGET_UUID if "target" in job["caches"] else None
    disk = TargetDisk(base, request, volume) if volume is not None else None
    source, result = work / "input", work / "result"
    source.mkdir()
    result.mkdir()
    start = time.monotonic()
    tree = snapshot(job, source, request["rules"], volume)
    try:
        shares = [f"--dir=input:{source}:ro", f"--dir=result:{result}", *mounts(base, request, tree, disk)]
        reply = {"source_sync_ms": elapsed(start), "export_ms": None}
        launch(base, shares, reply, lock, using)
        # Guest files are untrusted. Read only after the VM has stopped.
        with regular(result / "exit") as data:
            reply["exit_code"] = int(data.read(8))
        if reply["exit_code"] == 0 and job["output"]:
            start = time.monotonic()
            export(result / "artifact", Path(job["output"]["destination"]))
            reply["export_ms"] = elapsed(start)
        if disk:
            state = "hit" if disk.hit else "miss"
            reply["stderr"] = f"Buildpool APFS target cache {state}\n" + reply["stderr"]
            if reply["exit_code"] == 0:
                disk.commit()
        (work / "reply").write_text(json.dumps(reply))
    finally:
        # If cleanup failed, the guard still owns the clone. Its successor
        # recovers the pending file after sweeping the slot.
        if disk and not recorded(lock):
            disk.discard()


def launch(base, shares, reply, lock, using):
    name = "bp-job-" + uuid.uuid4().hex
    vm = None
    start = time.monotonic()
    # A disconnected datagram pair supplies no route to the host or other guests.
    nic, sink = socket.socketpair(socket.AF_UNIX, socket.SOCK_DGRAM)
    try:
        # Record the clone before creating it, so that if this supervisor is
        # killed the guard, or else the slot's next holder, deletes it.
        record(lock, name)
        # The lock too: a clone that outlives every other process stays recorded.
        tart("clone", base, name, pass_fds=(lock, using))
        # Tart inherits the slot lock: the slot stays held while the VM runs,
        # even if this supervisor and its guard die first.
        vm = sp.Popen([TART, "run", name, "--no-graphics", "--no-audio", "--no-clipboard",
                        "--no-usb-accessories", f"--net-fd={nic.fileno()}", *shares],
                       pass_fds=(nic.fileno(), lock, using), stdin=sp.DEVNULL)
        while vm.poll() is None and elapsed(start) < 180000:
            try:
                ready = sp.run([TART, "exec", name, "/bin/test", "-r",
                                "/Volumes/My Shared Files/input/command.json"],
                               timeout=5, capture_output=True, check=False)
                if ready.returncode == 0:
                    break
            except sp.TimeoutExpired:
                pass
            time.sleep(1)
        else:
            raise RuntimeError("guest agent or private shares unavailable")
        reply["environment_ms"] = elapsed(start)
        start = time.monotonic()
        cmd = tart_command(name)
        reply.update(execution_request_ms=elapsed(start),
                     stdout=cmd.stdout.decode(errors="replace"), stderr=cmd.stderr.decode(errors="replace"))
    finally:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        if vm is not None and vm.poll() is None:
            vm.terminate()
            try:
                vm.wait(timeout=10)
            except sp.TimeoutExpired:
                vm.kill()
                vm.wait()
        nic.close()
        sink.close()
        tart("delete", name, pass_fds=(using,))
        record(lock, "")


def tart_command(name):
    with sp.Popen([TART, "exec", name, "/usr/bin/python3", "-I", "-c", GUEST],
                  stdout=sp.PIPE, stderr=sp.PIPE, stdin=sp.DEVNULL) as child:
        try:
            stdout, stderr = child.communicate()
        except BaseException:
            child.kill()
            raise
        if child.returncode:
            raise RuntimeError("guest command wrapper failed: " + stderr.decode(errors="replace")[-512:])
        return sp.CompletedProcess(child.args, child.returncode, stdout, stderr)


def watch():
    if not os.read(0, 1):
        os.kill(os.getpid(), signal.SIGTERM)


def cancel(*_):
    raise SystemExit(125)


if __name__ == "__main__":
    os.umask(0o077)
    if len(sys.argv) == 2:
        tart("get", sys.argv[1], stdout=sp.DEVNULL)
    else:
        signal.signal(signal.SIGTERM, cancel)
        run(sys.argv[1], Path(sys.argv[2]))
