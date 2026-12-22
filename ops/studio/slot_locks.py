"""Hold pull-agent slots between jobs, so that install can restart them.

A slot's worker takes an exclusive flock on <state>/<worker name>-<slot>.lock
before it polls for a job and keeps it until the job's cleanup has ended.
Whoever holds that lock knows that the slot runs no job and cannot lease one.
The kernel drops the lock with the process, so an install that dies leaves
nothing paused."""
from contextlib import contextmanager
import fcntl
import os
import time

# Seconds between two attempts on a busy slot. An idle slot is free for about a second between two polls.
RETRY = 0.1


class Busy(RuntimeError):
    """A slot still holds its lock: it runs a job or polls for one."""


def take(state, worker, slot):
    """The held lock files of one slot, or None while its worker holds one.

    The worker may have been renamed in worker.toml since the slot started, so
    this takes the slot's lock under every name in the agent's state directory."""
    if not state.is_dir():
        return []
    held = []
    for path in sorted({state / f"{worker}-{slot}.lock", *state.glob(f"*-{slot}.lock")}):
        # Opened as the worker opens it: created when missing, never truncated.
        file = os.fdopen(os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600), "rb")
        held.append(file)
        try:
            fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            release(held)
            return None
        except OSError:
            release(held)
            raise
    return held


def release(held):
    for file in held:
        file.close()


@contextmanager
def hold(state, worker, slots, wait=0):
    """Hold every slot in slots for the block, or raise Busy after wait seconds.

    A slot that is free is held while the others finish their jobs, so slots
    that take turns being busy cannot keep this waiting."""
    held, deadline = {}, time.monotonic() + wait
    try:
        while True:
            for slot in slots:
                if slot not in held:
                    files = take(state, worker, slot)
                    if files is not None:
                        held[slot] = files
            busy = [str(slot) for slot in slots if slot not in held]
            if not busy:
                break
            if time.monotonic() >= deadline:
                raise Busy("slot " + ", ".join(busy) + " is busy")
            time.sleep(RETRY)
        yield
    finally:
        for files in held.values():
            release(files)
