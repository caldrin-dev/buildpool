"""Rehearse outbound execution against a dedicated, isolated Linux ARM64 VM."""

import argparse
import hashlib
import json
import os
import secrets
import signal
import socket
import sqlite3
import subprocess as sp
import tempfile
import time
from contextlib import ExitStack
from pathlib import Path

IMAGE = "busybox:1.37.0-musl@sha256:f6a95d611e0a8780fabdb2aec43e31275b2720dfefa3e41b16835bfc42454478"


def address():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return f"127.0.0.1:{sock.getsockname()[1]}"


def stop(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=15)
        except sp.TimeoutExpired:
            proc.kill()
            proc.wait()
            raise


def check(args, root, stack):
    source = root / "checkout"
    source.mkdir()
    (source / "input").write_text("original")
    (source / ".env").write_text("excluded")
    engine = "unix://" + str(args.socket.resolve())
    config = root / "worker.toml"
    config.write_text(f"""default_platform = "linux/arm64"
[[workers]]
name = "local"
provider = "mac"
platform = "linux/arm64"
engine = {json.dumps(engine)}
slots = 1
""")
    # The central controller must never be able to schedule the real test engine.
    central = root / "controller.toml"
    central.write_text(config.read_text().replace(engine, "unix:///absent.sock"))
    env = {k: v for k, v in os.environ.items() if not k.startswith("BUILDPOOL_")}
    submit, worker = secrets.token_hex(32), secrets.token_hex(32)
    policy = root / "policy.json"
    endpoint = address()
    policy.write_text(
        json.dumps(
            {
                "listen": endpoint,
                "workers": [
                    {
                        "name": "studio",
                        "platform": "linux/arm64",
                        "slots": 1,
                        "submit_sha256": hashlib.sha256(submit.encode()).hexdigest(),
                        "worker_sha256": hashlib.sha256(worker.encode()).hexdigest(),
                    }
                ],
            }
        )
    )
    db = root / "queue.sqlite"
    admin = address()
    server = sp.Popen(
        [
            args.binary,
            "--config",
            central,
            "serve",
            "--workspace-root",
            root,
            "--database",
            db,
            "--listen",
            admin,
            "--pull-policy",
            policy,
        ],
        env=dict(env, BUILDPOOL_API_TOKEN=secrets.token_hex(32)),
    )
    stack.callback(stop, server)
    limit = time.monotonic() + 10
    while server.poll() is None and time.monotonic() < limit:
        try:
            with socket.create_connection(
                ("127.0.0.1", int(endpoint.split(":")[1])), timeout=1
            ):
                break
        except OSError:
            time.sleep(0.05)
    else:
        raise RuntimeError("controller did not start")
    conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    stack.callback(conn.close)
    local = [
        args.binary,
        "--config",
        config,
        "--state-dir",
        root / "local",
        "--dagger",
        args.dagger,
        "--server",
        "http://" + endpoint,
    ]

    def run(command, *options):
        proc = sp.Popen(
            [
                *local,
                "run",
                "--pull",
                "--fresh",
                "--source",
                source,
                "--image",
                IMAGE,
                "--cache",
                "sample=/warm",
                *options,
                "--",
                "sh",
                "-ec",
                command,
            ],
            stdout=sp.PIPE,
            env=dict(env, BUILDPOOL_SUBMIT_TOKEN=submit),
        )
        stack.callback(stop, proc)
        return proc

    def wait(job, status, process=None):
        limit = time.monotonic() + 60
        while time.monotonic() < limit:
            row = conn.execute(
                "SELECT status,finished_ms FROM jobs WHERE id=?", (job,)
            ).fetchone()
            if row and row[0] == status:
                return
            if process is not None and process.poll() is not None:
                raise RuntimeError(("submitter exited", process.returncode))
            if row and row[1] is not None:
                raise RuntimeError((job, status, row))
            time.sleep(0.1)
        raise TimeoutError((job, status))

    artifact = root / "export"
    first = run(
        "test ! -e .env && test -f input || exit 41; cp input product; "
        "cp input /warm/value; echo private-output",
        "--output",
        "product",
        "--out",
        artifact,
    )
    wait(1, "queued", first)
    (source / "input").write_text("edited")
    agent = sp.Popen(
        [*local, "worker", "--slot", "1"], env=dict(env, BUILDPOOL_WORKER_TOKEN=worker)
    )
    stack.callback(stop, agent)
    stdout, _ = first.communicate(timeout=180)
    if (
        first.returncode
        or stdout.strip() != b"private-output"
        or artifact.read_text() != "original"
    ):
        raise RuntimeError(("snapshot or export failed", first.returncode, stdout))
    spec, request, result, name = conn.execute(
        "SELECT spec,request,result,worker FROM jobs WHERE id=1"
    ).fetchone()
    if name != "pull:studio" or any(
        s in spec + request + result for s in (str(source), "private-output", "product")
    ):
        raise RuntimeError("unexpected placement or disclosure")
    print("Filtered snapshot, local export and metadata isolation passed", flush=True)
    second = run(
        "sleep 90; echo late > product", "--output", "product", "--out", root / "late"
    )
    wait(2, "running", second)
    deadline = time.monotonic() + 30
    while not (root / "local" / "local.1.unclean").exists():
        if time.monotonic() >= deadline or second.poll() is not None:
            raise RuntimeError("second job never entered the Dagger session")
        time.sleep(0.05)
    second.send_signal(signal.SIGINT)
    if second.wait(timeout=20) != 130:
        raise RuntimeError("submitter cancellation failed")
    wait(2, "cancelled")
    third = run(
        'test "$(cat /warm/value)" = original && test "$(cat input)" = edited || exit 42'
    )
    if (
        third.wait(timeout=90)
        or (root / "late").exists()
        or conn.execute("SELECT count(*) FROM leases").fetchone()[0]
    ):
        raise RuntimeError("slot recovery, cache reuse or cancellation failed")
    print("Cancellation, slot recovery and worktree cache reuse passed", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("dagger", type=Path)
    parser.add_argument("socket", type=Path)
    options = parser.parse_args()
    if not options.socket.is_socket():
        parser.error("a dedicated Dagger socket is required")
    with tempfile.TemporaryDirectory() as tmp, ExitStack() as resources:
        check(options, Path(tmp).resolve(), resources)
