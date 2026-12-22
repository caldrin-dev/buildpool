"""Exercise two disposable macOS guests on an isolated controller."""
import argparse
import json
import os
import secrets
import socket
import subprocess as sp
import tempfile
import time
from pathlib import Path

CONFIG = '''default_platform = "darwin/arm64"
source_scoped_caches = ["target"]
[[workers]]
name = "studio-macos"
provider = "mac"
platform = "darwin/arm64"
engine = "tart://buildpool-golden-gate"
slots = 2
'''
BASE = "buildpool-golden-gate"


def check(binary, root):
    source = root / "checkout"
    source.mkdir()
    (source / "test.swift").write_text('print("native Swift")\n')
    (source / ".env").write_text("private")
    (source / ".gitignore").write_text("ignored\n")
    (source / "ignored").write_text("private")
    (root / "config.toml").write_text(CONFIG)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        address = f"127.0.0.1:{sock.getsockname()[1]}"
    env = dict(os.environ, BUILDPOOL_API_TOKEN=secrets.token_hex(32))
    env.pop("BUILDPOOL_SERVER", None)
    server = sp.Popen([binary, "--config", root / "config.toml", "serve", "--listen", address,
                       "--workspace-root", source, "--database", root / "controller.sqlite"],
                      env=env)

    def cli(*args, **kwargs):
        return sp.check_output([binary, "--server", "http://" + address, *args],
                               env=env, text=True, timeout=360, **kwargs).strip()

    def wait(job, status):
        for _ in range(180):
            state = json.loads(cli("jobs", "show", job))
            if state["status"] == status:
                return state
            if state["finished_ms"] is not None:
                raise RuntimeError(state)
            time.sleep(1)
        raise TimeoutError(job)

    try:
        for _ in range(50):
            if server.poll() is not None:
                raise RuntimeError("controller exited")
            try:
                cli("jobs", "list", stderr=sp.DEVNULL)
                break
            except sp.CalledProcessError:
                time.sleep(.2)
        common = ["run", "--source", source, "--image", BASE, "--fresh",
                  "--timeout-seconds", "300", "--cache", "data=/workspace/data"]
        one = cli(*common, "--detach", "--output", "report", "--out", source / "export",
                  "--env", "SAMPLE=hello $USER *", "--", "/bin/sh", "-ec", """
            test ! -e .env && test ! -e ignored || exit 40
            test "$SAMPLE" = 'hello $USER *'
            test "$(uname -m)" = arm64
            test "$(sysctl -n hw.ncpu)" = 6
            test "$(sysctl -n hw.memsize)" = 17179869184
            if curl -fsS --connect-timeout 3 https://example.com; then exit 41; fi
            swift test.swift > report
            xcodebuild -version >> report
            sw_vers >> report
            echo warm > data/marker
        """)
        first = wait(one, "running")
        two = cli(*common, "--detach", "--", "/bin/sleep", "180")
        second = wait(two, "running")
        assert first["slot"] != second["slot"]
        print("Concurrent leases", first["slot"], second["slot"], flush=True)
        wait(one, "succeeded")
        report = (source / "export").read_text()
        print(report, flush=True)
        assert "native Swift" in report and "Xcode 27.2" in report
        cli("jobs", "cancel", two)
        wait(two, "cancelled")
        assert cli(*common, "--", "/bin/cat", "data/marker") == "warm"
        print("Cache reuse and cancellation passed", flush=True)
    finally:
        server.terminate()
        server.wait(timeout=60)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        check(args.binary.resolve(strict=True), Path(tmp).resolve())
