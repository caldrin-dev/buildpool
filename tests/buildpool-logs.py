"""Exercise the CLI against an isolated, initially empty self-build controller."""

import json
import select
import subprocess
import sys
import time
from pathlib import Path

cli, image, source = sys.argv[1:]
Path(source).mkdir()


def read(*args):
    return json.loads(subprocess.check_output([cli, *args], timeout=10))


def trial():
    if read("jobs", "list"):
        raise RuntimeError("requires an empty test database")
    job = subprocess.Popen(
        [cli, "run", "--source", source, "--image", image, "--fresh", "--",
         "sh", "-ec", "echo early; sleep 5; printf 'late\\nlast\\n' >&2; exit 17"],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    try:
        deadline = time.monotonic() + 20
        while not read("jobs", "list"):
            if time.monotonic() >= deadline or job.poll() is not None:
                raise RuntimeError("job did not enter queue")
            time.sleep(0.1)
        follow = subprocess.Popen(
            [cli, "logs", "1", "--follow", "--json"], stdout=subprocess.PIPE,
        )
        try:
            if not select.select([follow.stdout], [], [], 120)[0]:
                raise TimeoutError("no live output")
            first = json.loads(follow.stdout.readline())
            if first["stream"] != "stdout" or first["text"] != "early\n":
                raise RuntimeError("unexpected first log", first)
            if read("jobs", "show", "1")["status"] != "running":
                raise RuntimeError("output arrived only after completion")
        finally:
            follow.terminate()
            follow.wait(timeout=5)
        resumed = subprocess.run(
            [cli, "logs", "1", "--json", "--follow", "--after", str(first["cursor"])],
            stdout=subprocess.PIPE, timeout=30, check=False,
        )
        entries = [json.loads(line) for line in resumed.stdout.splitlines()]
        if (resumed.returncode != 1
                or any(item["stream"] != "stderr" for item in entries)
                or "".join(item["text"] for item in entries) != "late\nlast\n"
                or entries[0]["cursor"] <= first["cursor"]):
            raise RuntimeError("resume, stream identity or status mismatch", resumed)
        failed = subprocess.run(
            [cli, "logs", "1", "--failed", "--json"],
            stdout=subprocess.PIPE, timeout=10, check=False,
        )
        if failed.returncode != 1 or [json.loads(line) for line in failed.stdout.splitlines()] != [first, *entries]:
            raise RuntimeError("short failure view must preserve event boundaries", failed)
        job.communicate(timeout=15)
        if job.returncode != 17:
            raise RuntimeError("command exit status lost", job.returncode)
        print("Live stdout, resumed stderr and job failure verified")
    finally:
        if job.poll() is None:
            job.terminate()
            job.wait(timeout=10)


if __name__ == "__main__":
    trial()
