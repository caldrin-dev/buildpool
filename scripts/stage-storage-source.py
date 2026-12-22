"""Stage a Git commit, its trees, and its unique blobs for a Buildpool storage job."""

import argparse
import re
import subprocess
from pathlib import Path

GIT = ["git", "--no-replace-objects"]
OBJECT_ID = re.compile(r"[0-9a-f]{40}")


def write_blobs(blobs, directory):
    with subprocess.Popen(GIT + ["cat-file", "--batch"], stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE) as git:
        try:
            for oid in sorted(blobs):
                git.stdin.write(f"{oid}\n".encode())
                git.stdin.flush()
                name, kind, length = git.stdout.readline().decode("ascii").split()
                if name != oid or kind != "blob":
                    raise ValueError(f"{oid} is not an available Git blob")
                remaining = int(length)
                with (directory / oid).open("xb") as output:
                    while remaining:
                        data = git.stdout.read(min(remaining, 1024 * 1024))
                        if not data:
                            raise ValueError(f"truncated Git blob {oid}")
                        output.write(data)
                        remaining -= len(data)
                if git.stdout.read(1) != b"\n":
                    raise ValueError(f"missing Git batch delimiter after {oid}")
        finally:
            git.stdin.close()
            git.stdout.close()
        if git.wait():
            raise ValueError("git cat-file failed")


def stage(revision, directory):
    if not OBJECT_ID.fullmatch(revision):
        raise ValueError("revision must be a full lowercase Git SHA-1")
    kind = subprocess.check_output(GIT + ["cat-file", "-t", revision], text=True).strip()
    if kind != "commit":
        raise ValueError("revision must be a commit")
    root = subprocess.check_output(GIT + ["rev-parse", f"{revision}^{{tree}}"], text=True).strip()
    entries = subprocess.check_output(
        GIT + ["ls-tree", "-r", "-t", "--format=%(objecttype) %(objectname)", root], text=True,
    )
    trees = {revision, root}
    blobs = set()
    for entry in entries.splitlines():
        kind, oid = entry.split()
        if kind == "tree":
            trees.add(oid)
        elif kind == "blob":
            blobs.add(oid)
    directory.mkdir()
    blob_directory = directory / "blobs"
    blob_directory.mkdir()
    with (directory / "trees.pack").open("xb") as pack:
        subprocess.run(GIT + ["pack-objects", "--stdout"], check=True, stdout=pack,
                       input="".join(f"{oid}\n" for oid in sorted(trees)).encode())
    write_blobs(blobs, blob_directory)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("revision", help="full SHA-1 of the commit")
    parser.add_argument("directory", type=Path, help="new directory for trees.pack and blobs/")
    arguments = parser.parse_args()
    stage(arguments.revision, arguments.directory)
