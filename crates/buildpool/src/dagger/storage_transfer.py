"""Trusted worker-side transport. The job only receives the checked-out tree."""

import json
import os
import resource
import shutil
import subprocess
import sys
import tempfile
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

MAX_PACK = 100 * 1024 * 1024
MAX_TREE = 512 * 1024 * 1024
MAX_ARTIFACT = 1024 * 1024 * 1024
MAX_CACHE = 2 * 1024 * 1024 * 1024
MAX_ENTRIES = 100_000
MAX_ENTRY_BYTES = 16 * 1024
MAX_BLOB = 100 * 1024 * 1024
GIT_DEADLINE = 90
FETCHERS = 8
SOURCE = Path("/transfer/workspace")
ARTIFACT = Path("/artifact")
CACHE = Path("/blobs")


def curl(url, *args, credentials=None):
    # Keep the signed URL out of process arguments and curl diagnostics.
    config = {"url": url}
    if credentials is not None:
        config.update({
            "aws-sigv4": f"aws:amz:{credentials['region']}:s3",
            "user": f"{credentials['access']}:{credentials['secret']}",
            "header": f"x-amz-security-token: {credentials['token']}",
        })
        args = (*args, "--header", "x-amz-content-sha256: UNSIGNED-PAYLOAD")
    response = subprocess.run(
        ["curl", "--disable", "--config", "-", "--fail", "--silent",
         "--proto", "=https", "--connect-timeout", "15", "--write-out", "%{http_code}", *args],
        input="".join(f"{key} = {json.dumps(value)}\n" for key, value in config.items()).encode(),
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        check=True,
    )
    status = response.stdout
    if len(status) != 3 or not status.isdigit() or not status.startswith(b"2"):
        raise subprocess.CalledProcessError(22, response.args, output=status)


def report_transfer_error(error):
    status = error.stdout or b""
    if len(status) == 3 and status.isdigit():
        print(json.dumps({"curl_status": error.returncode, "http_status": int(status)}))


def git_environment(alternates):
    environment = {"PATH": os.defpath, "GIT_CONFIG_NOSYSTEM": "1",
                   "GIT_CONFIG_GLOBAL": "/dev/null"}
    if alternates and CACHE.is_dir():
        environment["GIT_ALTERNATE_OBJECT_DIRECTORIES"] = str(CACHE)
    return environment


def git(store, *args, alternates=False, **options):
    return subprocess.run(
        ["git", "--no-replace-objects", "-C", store, *args],
        env=git_environment(alternates),
        stderr=subprocess.DEVNULL,
        timeout=GIT_DEADLINE,
        check=True,
        **options,
    )


def tree_entries(store, revision):
    # Plain ls-tree quotes names containing line breaks or tabs.
    files = Counter()
    command = ["git", "--no-replace-objects", "-C", store, "ls-tree", "-r", revision]
    with subprocess.Popen(command, env=git_environment(False),
                          stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as listing:
        try:
            for count in range(MAX_ENTRIES + 1):
                entry = listing.stdout.readline(MAX_ENTRY_BYTES + 1)
                if not entry:
                    break
                if count == MAX_ENTRIES or len(entry) > MAX_ENTRY_BYTES:
                    raise ValueError("source tree exceeds its enumeration limits")
                _, kind, oid = entry.split(b"\t", 1)[0].decode("ascii").split()
                if kind == "blob":
                    files[oid] += 1
            if listing.wait(timeout=GIT_DEADLINE):
                raise ValueError("could not enumerate the source tree")
        finally:
            if listing.poll() is None:
                listing.kill()
    return files


def blob_sizes(store, files):
    result = git(
        store, "cat-file", "--batch-check=%(objectname) %(objecttype) %(objectsize)",
        alternates=True, input="".join(f"{oid}\n" for oid in files).encode(),
        stdout=subprocess.PIPE,
    )
    for line in result.stdout.decode("ascii").splitlines():
        oid, kind, *size = line.split()
        if kind == "missing":
            yield oid, None
        elif kind == "blob":
            yield oid, int(size[0])
        else:
            raise ValueError("source tree references a non-blob object")


def fetch_blob(store, oid, credentials, limit):
    with tempfile.NamedTemporaryFile(dir=store) as raw:
        curl(f"{credentials['base']}/{oid}", "--max-filesize", str(max(1, limit)),
             "--output", raw.name, credentials=credentials)
        size = os.stat(raw.name).st_size
        if size > limit:
            raise ValueError("source tree exceeds the limit")
        # Git verifies the canonical object hash before it enters the shared cache.
        actual = git(store, "hash-object", "-w", "--no-filters", raw.name,
                     stdout=subprocess.PIPE).stdout.decode().strip()
        if actual != oid:
            raise ValueError("source blob does not match its object ID")
    directory, name = oid[:2], oid[2:]
    destination = CACHE / directory / name
    destination.parent.mkdir(exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=destination.parent, delete_on_close=False) as staged:
        with (store / "objects" / directory / name).open("rb") as verified:
            shutil.copyfileobj(verified, staged)
        staged.close()
        Path(staged.name).replace(destination)
    return size


def trim_cache():
    blobs = [(path.stat(), path) for path in CACHE.glob("??/*") if path.is_file()]
    total = sum(info.st_size for info, _ in blobs)
    if total <= MAX_CACHE:
        return
    for info, path in sorted(blobs, key=lambda entry: entry[0].st_mtime):
        path.unlink()
        total -= info.st_size
        if total <= MAX_CACHE:
            return


def materialize_blobs(store, files, credentials):
    trim_cache()
    reused = 0
    missing = []
    size = 0
    for oid, length in blob_sizes(store, files):
        if length is None:
            missing.append(oid)
        else:
            size += files[oid] * length
            cached = CACHE / oid[:2] / oid[2:]
            if cached.exists():
                # Each distinct object would otherwise need one raw blob fetch.
                reused += length
                os.utime(cached)
    if size > MAX_TREE:
        raise ValueError("source tree exceeds the limit")
    downloaded = 0
    if missing and credentials is None:
        raise ValueError("source pack is missing blobs")
    with ThreadPoolExecutor(max_workers=FETCHERS) as workers:
        for index in range(0, len(missing), FETCHERS):
            batch = missing[index:index + FETCHERS]
            transfers = {
                oid: workers.submit(fetch_blob, store, oid, credentials,
                                    min(MAX_BLOB, (MAX_TREE - size) // files[oid]))
                for oid in batch
            }
            for oid, transfer in transfers.items():
                length = transfer.result()
                downloaded += length
                size += files[oid] * length
            if size > MAX_TREE:
                raise ValueError("source tree exceeds the limit")
    return downloaded, len(files) - len(missing), len(missing), reused


def checkout(pack, revision, store, credentials, stats):
    git(store, "init", "--bare", "--object-format=sha1", stdout=subprocess.DEVNULL)
    with pack.open("rb") as incoming:
        git(store, "index-pack", "--stdin", "--threads=1",
            f"--max-input-size={MAX_PACK}", stdin=incoming, stdout=subprocess.DEVNULL)
    kind = git(store, "cat-file", "-t", revision, stdout=subprocess.PIPE).stdout.strip()
    if kind != b"commit":
        return 12
    # Bound expanded bytes before checkout and keep checkout semantics for
    # paths with export-ignore attributes.
    files = tree_entries(store, revision)
    downloaded, hits, misses, reused = materialize_blobs(store, files, credentials)
    SOURCE.mkdir(parents=True)
    git(store, "--work-tree", SOURCE, "read-tree", revision, alternates=True)
    git(store, "--work-tree", SOURCE, "checkout-index", "--all", alternates=True)
    for directory, directories, files in SOURCE.walk():
        for entry in directories + files:
            path = directory / entry
            if path.is_symlink() and not path.resolve().is_relative_to(SOURCE):
                return 14
    if credentials is not None:
        trim_cache()
        stats.update(bytes=stats["bytes"] + downloaded, hits=hits, misses=misses, reused_bytes=reused)
    return 0


def fetch(url, revision, credentials):
    with tempfile.TemporaryDirectory() as scratch:
        pack = Path(scratch) / "source.pack"
        try:
            curl(url, "--max-filesize", str(MAX_PACK), "--output", str(pack))
            if not 0 < pack.stat().st_size <= MAX_PACK:
                return 10
        except subprocess.CalledProcessError as error:
            report_transfer_error(error)
            return 10
        except OSError:
            return 10
        store = Path(scratch) / "git"
        store.mkdir()
        try:
            stats = {"bytes": pack.stat().st_size}
            code = checkout(pack, revision, store, credentials, stats)
            if code == 0:
                print(json.dumps(stats))
            return code
        except subprocess.CalledProcessError as error:
            report_transfer_error(error)
            return 11
        except (OSError, RuntimeError, ValueError, subprocess.TimeoutExpired):
            return 11


def publish(url):
    try:
        if not 0 < ARTIFACT.stat().st_size <= MAX_ARTIFACT:
            return 20
        curl(url, "--output", "/dev/null", "--header", "If-None-Match: *",
             "--header", "x-amz-server-side-encryption: AES256",
             "--upload-file", str(ARTIFACT))
    except subprocess.CalledProcessError as error:
        report_transfer_error(error)
        return 21
    except OSError:
        return 21
    return 0


if __name__ == "__main__":
    url = os.environ.pop("BUILDPOOL_STORAGE_URL")
    action = sys.argv[1]
    if action == "fetch":
        # Git resolves compressed objects before it can verify the checkout.
        # Bound allocations, temporary files, and CPU even for malformed packs.
        resource.setrlimit(resource.RLIMIT_AS, (1024**3, 1024**3))
        resource.setrlimit(resource.RLIMIT_FSIZE, (MAX_TREE, MAX_TREE))
        resource.setrlimit(resource.RLIMIT_CPU, (GIT_DEADLINE, GIT_DEADLINE))
        blob_credentials = json.loads(os.environ.pop("BUILDPOOL_BLOBS", "null"))
        sys.exit(fetch(url, sys.argv[2], blob_credentials))
    sys.exit(publish(url))
