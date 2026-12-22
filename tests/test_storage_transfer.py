import importlib.util
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
HELPER = ROOT / "crates/buildpool/src/dagger/storage_transfer.py"
SPEC = importlib.util.spec_from_file_location("storage_transfer", HELPER)
transfer = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(transfer)
curl_transfer = transfer.curl


class StorageTransferTest(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.repo = self.root / "repo"
        self.source = self.root / "workspace"
        self.cache = self.root / "cache"
        self.cache.mkdir()
        self.repo.mkdir()
        self.env = dict(os.environ, GIT_CONFIG_GLOBAL="/dev/null", GIT_CONFIG_NOSYSTEM="1")
        self.git("init", "-q", "--object-format=sha1")
        self.git("config", "user.name", "Buildpool fixture")
        self.git("config", "user.email", "fixture@example.invalid")
        self.enterContext(patch.multiple(transfer, SOURCE=self.source, CACHE=self.cache, curl=self.download))
        self.addCleanup(self.remove_source)
        self.requests = []

    def remove_source(self):
        if self.source.exists():
            shutil.rmtree(self.source)

    def git(self, *args):
        return subprocess.check_output(["git", "-C", str(self.repo), *args], env=self.env, text=True).strip()

    def stage(self, directory, contents):
        (self.repo / "stable").write_bytes(b"unchanged bytes\n")
        (self.repo / "value").write_bytes(contents)
        self.git("add", "stable", "value")
        self.git("commit", "-qm", "test revision")
        revision = self.git("rev-parse", "HEAD")
        destination = self.root / directory
        subprocess.run(
            [sys.executable, str(ROOT / "scripts/stage-storage-source.py"), revision, str(destination)],
            cwd=self.repo, env=self.env, check=True,
        )
        return revision, destination

    def download(self, url, *args, credentials=None):
        self.requests.append(url)
        shutil.copyfile(url, args[args.index("--output") + 1])

    def fetch(self, revision, stage):
        stdout = io.StringIO()
        with redirect_stdout(stdout):
            code = transfer.fetch(str(stage / "trees.pack"), revision, {"base": str(stage / "blobs")})
        return code, json.loads(stdout.getvalue()) if stdout.getvalue() else None

    def test_second_revision_downloads_only_changed_blobs(self):
        first, staged_first = self.stage("first", b"first\n")
        second, staged_second = self.stage("second", b"second\n")
        code, size = self.fetch(first, staged_first)
        self.assertEqual(code, 0)
        self.assertEqual((size["hits"], size["misses"]), (0, 2))
        self.assertEqual(size["reused_bytes"], 0)
        self.remove_source()
        self.requests.clear()
        code, size = self.fetch(second, staged_second)
        self.assertEqual(code, 0)
        self.assertEqual((size["hits"], size["misses"]), (1, 1))
        self.assertEqual(size["reused_bytes"], len(b"unchanged bytes\n"))
        self.assertEqual(self.requests, [
            str(staged_second / "trees.pack"),
            str(staged_second / "blobs" / self.git("rev-parse", "HEAD:value")),
        ])
        self.assertEqual((self.source / "stable").read_bytes(), b"unchanged bytes\n")
        self.assertEqual((self.source / "value").read_bytes(), b"second\n")

    def test_corrupted_blob_cannot_enter_the_shared_cache(self):
        revision, staged = self.stage("corrupt", b"expected\n")
        oid = self.git("rev-parse", "HEAD:value")
        (staged / "blobs" / oid).write_bytes(b"incorrect\n")
        code, stats = self.fetch(revision, staged)
        self.assertNotEqual(code, 0)
        self.assertIsNone(stats)
        self.assertFalse((self.cache / oid[:2] / oid[2:]).exists())
        self.assertFalse(self.source.exists())

    def test_oversized_tree_is_rejected_before_reading_blobs(self):
        revision, staged = self.stage("many-entries", b"changed\n")
        with patch.object(transfer, "MAX_ENTRIES", 1):
            code, stats = self.fetch(revision, staged)
        self.assertNotEqual(code, 0)
        self.assertIsNone(stats)
        self.assertEqual(self.requests, [str(staged / "trees.pack")])
        self.assertFalse(self.source.exists())

    def test_redirect_is_not_a_successful_artifact_upload(self):
        reply = subprocess.CompletedProcess(["curl"], 0, stdout=b"302")
        with (
            patch.object(transfer.subprocess, "run", return_value=reply),
            self.assertRaises(subprocess.CalledProcessError) as failure,
        ):
            curl_transfer("https://example.invalid/artifact", "--upload-file", "artifact")
        self.assertEqual(failure.exception.stdout, b"302")


if __name__ == "__main__":
    unittest.main()
