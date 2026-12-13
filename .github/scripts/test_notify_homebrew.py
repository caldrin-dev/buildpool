"""Exercise the Homebrew notifier with offline Warden and GitHub commands."""

import os
import subprocess
import tempfile
import unittest
from pathlib import Path


class NotifyHomebrewTest(unittest.TestCase):
    """Check the notifier at its command-line boundary."""

    def test_dispatch_uses_a_live_grant_only_for_the_new_tap(self) -> None:
        """Only reuse an active grant that covers the new repository and dispatch."""
        script = Path(__file__).resolve().parents[2] / "scripts/notify-homebrew"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name, body in {
                "gh": """
case "$1" in
  release) echo true ;;
  workflow) test "$GH_TOKEN" = fixture && echo "$*" ;;
  *) exit 1 ;;
esac
""",
                "warden": """
case "$1" in
  status) echo "$OFFER" ;;
  request) echo "$1 $2 $3" ;;
  github) test "$4" = caldrin-dev/homebrew-tap && echo fixture ;;
  *) exit 1 ;;
esac
""",
            }.items():
                command = root / name
                command.write_text("#!/bin/sh\n" + body)
                command.chmod(0o700)
            dispatch = "workflow run bump.yml --repo caldrin-dev/homebrew-tap --ref main"
            request = "request github caldrin-dev/homebrew-tap"
            for offer, expected in (
                ("caldrin-dev/homebrew-tap +actions:write  grant abc", [dispatch]),
                (
                    "example/repo, caldrin-dev/homebrew-tap +checks:read,actions:write  grant abc",
                    [dispatch],
                ),
                ("previous/homebrew-tap +actions:write  grant abc", [request, dispatch]),
                ("caldrin-dev/homebrew-tap-other +actions:write  grant abc", [request, dispatch]),
                ("caldrin-dev/homebrew-tap +actions:read  grant abc", [request, dispatch]),
                ("caldrin-dev/homebrew-tap +actions:write  request abc", [request, dispatch]),
            ):
                with self.subTest(offer=offer):
                    result = subprocess.run(
                        [script, "v1.0.0"],
                        capture_output=True,
                        text=True,
                        check=True,
                        env={
                            "PATH": directory + os.pathsep + os.defpath,
                            "OFFER": "  github token for " + offer,
                        },
                    )
                    self.assertEqual(result.stdout.splitlines(), expected)
