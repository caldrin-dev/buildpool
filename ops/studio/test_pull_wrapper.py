"""The pull-agent wrapper and the engine check, run as processes."""
import re
import shutil
import socket
import subprocess
import tempfile
import time
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent


class PullWrapper(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.work = Path(work.name)
        # A Colima home of this test only, never the Studio's.
        self.colima_home = self.work / "colima"
        (self.colima_home / "other").mkdir(parents=True)
        (self.colima_home / "other/colima.yaml").write_text("")

    def test_wrapper_engine_runs_the_profile_and_container_install_chose(self):
        home = self.work / "home"
        root = home / ".local/state/buildpool-ohio"
        root.mkdir(parents=True)
        (root / "controller-url").write_text("https://controller.example.ts.net")
        for script in ("guest-dns.sh", "engine-check.sh"):
            (root / script).write_text(script + "\n")
        stubs = self.work / "stubs"
        stubs.mkdir()
        log = self.work / "calls"
        # colima reports the profile stopped; ssh records its argv and the script it got on stdin.
        # colima notes whether the stale socket from an earlier run is still there; ssh -N creates the file a
        # forward leaves behind.
        sock = root / "engine.sock"
        sock.touch()
        ssh = 'test "$1" = -F && case " $* " in *" -N "*) touch "$SOCK" ;; esac\nsed "s/^/  stdin: /" >>"$CALLS"'
        colima = 'test -e "$SOCK" && echo "  stale socket still there" >>"$CALLS"\ntest "$1" != status'
        for tool, body in (("colima", colima), ("ssh", ssh)):
            (stubs / tool).write_text(f'#!/bin/bash\nprintf "{tool} %s\\n" "$*" >>"$CALLS"\n{body}\n')
            (stubs / tool).chmod(0o755)
        env = {"HOME": str(home), "PATH": f"{stubs}:/usr/bin:/bin", "COLIMA_HOME": str(self.colima_home),
               "CALLS": str(log), "SOCK": str(sock)}

        def run(*argv):
            log.unlink(missing_ok=True)
            sock.touch()
            return subprocess.run(["/bin/bash", HERE / "pull-agent.sh", *argv], capture_output=True, text=True,
                                  env=env, stdin=subprocess.DEVNULL, check=False)

        result = run("--agent", "linux", "engine", "other", "dagger-engine")
        self.assertEqual(result.returncode, 0, result.stderr)
        ssh = ["ssh -F", f"{self.colima_home}/_lima/colima-other/ssh.config -S none -o ControlMaster=no -o BatchMode=yes -o ConnectTimeout=15"]
        prefix = " ".join(ssh)
        self.assertFalse(sock.exists(), "the engine agent leaves no stale socket behind")
        self.assertEqual(log.read_text().splitlines(), [
            "colima status -p other", "colima start other --activate=false",
            f"{prefix} lima-colima-other sudo /bin/bash -s -- dagger-engine", "  stdin: guest-dns.sh",
            f"{prefix} lima-colima-other /bin/bash -s -- dagger-engine", "  stdin: engine-check.sh",
            (f"{prefix} -o ExitOnForwardFailure=yes -o StreamLocalBindUnlink=yes -o ServerAliveInterval=15 "
             f"-o ServerAliveCountMax=3 -N -L {root}/engine.sock:/var/lib/buildpool-engine/engine.sock "
             "lima-colima-other")])
        for argv, code in [(["--agent", "linux", "engine", "../x", "c"], 2), (["--agent", "linux", "engine", "p"], 2),
                           (["--agent", "linux", "engine", "p", "a b"], 2), (["--agent", "macos", "engine", "p", "c"], 2),
                           (["engine", "-p", "c"], 2), (["engine", "missing", "c"], 1)]:
            with self.subTest(argv=argv):
                result = run(*argv)
                self.assertEqual(result.returncode, code, result.stderr)
                self.assertFalse(log.exists(), "refused before touching Colima")

    def slot(self, script, wait="2"):
        """A Linux slot with a Keychain worker token, an agent binary stub and no engine socket yet."""
        # A short path: a Unix socket path is limited to about 100 bytes.
        short = tempfile.TemporaryDirectory(dir="/tmp")
        self.addCleanup(short.cleanup)
        home = Path(short.name) / "h"
        root = home / ".local/state/buildpool-ohio"
        keychains = home / "Library/Keychains"
        keychains.mkdir(parents=True)
        root.mkdir(parents=True)
        (root / "controller-url").write_text("https://controller.example.ts.net")
        agent = root / "buildpool"
        agent.write_text("#!/bin/bash\n" + script)
        agent.chmod(0o755)
        keychain = keychains / "login.keychain-db"
        self.addCleanup(self.cleanup_keychain, keychain)
        user = subprocess.run(["/usr/bin/id", "-un"], capture_output=True, text=True, check=True).stdout.strip()
        subprocess.run(["/usr/bin/security", "create-keychain", "-p", "x", str(keychain)], check=True, capture_output=True)
        self.forget_keychain(keychain)
        subprocess.run(["/usr/bin/security", "add-generic-password", "-s", "dev.buildpool.ohio.worker", "-a", user,
                        "-w", "worker-secret", str(keychain)], check=True, capture_output=True)
        env = {"HOME": str(home), "PATH": "/usr/bin:/bin", "PULL_ENGINE_WAIT": wait}
        return root / "engine.sock", lambda: subprocess.Popen(["/bin/bash", HERE / "pull-agent.sh", "worker", "1"],
                                                              env=env, stderr=subprocess.PIPE, text=True)

    @staticmethod
    def listen(path):
        server = socket.socket(socket.AF_UNIX)
        server.bind(str(path))
        server.listen()
        return server

    def test_slot_does_not_take_a_stale_socket_for_a_live_engine(self):
        ran = self.work / "ran"
        path, start = self.slot(f'touch "{ran}"\n')
        self.listen(path).close()
        self.assertTrue(path.exists())
        slot = start()
        _, err = slot.communicate(timeout=30)
        self.assertEqual(slot.returncode, 1, err)
        self.assertIn("no engine at", err)
        self.assertFalse(ran.exists(), "no worker may lease without a connectable engine")

    def test_slot_waits_for_a_connectable_socket_then_runs_the_worker(self):
        out = self.work / "argv"
        path, start = self.slot(f'printf "%s\\n" "$@" "token=$BUILDPOOL_WORKER_TOKEN" >"{out}"\n', wait="20")
        slot = start()
        time.sleep(1)
        self.assertIsNone(slot.poll(), "a slow engine start is waited for, not a crash")
        server = self.listen(path)
        self.addCleanup(server.close)
        _, err = slot.communicate(timeout=30)
        self.assertEqual(slot.returncode, 0, err)
        self.assertEqual(out.read_text().splitlines()[-3:], ["--slot", "1", "token=worker-secret"])

    @staticmethod
    def wait_for(path):
        deadline = time.monotonic() + 20
        while not (path.exists() and path.read_text().endswith("\n")) and time.monotonic() < deadline:
            time.sleep(0.05)
        return path.read_text().split()

    def test_slot_becomes_the_worker_and_leaves_it_alone_when_the_engine_stops_accepting(self):
        marks = self.work / "marks"
        path, start = self.slot(f'echo "up $$" >>"{marks}"\n'
                                'while [ ! -e "$(dirname "$0")/finish" ]; do sleep 0.1; done\nexit 3\n')
        server = self.listen(path)
        slot = start()
        # exec: the worker is the slot's own process, so nothing supervises it or can stop it on an engine blip.
        self.assertEqual(self.wait_for(marks), ["up", str(slot.pid)])
        server.close()
        self.assertIsNone(slot.poll(), "an engine blip does not stop a running worker")
        (path.parent / "finish").touch()
        _, err = slot.communicate(timeout=30)
        self.assertEqual(slot.returncode, 3, "the worker's exit code passes through")
        self.assertNotIn("stopping the worker", err)

    def test_slot_hands_sigterm_to_the_worker_and_passes_its_exit_code_through(self):
        marks = self.work / "marks"
        path, start = self.slot(f'trap \'echo term >>"{marks}"; exit 7\' TERM\necho "up $$" >>"{marks}"\n'
                                'while :; do sleep 0.1; done\n')
        server = self.listen(path)
        self.addCleanup(server.close)
        slot = start()
        self.assertEqual(self.wait_for(marks), ["up", str(slot.pid)], "the worker is the slot's own process")
        slot.terminate()
        slot.communicate(timeout=30)
        self.assertEqual(slot.returncode, 7, "the worker's exit code on TERM passes through")
        self.assertEqual(marks.read_text().split(), ["up", str(slot.pid), "term"])

    def test_engine_check_pins_the_bootstrap_engine_image_and_needs_a_container(self):
        check = (HERE / "pull-engine-check.sh").read_text()
        pin = re.search(r"^ENGINE_IMAGE='[^']*@(sha256:[0-9a-f]{64})'$",
                        (HERE.parents[1] / "ops/worker/bootstrap.sh").read_text(), re.MULTILINE)
        self.assertIsNotNone(pin)
        self.assertEqual(re.findall(r"sha256:[0-9a-f]{64}", check), [pin.group(1)])
        script = ["/bin/bash", HERE / "pull-engine-check.sh"]
        result = subprocess.run(script, capture_output=True, text=True, stdin=subprocess.DEVNULL, check=False)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("engine container name", result.stderr)
        for mounts, code in [("1 2 0:1 / / rw - ext4 /dev/vda1 rw\n", 0),
                             ("1 2 0:1 / / rw - ext4 /dev/vda1 rw\n3 1 0:2 / /x rw - virtiofs m rw\n", 1), ("", 1)]:
            with self.subTest(mounts=mounts):
                result = subprocess.run([*script, "--check-mounts"], input=mounts, capture_output=True, text=True,
                                        check=False)
                self.assertEqual(result.returncode, code)

    def test_wrapper_rejects_bad_arguments_before_reading_credentials(self):
        root = self.work / "home/.local/state/buildpool-ohio"
        root.mkdir(parents=True)
        rows = [(["run", "--", "true"], False), (["--agent", "other", "run"], True),
                (["run", "--server=x", "--", "true"], True), (["worker", "0"], True),
                (["--agent", "aws", "worker", "1", "2"], True), (["status"], True),
                (["logs", "--state-dir=x", "7"], True), (["watch", "--server", "x", "7"], True),
                (["cancel", "--server=x", "7"], True), (["cancel", "--state-dir=x", "7"], True)]
        for argv, url in rows:
            with self.subTest(argv=argv):
                if url:
                    (root / "controller-url").write_text("https://controller.example.ts.net")
                result = subprocess.run(["/bin/bash", HERE / "pull-agent.sh", *argv], capture_output=True,
                                        env={"HOME": str(self.work / "home"), "PATH": "/usr/bin:/bin"}, check=False)
                self.assertEqual(result.returncode, 2 if url else 1, result.stderr)

    @staticmethod
    def search_list():
        out = subprocess.run(["/usr/bin/security", "list-keychains", "-d", "user"],
                             capture_output=True, text=True, check=True).stdout
        return [line.strip().strip('"') for line in out.splitlines() if line.strip()]

    @classmethod
    def forget_keychain(cls, keychain):
        """Drop only this keychain from the current search list, never restoring a stale snapshot."""
        own = {str(keychain), str(keychain.resolve())}
        kept = [path for path in cls.search_list() if path not in own and str(Path(path).resolve()) not in own]
        subprocess.run(["/usr/bin/security", "list-keychains", "-d", "user", "-s", *kept],
                       capture_output=True, check=True)
        return own

    def cleanup_keychain(self, keychain):
        own = self.forget_keychain(keychain)
        subprocess.run(["/usr/bin/security", "delete-keychain", str(keychain)], capture_output=True, check=False)
        self.assertFalse(own & set(self.search_list()))

    def test_wrapper_runs_job_commands_with_the_fixed_agent_configuration(self):
        home = self.work / "home"
        root = home / ".local/state/buildpool-ohio"
        keychains = home / "Library/Keychains"
        keychains.mkdir(parents=True)
        root.mkdir(parents=True)
        (root / "controller-url").write_text("https://controller.example.ts.net")
        stub = root / "buildpool"
        stub.write_text('#!/bin/bash\nprintf "%s\\n" "$@" "token=$BUILDPOOL_SUBMIT_TOKEN" '
                        '"server=${BUILDPOOL_SERVER-unset}" >"$STUB_OUT"\n')
        stub.chmod(0o755)
        keychain = keychains / "login.keychain-db"
        self.addCleanup(self.cleanup_keychain, keychain)
        user = subprocess.run(["/usr/bin/id", "-un"], capture_output=True, text=True, check=True).stdout.strip()
        for command in (["create-keychain", "-p", "x", str(keychain)],
                        ["add-generic-password", "-s", "dev.buildpool.ohio.macos.submit", "-a", user, "-w",
                         "submit-secret", str(keychain)]):
            subprocess.run(["/usr/bin/security", *command], check=True, capture_output=True)
            if command[0] == "create-keychain":
                # The wrapper passes the keychain path explicitly, so it never needs the search list.
                self.forget_keychain(keychain)
        out = self.work / "argv"
        env = {"HOME": str(home), "PATH": "/usr/bin:/bin", "STUB_OUT": str(out), "BUILDPOOL_SERVER": "https://other"}
        fixed = ["--server", "https://controller.example.ts.net", "--config", str(root / "macos/worker.toml"),
                 "--state-dir", str(root / "macos/state"), "--dagger",
                 str(home / "Library/Application Support/Buildpool/bin/dagger")]
        tail = ["token=submit-secret", "server=unset"]
        rows = [(["logs", "--follow", "7"], ["logs", "--pull", "--follow", "7"]),
                (["watch", "7"], ["jobs", "watch", "--pull", "7"]),
                (["watch", "--json", "7"], ["jobs", "watch", "--pull", "--json", "7"]),
                (["cancel", "7"], ["jobs", "cancel", "--pull", "7"]),
                (["run", "--", "make", "--config=x"], ["run", "--pull", "--", "make", "--config=x"])]
        for argv, expected in rows:
            with self.subTest(argv=argv):
                out.unlink(missing_ok=True)
                result = subprocess.run(["/bin/bash", HERE / "pull-agent.sh", "--agent", "macos", *argv],
                                        capture_output=True, env=env, check=False)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(out.read_text().splitlines(), [*fixed, *expected, *tail])
        subprocess.run(["/usr/bin/security", "add-generic-password", "-s", "dev.buildpool.ohio.aws.submit", "-a", user,
                        "-w", "aws-secret", str(keychain)], check=True, capture_output=True)
        out.unlink(missing_ok=True)
        result = subprocess.run(["/bin/bash", HERE / "pull-agent.sh", "--agent", "aws", "logs", "7"],
                                capture_output=True, env=env, check=False)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(out.read_text().splitlines(), [*fixed[:3], str(root / "aws/worker.toml"), "--state-dir",
                                                       str(root / "aws/state"), *fixed[6:], "logs", "--pull", "7",
                                                       "token=aws-secret", "server=unset"])
        # Usage and Keychain failures: no Keychain item exists under this HOME, so any read would fail.
        bare = self.work / "bare"
        (bare / ".local/state/buildpool-ohio").mkdir(parents=True)
        (bare / ".local/state/buildpool-ohio/controller-url").write_text("https://controller.example.ts.net")
        shutil.copy(stub, bare / ".local/state/buildpool-ohio/buildpool")
        bare_env = dict(env, HOME=str(bare))
        usage = [(["logs", "-h"], ["logs", "--pull", "-h"]), (["watch", "--help"], ["jobs", "watch", "--pull", "--help"]),
                 (["logs"], ["logs", "--pull"]), (["cancel"], ["jobs", "cancel", "--pull"])]
        for argv, expected in usage:
            with self.subTest(argv=argv):
                out.unlink(missing_ok=True)
                result = subprocess.run(["/bin/bash", HERE / "pull-agent.sh", "--agent", "macos", *argv],
                                        capture_output=True, env=bare_env, check=False)
                self.assertEqual(result.returncode, 0, result.stderr)
                lines = out.read_text().splitlines()
                self.assertEqual(lines[-len(expected) - 2:], [*expected, "token=", "server=unset"])
        for argv in (["logs", "7"], ["run", "--", "true"]):
            with self.subTest(argv=argv):
                out.unlink(missing_ok=True)
                result = subprocess.run(["/bin/bash", HERE / "pull-agent.sh", "--agent", "macos", *argv],
                                        capture_output=True, env=bare_env, check=False)
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse(out.exists(), "a Keychain failure must not exec the CLI")
        for command in ("logs", "watch", "cancel"):
            for option in (["--server", "x"], ["--server=x"], ["--config=x"], ["--state-dir", "x"], ["--state-dir=x"],
                           ["--dagger=x"], ["--", "--server"]):
                with self.subTest(command=command, option=option):
                    out.unlink(missing_ok=True)
                    result = subprocess.run(["/bin/bash", HERE / "pull-agent.sh", "--agent", "macos", command,
                                             *option, "7"], capture_output=True, env=env, check=False)
                    self.assertEqual(result.returncode, 2, result.stderr)
                    self.assertFalse(out.exists())

