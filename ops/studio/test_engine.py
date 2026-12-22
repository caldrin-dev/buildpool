"""The Studio's Dagger engine definition, run against stubs: no VM and no Docker."""
import re
import subprocess
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPOSITORY = HERE.parents[1]
LINUX = (HERE / "linux.sh").read_text()
BOOTSTRAP = (REPOSITORY / "ops/worker/bootstrap.sh").read_text()
STOP_SECONDS = int(re.search(r"^engine_stop_seconds=(\d+)$", BOOTSTRAP, re.MULTILINE)[1])
LABEL = "buildpool.engine-definition="

# STATE holds the engine container's label while the container exists.
DOCKER = """#!/bin/bash
printf '%s\\n' "$*" >>"$CALLS"
if [[ $1 == "${BROKEN:-}" ]]; then exit 1; fi
case "$1 $2" in
    "container inspect") test -e "$STATE" || exit 1; if [[ $3 == -f ]]; then cat "$STATE"; fi ;;
    "rm "*) rm "$STATE" ;;
    "run "*) for arg; do case $arg in buildpool.engine-definition=*) echo "${arg#*=}" >"$STATE" ;; esac; done ;;
esac
"""


def function(name):
    return re.search(rf"^{name}\(\) \{{\n.*?^\}}\n", LINUX, re.MULTILINE | re.DOTALL)[0]


class Engine(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.work = Path(work.name)
        self.calls = self.work / "calls"
        self.state = self.work / "container"
        stubs = {"docker": DOCKER, "systemctl": '#!/bin/bash\necho "systemctl $*" >>"$CALLS"\n',
                 "getent": "#!/bin/bash\necho docker:x:999:\n",
                 "sha256sum": "#!/bin/bash\nexec /usr/bin/cksum\n"}
        for name, body in stubs.items():
            (self.work / name).write_text(body)
            (self.work / name).chmod(0o755)

    def reapply(self, broken=""):
        """Run what linux.sh sends to an existing VM, with its two guest paths moved below the test."""
        script = subprocess.run(
            ["/bin/bash", "-euc", "bootstrap=ops/worker/bootstrap.sh\n" + function("engine_script")
             + function("reapply_script") + "reapply_script"],
            cwd=REPOSITORY, capture_output=True, text=True, check=True).stdout
        for path in ("/etc/systemd/system", "/var/lib/buildpool-engine"):
            script = script.replace(path, str(self.work))
        (self.work / "docker.service.d").mkdir(exist_ok=True)
        self.calls.write_text("")
        env = {"PATH": f"{self.work}:/usr/bin:/bin", "CALLS": str(self.calls), "STATE": str(self.state),
               "BROKEN": broken}
        result = subprocess.run(["/bin/bash"], input=script, env=env, capture_output=True, text=True, check=False)
        return result, self.calls.read_text().splitlines()

    def docker_verbs(self, calls):
        return [call.split()[0] for call in calls if not call.startswith(("container ", "systemctl "))]

    def test_an_older_engine_is_stopped_in_order_and_replaced_on_its_cache(self):
        self.state.write_text("\n")  # A container from before the label.
        socket = self.work / "engine.sock"
        socket.touch()
        result, calls = self.reapply()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.docker_verbs(calls), ["pull", "stop", "rm", "run"])
        self.assertIn(f"stop -t {STOP_SECONDS} dagger-engine", calls)
        self.assertIn("rm dagger-engine", calls)  # Without -v or -f.
        self.assertFalse(socket.exists())
        run = f" {calls[-1]} "
        for option in (f"--stop-timeout {STOP_SECONDS}", "--tmpfs /var/lib/cni", "--tmpfs /var/lib/dagger/net",
                       "-v dagger-engine-cache:/var/lib/dagger", "--restart unless-stopped", f"--label {LABEL}"):
            self.assertIn(f" {option}", run)

        result, calls = self.reapply()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.docker_verbs(calls), ["start"], "an unchanged engine keeps running its jobs")

    def test_a_missing_engine_is_created(self):
        result, calls = self.reapply()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.docker_verbs(calls), ["pull", "run"])

    def test_a_failed_step_keeps_the_old_engine(self):
        for broken, verbs in (("pull", ["pull"]), ("stop", ["pull", "stop"])):
            with self.subTest(broken=broken):
                self.state.write_text("\n")
                result, calls = self.reapply(broken)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(self.docker_verbs(calls), verbs)

    def test_an_existing_vm_gets_the_longer_stop_limit_of_docker(self):
        result, calls = self.reapply()
        self.assertEqual(result.returncode, 0, result.stderr)
        unit = (self.work / "docker.service.d/buildpool.conf").read_text()
        # Docker waits 5 seconds longer than its slowest container.
        self.assertGreater(int(re.search(r"^TimeoutStopSec=(\d+)$", unit, re.MULTILINE)[1]), STOP_SECONDS + 5)
        self.assertEqual(calls[0], "systemctl daemon-reload")

    def test_linux_sh_creates_the_engine_only_through_the_shared_definition(self):
        self.assertNotIn("docker run -d", LINUX)
        self.assertEqual(len(re.findall(r"^ +engine_script$", LINUX, re.MULTILINE)), 2, "fresh setup and reapply")
        self.assertIn('reapply_script | "${vm[@]}" sudo bash -s\n', LINUX)

    def test_a_dns_restart_stops_the_engine_in_order(self):
        restarts = re.findall(r"docker restart .*", (HERE / "guest-dns.sh").read_text())
        self.assertEqual(restarts, [f'docker restart -t {STOP_SECONDS} "$engine" >/dev/null'])


if __name__ == "__main__":
    unittest.main()
