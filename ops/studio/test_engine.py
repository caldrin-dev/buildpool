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
    "container inspect")
        test -e "$STATE" || exit 1
        if [[ $4 == *State.Running* ]]; then echo "${RUNNING:-true}"; elif [[ $3 == -f ]]; then cat "$STATE"; fi ;;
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

    def linux(self, name, bootstrap):
        """Run one function of linux.sh against a bootstrap."""
        script = "".join(map(function, ("check_engine_options", "engine_script", "reapply_script"))) + name
        return subprocess.run(["/bin/bash", "-euc", f'bootstrap="$1"\n{script}', "bash", str(bootstrap)],
                              cwd=REPOSITORY, capture_output=True, text=True, check=False)

    def changed_bootstrap(self, old, new):
        self.assertIn(old, BOOTSTRAP)
        copy = self.work / "bootstrap.sh"
        copy.write_text(BOOTSTRAP.replace(old, new, 1))
        return copy

    def reapply(self, broken="", running=True, bootstrap="ops/worker/bootstrap.sh"):
        """Run what linux.sh sends to an existing VM, with its two guest paths moved below the test."""
        built = self.linux("reapply_script", bootstrap)
        self.assertEqual(built.returncode, 0, built.stderr)
        script = built.stdout
        for path in ("/etc/systemd/system", "/var/lib/buildpool-engine"):
            script = script.replace(path, str(self.work))
        (self.work / "docker.service.d").mkdir(exist_ok=True)
        self.calls.write_text("")
        env = {"PATH": f"{self.work}:/usr/bin:/bin", "CALLS": str(self.calls), "STATE": str(self.state),
               "BROKEN": broken, "RUNNING": str(running).lower()}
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

    def test_a_changed_definition_replaces_the_engine(self):
        for old, new in (("engine:v", "engine:changed-v"), ("--tmpfs /var/lib/cni", "--tmpfs /var/lib/other")):
            with self.subTest(new=new):
                self.assertEqual(self.reapply()[0].returncode, 0)
                result, calls = self.reapply(bootstrap=self.changed_bootstrap(old, new))
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(self.docker_verbs(calls), ["pull", "stop", "rm", "run"])
                self.assertIn(new, calls[-1])

    def test_a_retry_recovers_from_a_failed_run(self):
        self.state.write_text("\n")
        result, calls = self.reapply("run")
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(self.docker_verbs(calls), ["pull", "stop", "rm", "run"])
        result, calls = self.reapply()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.docker_verbs(calls), ["pull", "run"])

    def test_only_a_stopped_engine_loses_its_socket_before_it_starts(self):
        self.assertEqual(self.reapply()[0].returncode, 0)
        socket = self.work / "engine.sock"
        for running in (True, False):
            with self.subTest(running=running):
                socket.touch()
                result, calls = self.reapply(running=running)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(self.docker_verbs(calls), ["start"])
                self.assertEqual(socket.exists(), running)

    def test_a_failed_state_check_keeps_the_socket(self):
        self.assertEqual(self.reapply()[0].returncode, 0)
        docker = self.work / "docker"
        docker.write_text(DOCKER.replace('echo "${RUNNING:-true}"', "exit 1"))
        socket = self.work / "engine.sock"
        socket.touch()
        result, calls = self.reapply()
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(self.docker_verbs(calls), [])
        self.assertTrue(socket.exists())

    def test_a_bootstrap_without_the_docker_stop_limit_is_refused(self):
        for old, new in (("docker.service.d/buildpool.conf <<", "docker.service.d/renamed.conf <<"),
                         ("cat >/etc/systemd/system/docker.service.d/", "tee /etc/systemd/system/docker.service.d/"),
                         ("TimeoutStopSec=150\n", "")):
            with self.subTest(old=old, new=new):
                result = self.linux("reapply_script", self.changed_bootstrap(old, new))
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(result.stdout, "")

    def test_an_engine_option_outside_the_assignment_is_refused(self):
        self.assertEqual(self.linux("check_engine_options", "ops/worker/bootstrap.sh").returncode, 0)
        for added in ("engine_options+=(--init)", "engine_options[9]=--init", "engine_options[0]+=x"):
            with self.subTest(added=added):
                bootstrap = self.changed_bootstrap("\nengine_options=(", f"\n  {added}\nengine_options=(")
                self.assertNotEqual(self.linux("check_engine_options", bootstrap).returncode, 0)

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

    def test_linux_sh_checks_both_bootstrap_extracts_before_it_touches_the_vm(self):
        before, existing = LINUX.split('\nif test -e "$profile"; then\n')
        self.assertTrue(before.endswith("\ncheck_engine_options"))
        built = existing.index("\n    script=$(reapply_script)\n")
        self.assertLess(built, existing.index("colima "))
        self.assertLess(built, existing.index('"${vm[@]}"'))

    def test_linux_sh_checks_the_reapply_syntax_before_it_runs_it(self):
        self.assertIn("""printf '%s\\n' "$script" | "${vm[@]}" """
                      """'cat > reapply.sh && bash -n reapply.sh && sudo bash reapply.sh'\n""", LINUX)

    def test_a_dns_restart_stops_the_engine_in_order(self):
        restarts = re.findall(r"docker restart .*", (HERE / "guest-dns.sh").read_text())
        self.assertEqual(restarts, [f'docker restart -t {STOP_SECONDS} "$engine" >/dev/null'])


if __name__ == "__main__":
    unittest.main()
