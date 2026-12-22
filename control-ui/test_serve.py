"""Tests for the HTTP boundary and stale controller observations."""

import json
import sqlite3
import threading
import unittest
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from serve import (
    DAY_MS,
    ConsoleServer,
    Controller,
    ObservationError,
    Observer,
    configuration,
    fetch,
    local_attempts,
    requested_window,
    valid_view,
)


@contextmanager
def serving(server):
    with server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            thread.join()


class GatewayTests(unittest.TestCase):
    def test_optional_local_history_is_identity_bound_and_numeric_only(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        database = root / "controller.sqlite"
        config = root / "control.toml"
        config.write_text(f"""[[controllers]]
label="Local"
url="https://other.example"
token_env="TOKEN"
local_history="{database}"
""")
        with self.assertRaises(ValueError):
            configuration(config, {"TOKEN": "secret"})
        job = {"id": 1, "submitted_ms": 10}
        snapshot = {"jobs": {"recent": [job]}, "controller_id": "ab", "observed_at_ms": 100}
        local_attempts(database, snapshot)
        self.assertFalse(database.exists())
        db = sqlite3.connect(database)
        self.addCleanup(db.close)
        db.executescript("""
            CREATE TABLE controller_state(key, value);
            INSERT INTO controller_state VALUES ('observer.id.v1', x'cd');
            CREATE TABLE jobs(id INTEGER PRIMARY KEY, submitted_ms, spec);
            INSERT INTO jobs VALUES (1, 10, '{"job":{"argv":["cargo","test","secret"]}}');
            CREATE TABLE attempts(job_id, number, finished_ms, record);
            INSERT INTO attempts VALUES (1, 1, 98,
                '{"private":"secret","timing":{"queue_ms":0,"export_ms":"secret","source_file_cache":true}}');
            INSERT INTO attempts VALUES (1, 2, 110, '{"timing":{"queue_ms":99}}');
        """)
        local_attempts(database, snapshot)
        self.assertNotIn("attempts", job)
        snapshot["controller_id"] = "cd"
        local_attempts(database, snapshot)
        self.assertEqual(job["attempts"], [{"number": 1, "timing": {"queue_ms": 0, "source_file_cache": True}}])
        self.assertEqual(job["operation"], "Cargo test")
        self.assertNotIn("secret", json.dumps(snapshot))
        job["attempts"] = []
        local_attempts(database, snapshot)
        self.assertEqual(job["attempts"], [])


    def test_saved_controller_view_survives_one_connection_failing(self):
        controllers = [Controller("Builds", "http://127.0.0.1:6000", "build-test"), Controller("CI", "https://ci.example.ts.net", "ci-test")]
        tick = 1
        samples = {
            ("Builds", "snapshot"): {"jobs": {"succeeded": 13}},
            ("CI", "snapshot"): {"jobs": {"succeeded": 29}},
            ("Builds", "telemetry"): {"workers": []},
            ("CI", "telemetry"): {"workers": [{"worker": "ci-4"}]},
        }

        def read(controller, resource, _start, _end):
            try:
                return samples[controller.label, resource]
            except KeyError:
                raise ObservationError("Controller is unreachable") from None

        observer = Observer(controllers, reader=read, clock=lambda: tick, wall_clock=lambda: tick * 1000)
        self.addCleanup(observer.close)
        self.assertEqual([view["status"] for view in observer.state(0, DAY_MS)["controllers"]], ["live", "live"])
        del samples["CI", "snapshot"], samples["CI", "telemetry"]
        samples["Builds", "snapshot"] = {"jobs": {"succeeded": 14}}
        self.assertEqual(observer.state(0, DAY_MS)["controllers"][0]["snapshot"]["jobs"]["succeeded"], 13)
        tick = 20
        builds, ci = observer.state(0, DAY_MS)["controllers"]
        self.assertEqual((builds["status"], builds["snapshot"]["jobs"]["succeeded"]), ("live", 14))
        self.assertEqual((ci["status"], ci["snapshot"]["jobs"]["succeeded"], ci["observed_at_ms"]), ("stale", 29, 1000))
        self.assertEqual((ci["telemetry_error"], ci["telemetry"]["workers"]), ("Controller is unreachable", [{"worker": "ci-4"}]))
        self.assertIsNone(observer.state(DAY_MS, 2 * DAY_MS)["controllers"][1]["snapshot"])

    def test_controller_observer_credential_stops_at_redirect(self):
        requests = []

        class ControllerStub(BaseHTTPRequestHandler):
            def do_GET(self):
                requests.append((self.path, self.headers.get("Authorization")))
                if self.path.startswith("/v1/observer/snapshot"):
                    self.send_response(302)
                    self.send_header("Location", "/privileged")
                    self.end_headers()
                else:
                    self.send_response(200)
                    self.end_headers()

            def log_message(self, *_args):
                pass

        with (
            serving(ThreadingHTTPServer(("127.0.0.1", 0), ControllerStub)) as origin,
            self.assertRaisesRegex(ObservationError, "HTTP 302"),
        ):
            fetch(Controller("Builds", origin, "observer-test"), "snapshot", 0, DAY_MS)
        self.assertEqual(requests, [(f"/v1/observer/snapshot?from_ms=0&to_ms={DAY_MS}", "Bearer observer-test")])

    def test_stalled_controller_leaves_cached_and_new_windows_available(self):
        controllers = [Controller("Builds", "http://127.0.0.1:6000", "build-test"), Controller("CI", "https://ci.example.ts.net", "ci-test")]
        blocked = threading.Event()
        release = threading.Event()

        def read(controller, resource, start, _end):
            if controller.label == "CI" and resource == "snapshot" and start == DAY_MS:
                blocked.set()
                release.wait(1)
            return {"window": start}

        observer = Observer(controllers, reader=read)
        self.addCleanup(observer.close)
        self.addCleanup(release.set)
        observer.state(0, DAY_MS)
        worker = threading.Thread(target=observer.state, args=(DAY_MS, 2 * DAY_MS))
        worker.start()
        self.assertTrue(blocked.wait(0.5))
        original = observer.state(0, DAY_MS)["controllers"]
        # The stalled request owns Builds' refresh too, so this one does not wait
        # for it: ask until that refresh lands, while CI is still held.
        deadline = monotonic() + 0.5
        current = observer.state(DAY_MS, 2 * DAY_MS)["controllers"]
        while current[0]["snapshot"] is None and monotonic() < deadline:
            sleep(0.001)
            current = observer.state(DAY_MS, 2 * DAY_MS)["controllers"]
        self.assertTrue(all(item["status"] == "live" for item in original))
        self.assertEqual(current[0]["snapshot"], {"window": DAY_MS})
        self.assertEqual((current[1]["status"], current[1]["error"]), ("unavailable", "Connecting to controller"))
        self.assertTrue(current[1]["refreshing"])
        worker.join(0.5)
        self.assertFalse(worker.is_alive())

    def test_rejects_unknown_or_malformed_controller_documents(self):
        valid = {"schema_version": 1, "observed_at_ms": 10, "controller_id": "build-id", "queue": {}, "workers": [], "jobs": {"buckets": [], "recent": []}}
        self.assertTrue(valid_view("snapshot", valid))
        for invalid in [dict(valid, schema_version=True), dict(valid, workers={}), dict(valid, jobs={})]:
            self.assertFalse(valid_view("snapshot", invalid))
        self.assertTrue(valid_view("telemetry", {"observed_ms": None, "workers": []}))
        self.assertFalse(valid_view("telemetry", {"workers": {}}))

    def test_gateway_http_boundary_has_no_routes_to_controller_mutations(self):
        observer = Observer(
            [Controller("CI", "https://ci.example.ts.net", "observer-test")],
            reader=lambda _controller, resource, start, end: {"resource": resource, "from_ms": start, "to_ms": end},
        )
        self.addCleanup(observer.close)
        assets = {"/": (b"Buildpool", "text/html; charset=utf-8")}
        with serving(ConsoleServer(0, {"127.0.0.1", "gateway.example.ts.net"}, observer, assets)) as origin:
            sample = f"{origin}/api/state?from_ms=0&to_ms={DAY_MS}"
            with urlopen(Request(f"{origin}/", headers={"Sec-Fetch-Site": "cross-site"})) as response:
                self.assertEqual(response.read(), b"Buildpool")
            with urlopen(Request(sample, headers={"Host": "gateway.example.ts.net"})) as response:
                data = json.load(response)
                self.assertEqual(data["controllers"][0]["snapshot"]["resource"], "snapshot")
                self.assertIn("frame-ancestors 'none'", response.headers["Content-Security-Policy"])
                self.assertIsNone(response.headers.get("Access-Control-Allow-Origin"))
            for request, status in [
                (Request(sample, headers={"Host": "unexpected.example.ts.net"}), 403),
                (Request(sample, headers={"Sec-Fetch-Site": "cross-site"}), 403),
                (Request(sample, method="POST"), 501),
                (Request(f"{origin}/v1/capacity"), 404),
                (Request(f"{origin}/api/state?from_ms=0"), 400),
            ]:
                with self.subTest(request=request.full_url, status=status), self.assertRaises(HTTPError) as error:
                    urlopen(request)
                self.assertEqual(error.exception.code, status)
                error.exception.close()

    def test_configuration_rejects_remote_plain_http_and_missing_credentials(self):
        with TemporaryDirectory() as folder:
            config = Path(folder) / "control.toml"
            for address, env, expected_error in [
                ("http://aws.example.ts.net", {"OBSERVE": "abc"}, "must use HTTPS"),
                ("https://aws.example.ts.net", {}, "set OBSERVE"),
                ("https://aws.example.ts.net/other", {"OBSERVE": "abc"}, "must be a bare origin"),
            ]:
                with self.subTest(address=address):
                    config.write_text(f'[[controllers]]\nlabel="CI"\nurl="{address}"\ntoken_env="OBSERVE"\n')
                    with self.assertRaisesRegex(ValueError, expected_error):
                        configuration(config, env)

    def test_rejects_empty_or_unbounded_windows(self):
        now = 30 * DAY_MS
        self.assertEqual(requested_window(f"from_ms=0&to_ms={DAY_MS}", now), (0, DAY_MS))
        for query in ("from_ms=1&to_ms=1", "from_ms=0&to_ms=1&to_ms=2", f"from_ms=0&to_ms={36*DAY_MS}", "from_ms=-1&to_ms=1"):
            with self.subTest(query=query), self.assertRaises(ValueError):
                requested_window(query, now)


if __name__ == "__main__":
    unittest.main()
