#!/usr/bin/env python3
"""Serve the read-only Buildpool control UI on the Mac."""

import json
import os
import re
import sqlite3
import tomllib
from argparse import ArgumentParser
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import closing
from dataclasses import dataclass, field
from http.client import HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from ipaddress import ip_address
from math import isfinite
from pathlib import Path
from threading import Lock
from time import monotonic, time_ns
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

MINUTE_MS = 60_000
DAY_MS = 24 * 60 * MINUTE_MS
MAX_RESPONSE = 1024 * 1024
MAX_CONTROLLERS = 16
TTL_SECONDS = 12
TIMEOUT_SECONDS = 4
WINDOW_LIMIT = 3
INITIAL_WAIT_SECONDS = 0.25
STATIC_FILES = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/index.html": ("index.html", "text/html; charset=utf-8"),
    "/static/console.css": ("console.css", "text/css; charset=utf-8"),
    "/static/console.js": ("console.js", "text/javascript; charset=utf-8"),
    "/static/observations.js": ("observations.js", "text/javascript; charset=utf-8"),
    "/static/jobs.js": ("jobs.js", "text/javascript; charset=utf-8"),
    "/static/charts.js": ("charts.js", "text/javascript; charset=utf-8"),
    "/static/favicon.svg": ("favicon.svg", "image/svg+xml"),
}


def utc_ms():
    return time_ns() // 1_000_000


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, request, fp, code, message, headers, new_url):
        return None


def local(host):
    if host == "localhost":
        return True
    try:
        return ip_address(host).is_loopback
    except ValueError:
        return False


def require_keys(mapping, keys, what):
    if not isinstance(mapping, dict) or set(mapping) - keys:
        raise ValueError(f"unexpected fields in {what}")


def clean_label(value):
    return isinstance(value, str) and 1 <= len(value) <= 60 and value.isprintable() and value == value.strip()


def endpoint(value):
    parsed = urlsplit(value)
    if not parsed.hostname or parsed.username is not None or parsed.password is not None or parsed.query or parsed.fragment or parsed.path not in ("", "/"):
        raise ValueError("controller endpoint must be a bare origin such as https://ci.example.ts.net")
    if parsed.port == 0:
        raise ValueError("controller endpoint port must be positive")
    if parsed.scheme != "https" and not (parsed.scheme == "http" and local(parsed.hostname)):
        raise ValueError("controller endpoint must use HTTPS unless it is on loopback")
    return f"{parsed.scheme}://{parsed.netloc.lower()}"


@dataclass(frozen=True)
class Controller:
    label: str
    origin: str
    token: str = field(repr=False)
    local_history: Path | None = None


def configuration(path, environ):
    with path.open("rb") as file:
        data = tomllib.load(file)
    require_keys(data, {"listen_port", "tailscale_hosts", "controllers"}, "control UI config")
    port = data.get("listen_port", 7380)
    if type(port) is not int or not 1 <= port <= 65535:
        raise ValueError("listen_port must be between 1 and 65535")
    extra_hosts = data.get("tailscale_hosts", [])
    if not isinstance(extra_hosts, list) or any(
        not isinstance(host, str) or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9.-]{0,250}\.ts\.net", host)
        for host in extra_hosts
    ):
        raise ValueError("tailscale_hosts must contain exact .ts.net hostnames")
    hosts = {"localhost", "127.0.0.1", *(host.lower() for host in extra_hosts)}
    entries = data.get("controllers", [])
    if not isinstance(entries, list) or not 1 <= len(entries) <= MAX_CONTROLLERS:
        raise ValueError(f"configure 1 to {MAX_CONTROLLERS} controllers")
    controllers = []
    for entry in entries:
        require_keys(entry, {"label", "url", "token_env", "local_history"}, "controller")
        name, url, token_env = entry.get("label"), entry.get("url"), entry.get("token_env")
        if not clean_label(name) or not isinstance(url, str) or not isinstance(token_env, str):
            raise ValueError("controller requires label, url, and token_env")
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", token_env):
            raise ValueError(f"invalid token environment variable for {name}")
        token = environ.get(token_env, "")
        if not token or not token.isascii() or not token.isprintable() or any(char.isspace() for char in token):
            raise ValueError(f"set {token_env} to an observer credential for {name}")
        origin = endpoint(url)
        if any(item.origin == origin or item.label.casefold() == name.casefold() for item in controllers):
            raise ValueError("controller labels and endpoints must be unique")
        history = entry.get("local_history")
        if history is not None and (not isinstance(history, str) or not Path(history).is_absolute()
                                    or not local(urlsplit(origin).hostname)):
            raise ValueError("local_history needs an absolute path and a loopback controller")
        controllers.append(Controller(name, origin, token, Path(history) if history else None))
    return port, hosts, controllers


def requested_window(query, now):
    values = parse_qs(query, keep_blank_values=True, strict_parsing=True, max_num_fields=2)
    if set(values) != {"from_ms", "to_ms"}:
        raise ValueError("from_ms and to_ms are required")
    bounds = []
    for key in ("from_ms", "to_ms"):
        if len(values[key]) != 1 or not re.fullmatch(r"[0-9]{1,13}", values[key][0]):
            raise ValueError("window bounds must be UTC epoch milliseconds")
        bounds.append(int(values[key][0]))
    start, end = bounds
    if not 0 < end - start <= 31 * DAY_MS or end > now + 2 * DAY_MS:
        raise ValueError("expected a nonempty window of at most 31 days")
    return start, end


class ObservationError(Exception):
    pass


def fetch(controller, resource, start, end):
    # Ignore ambient HTTP proxy settings so the observer credential stays on the configured connection.
    opener = build_opener(ProxyHandler({}), NoRedirect())
    query = urlencode({"from_ms": start, "to_ms": end})
    request = Request(
        f"{controller.origin}/v1/observer/{resource}?{query}",
        headers={"Authorization": f"Bearer {controller.token}", "Accept": "application/json"},
    )
    deadline = monotonic() + TIMEOUT_SECONDS
    try:
        with opener.open(request, timeout=TIMEOUT_SECONDS) as response:
            payload = bounded_body(response, deadline)
    except HTTPError as error:
        error.close()
        if error.code in (401, 403):
            raise ObservationError("Controller denied observer access") from None
        if error.code == 404:
            raise ObservationError("Controller lacks this observer endpoint") from None
        raise ObservationError(f"Controller returned HTTP {error.code}") from None
    except (URLError, HTTPException, OSError, ValueError):
        raise ObservationError("Controller is unreachable") from None
    try:
        value = json.loads(payload, parse_constant=invalid_numeric, parse_float=finite_float)
    except (UnicodeError, ValueError, RecursionError):
        raise ObservationError("Controller returned invalid JSON") from None
    if not valid_view(resource, value):
        raise ObservationError("Controller returned an unsupported observer response")
    if resource == "snapshot" and controller.local_history:
        local_attempts(controller.local_history, value)
    return value


# Compatibility for a co-located controller predating observer attempt
# summaries. Project only fixed labels and counters, never raw arguments or output.
TIMING_KEYS = (
    "queue_ms", "connection_ms", "aws_start_to_ready_ms", "dagger_session_ms",
    "network_checks_ms", "source_sync_ms", "environment_ms", "execution_request_ms",
    "export_ms", "total_ms", "source_uploaded_bytes", "source_downloaded_bytes",
    "source_blob_hits", "source_blob_misses", "source_blob_reused_bytes",
)
FLAGS = ("source_file_cache", "forced_execution")
COLUMNS = ", ".join(f"json_extract(record, '$.timing.{key}')" for key in TIMING_KEYS + FLAGS)


def local_attempts(database, snapshot):
    jobs = snapshot["jobs"]["recent"]
    if not jobs or len(jobs) > 25 or any(not isinstance(job, dict) or "attempts" in job for job in jobs):
        return
    try:
        with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True, timeout=0.1)) as db:
            db.execute("PRAGMA query_only=ON")
            db.execute("BEGIN")
            identity = db.execute("SELECT lower(hex(value)) FROM controller_state WHERE key='observer.id.v1'").fetchone()
            if not identity or identity[0] != snapshot["controller_id"]:
                return
            for job in jobs:
                if type(job.get("id")) is not int or type(job.get("submitted_ms")) is not int:
                    continue
                args = (job["id"], job["submitted_ms"], snapshot["observed_at_ms"])
                category = db.execute("""
                    SELECT CASE WHEN json_valid(spec) THEN
                        CASE json_extract(spec, '$.job.argv[0]')
                            WHEN 'cargo' THEN CASE json_extract(spec, '$.job.argv[1]')
                                WHEN 'build' THEN 'Cargo build' WHEN 'test' THEN 'Cargo test'
                                WHEN 'clippy' THEN 'Clippy' WHEN 'check' THEN 'Cargo check'
                                ELSE 'Cargo' END
                            WHEN 'sh' THEN 'Shell' WHEN 'bash' THEN 'Shell'
                            WHEN 'make' THEN 'Make' WHEN 'xcodebuild' THEN 'Xcode'
                            WHEN 'npm' THEN 'npm' WHEN 'go' THEN 'Go'
                        END END FROM jobs WHERE id = ? AND submitted_ms = ?
                """, args[:2]).fetchone()
                if category:
                    job["operation"] = category[0]
                rows = db.execute(f"""
                    SELECT number, {COLUMNS}
                    FROM attempts JOIN jobs ON jobs.id = attempts.job_id
                    WHERE job_id = ? AND jobs.submitted_ms = ? AND attempts.finished_ms <= ?
                    ORDER BY number DESC LIMIT 16
                """, args)
                attempts = []
                for number, *values in rows:
                    timing = {key: n for key, n in zip(TIMING_KEYS, values) if type(n) is int and n >= 0}
                    for key, flag in zip(FLAGS, values[len(TIMING_KEYS):]):
                        if flag in (0, 1):
                            timing[key] = bool(flag)
                    if type(number) is int and 0 < number <= 65535:
                        attempts.append({"number": number, "timing": timing})
                job["attempts"] = attempts[::-1]
    except (sqlite3.Error, OverflowError, OSError):
        # Local history must never take a healthy observer offline.
        return


def bounded_body(response, deadline):
    payload = bytearray()
    while monotonic() < deadline:
        part = response.read1(min(65_536, MAX_RESPONSE + 1 - len(payload)))
        if not part:
            return payload
        payload.extend(part)
        if len(payload) > MAX_RESPONSE:
            raise ObservationError("Controller response exceeds the size limit")
    raise ObservationError("Controller response took too long")


def valid_view(resource, value):
    if not isinstance(value, dict) or not isinstance(value.get("workers"), list):
        return False
    if resource == "telemetry":
        return "observed_ms" in value and (value["observed_ms"] is None or type(value["observed_ms"]) is int)
    jobs = value.get("jobs")
    return (
        type(value.get("schema_version")) is int and value["schema_version"] == 1
        and type(value.get("observed_at_ms")) is int and isinstance(value.get("controller_id"), str)
        and isinstance(value.get("queue"), dict) and isinstance(jobs, dict)
        and isinstance(jobs.get("buckets"), list) and isinstance(jobs.get("recent"), list)
    )


def invalid_numeric(token):
    raise ValueError(f"invalid JSON numeric constant {token}")


def finite_float(token):
    value = float(token)
    if not isfinite(value):
        invalid_numeric(token)
    return value


@dataclass
class Cached:
    value: dict | None = None
    received_at_ms: int | None = None
    attempt_at: float = float("-inf")
    error: str | None = None
    refreshing: bool = False


class Observer:
    def __init__(self, controllers, reader=fetch, clock=monotonic, wall_clock=utc_ms):
        self.controllers = controllers
        self.reader = reader
        self.clock = clock
        self.wall_clock = wall_clock
        self.pool = ThreadPoolExecutor(max_workers=min(16, len(controllers) * 2))
        self.entries = OrderedDict()
        self.lock = Lock()
        self.pending = 0

    def _refresh(self, controller, resource, window, cached):
        value = None
        problem = None
        try:
            value = self.reader(controller, resource, *window)
        except ObservationError as error:
            problem = str(error)
        finally:
            with self.lock:
                if value is not None:
                    cached.value = value
                    cached.received_at_ms = self.wall_clock()
                cached.error = problem
                cached.refreshing = False
                self.pending -= 1

    def state(self, start, end):
        window = (start, end)
        with self.lock:
            records = self.entries.setdefault(window, {})
            self.entries.move_to_end(window)
            while len(self.entries) > WINDOW_LIMIT:
                self.entries.popitem(last=False)
            now = self.clock()
            pending = []
            for controller in self.controllers:
                for resource in ("snapshot", "telemetry"):
                    cached = records.setdefault((controller.label, resource), Cached())
                    if not cached.refreshing and self.pending < MAX_CONTROLLERS * 2 and now - cached.attempt_at >= TTL_SECONDS:
                        cached.attempt_at = now
                        cached.refreshing = True
                        self.pending += 1
                        pending.append(self.pool.submit(self._refresh, controller, resource, window, cached))
        # A delayed controller never holds up another controller's refresh or a concurrent request.
        if pending:
            completed, _ = wait(pending, timeout=INITIAL_WAIT_SECONDS)
            for job in completed:
                job.result()
        with self.lock:
            views = [self._view(controller, records) for controller in self.controllers]
        return {"from_ms": start, "to_ms": end, "controllers": views}

    @staticmethod
    def _view(controller, records):
        snapshot = records[(controller.label, "snapshot")]
        telemetry = records[(controller.label, "telemetry")]
        status = "unavailable" if snapshot.value is None else "stale" if snapshot.error else "live"
        return {
            "label": controller.label,
            "status": status,
            "refreshing": snapshot.refreshing,
            "observed_at_ms": snapshot.received_at_ms,
            "snapshot": snapshot.value,
            "error": snapshot.error or ("Connecting to controller" if snapshot.refreshing and snapshot.value is None else None),
            "telemetry": telemetry.value,
            "telemetry_refreshing": telemetry.refreshing,
            "telemetry_error": telemetry.error,
        }

    def close(self):
        self.pool.shutdown(cancel_futures=True)


class ConsoleServer(ThreadingHTTPServer):
    def __init__(self, port, hosts, observer, assets):
        self.hosts = hosts
        self.observer = observer
        self.assets = assets
        super().__init__(("127.0.0.1", port), ConsoleHandler)


class ConsoleHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self._read(False)

    def do_HEAD(self):
        self._read(True)

    def _read(self, head):
        host = self.headers.get("Host", "").partition(":")[0].lower()
        if not host or host not in self.server.hosts:
            self._json(403, {"error": "Unknown HTTP host"}, head)
            return
        try:
            target = urlsplit(self.path)
        except ValueError:
            self._json(400, {"error": "Invalid request target"}, head)
            return
        if target.scheme or target.netloc:
            self._json(400, {"error": "Invalid request target"}, head)
        elif target.path == "/api/state" and not head:
            if self.headers.get("Sec-Fetch-Site") == "cross-site":
                self._json(403, {"error": "Cross-site reads are disabled"}, head)
                return
            try:
                start, end = requested_window(target.query, utc_ms())
            except ValueError as error:
                self._json(400, {"error": str(error)}, head)
                return
            self._json(200, self.server.observer.state(start, end), head)
        elif target.path in self.server.assets:
            contents, mime = self.server.assets[target.path]
            self._send(200, contents, mime, head)
        else:
            self._json(404, {"error": "Unknown route"}, head)

    def _json(self, status, value, head):
        body = json.dumps(value, separators=(",", ":"), allow_nan=False).encode()
        self._send(status, body, "application/json; charset=utf-8", head)

    def _send(self, status, contents, mime, head):
        self.send_response(status)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(contents)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'")
        self.end_headers()
        if not head:
            self.wfile.write(contents)

    def log_message(self, _format, *_args):
        # Request lines can contain arbitrary input. Operational errors are surfaced in the UI.
        return


def static_assets(folder):
    return {
        route: ((folder / file).read_bytes(), mime)
        for route, (file, mime) in STATIC_FILES.items()
        if (folder / file).is_file() or route != "/static/favicon.svg"
    }


def main(argv=None, reader=fetch):
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True, help="Path to the control console's TOML config")
    args = parser.parse_args(argv)
    try:
        port, hosts, controllers = configuration(args.config, os.environ)
        assets = static_assets(Path(__file__).parent / "static")
    except (OSError, ValueError) as error:
        parser.exit(2, f"buildpool console: {error}\n")
    observer = Observer(controllers, reader=reader)
    try:
        with ConsoleServer(port, hosts, observer, assets) as server:
            print(f"Buildpool console listening on http://127.0.0.1:{port}", flush=True)
            server.serve_forever()
    except KeyboardInterrupt:
        pass
    except OSError as error:
        parser.exit(2, f"buildpool console: {error}\n")
    finally:
        observer.close()


if __name__ == "__main__":
    main()
