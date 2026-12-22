"""Estimate Studio capacity from a read-only Buildpool worktree database."""

import argparse
import json
import sqlite3
from bisect import bisect_right
from contextlib import closing
from pathlib import Path


def simulate(intervals, slots):
    """Try AWS work at its original start, reserving all observed Mac work first."""
    if slots < 1:
        raise ValueError("expected at least one Studio slot")
    # Build a timeline of residual capacity. A whole attempt must fit, including
    # any future Mac reservations during that attempt. Intervals are half-open.
    changes = {}
    candidates = []
    for start, end, provider in intervals:
        if end <= start:
            raise ValueError("expected positive attempt duration")
        if provider == "mac":
            changes[start] = changes.get(start, 0) + 1
            changes[end] = changes.get(end, 0) - 1
        elif provider == "aws":
            candidates.append((start, end))
    times = sorted(changes)
    available = [slots]
    for t in times:
        available.append(available[-1] - changes[t])
    running = []
    accepted = 0
    covered = 0
    for start, end in sorted(candidates, key=lambda pair: pair[0]):
        running = [finish for finish in running if finish > start]
        i = bisect_right(times, start)
        while True:
            t = start if not i else max(start, times[i - 1])
            if available[i] <= sum(finish > t for finish in running):
                break
            if i == len(times) or times[i] >= end:
                running.append(end)
                accepted += 1
                covered += end - start
                break
            i += 1
    return {"attempts": len(candidates), "fit": accepted,
            "aws_hours": round(sum(b - a for a, b in candidates) / 3600000, 2),
            "fit_hours": round(covered / 3600000, 2)}


def report(path, slots):
    with closing(sqlite3.connect(path.resolve(strict=True).as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("BEGIN")
        mix = db.execute("""
            SELECT platform, count(*), min(submitted_ms), max(submitted_ms)
            FROM job_metrics GROUP BY platform ORDER BY platform
        """).fetchall()
        rows = db.execute("""
            SELECT finished_ms, total_ms, queue_ms, provider, platform
            FROM attempts WHERE provider IN ('mac','aws') ORDER BY job_id, number
        """).fetchall()
    local = []
    native = []
    port = []
    unknown = 0
    for end, total, queue, provider, platform in rows:
        if None in (end, total, queue) or not 0 <= queue <= total:
            unknown += 1
            continue
        if total == queue:
            continue
        interval = (end - (total - queue), end, provider)
        if provider == "mac":
            local.append(interval)
        elif platform == "linux/arm64":
            native.append(interval)
        elif platform == "linux/amd64":
            port.append(interval)
    return {
        "jobs": [{"platform": p, "count": n, "first_ms": a, "last_ms": b} for p, n, a, b in mix],
        "slots": slots, "missing_or_invalid_timings": unknown,
        "aws_arm64_only": simulate(local + native, slots),
        "if_all_aws_amd64_also_portable": simulate(local + native + port, slots),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("--slots", type=int, default=3)
    args = parser.parse_args()
    print(json.dumps(report(args.database, args.slots), indent=2))
