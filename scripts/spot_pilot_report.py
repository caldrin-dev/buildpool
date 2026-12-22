#!/usr/bin/env python3
"""Evaluate two isolated Buildpool pilot cohorts from read-only snapshots."""

import argparse
import json
import re
import sqlite3
from collections import Counter
from contextlib import closing
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from pathlib import Path

MIN_SUCCEEDED = 100
MIN_SAVINGS = Decimal("0.30")
MAX_QUEUE_INCREASE_MS = 30_000
MAX_FAILURE_INCREASE = Decimal("0.01")
MIN_SPOT_SHARE = Decimal("0.80")
INSTANCE_ID = re.compile(r"\bi-[0-9a-f]{17}\b")


def p95(values):
    ordered = sorted(value for value in values if value is not None)
    return ordered[(95 * len(ordered) + 99) // 100 - 1] if ordered else None


def fraction(numerator, denominator):
    return Decimal(numerator) / denominator if denominator else None


@dataclass
class Cohort:
    jobs: list
    attempts: list
    cost: Decimal | None

    @classmethod
    def read(cls, database, cost):
        uri = database.resolve(strict=True).as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as connection:
            connection.row_factory = sqlite3.Row
            connection.execute("BEGIN")
            jobs = connection.execute(
                "SELECT job_id, status, first_start_wait_ms, elapsed_ms FROM job_metrics"
            ).fetchall()
            attempts = connection.execute(
                """SELECT a.job_id, a.number, a.worker, a.market, a.outcome,
                          a.aws_start_to_ready_ms, a.total_ms, json_extract(j.request, '$.spot') AS opt_in
                   FROM attempts a JOIN jobs j ON j.id = a.job_id
                   ORDER BY a.job_id, a.number"""
            ).fetchall()
        return cls(jobs, attempts, cost)

    def summarize(self):
        states = Counter(job["status"] for job in self.jobs)
        succeeded = states["succeeded"]
        failed = states["failed"] + states["interrupted"]
        pending = len(self.jobs) - succeeded - failed - states["cancelled"]
        successes = {job["job_id"] for job in self.jobs if job["status"] == "succeeded"}
        spot_successes = {
            row["job_id"] for row in self.attempts
            if row["market"] == "spot" and row["outcome"] == "passed"
            and row["job_id"] in successes
        }
        return {
            "submitted": len(self.jobs),
            "succeeded": succeeded,
            "failed_or_interrupted": failed,
            "pending": pending,
            "cancelled": states["cancelled"],
            "failure_rate": fraction(failed, succeeded + failed),
            "spot_success_share": fraction(len(spot_successes), succeeded),
            "p95_first_lease_ms": p95(job["first_start_wait_ms"] for job in self.jobs),
            "p95_success_elapsed_ms": p95(
                job["elapsed_ms"] for job in self.jobs if job["job_id"] in successes
            ),
            "p95_capacity_request_to_ready_ms": p95(
                row["aws_start_to_ready_ms"] for row in self.attempts
            ),
            "attempts_by_market": dict(Counter(row["market"] or "unobserved" for row in self.attempts)),
            "interrupted_attempts": sum(row["outcome"] == "interrupted" for row in self.attempts),
            "interrupted_attempt_ms": sum(
                row["total_ms"] or 0 for row in self.attempts if row["outcome"] == "interrupted"
            ),
            "retry_attempts": sum(row["number"] > 1 for row in self.attempts),
            "cohort_cost_usd": self.cost,
            "cost_per_success_usd": self.cost / succeeded if self.cost is not None and succeeded else None,
        }

    def safety_findings(self):
        findings = set()
        returned = set()
        for row in self.attempts:
            job_id = row["job_id"]
            if row["market"] == "spot" and not row["opt_in"]:
                findings.add(f"Job {job_id} ran on Spot without opting in")
            if job_id in returned:
                findings.add(f"Job {job_id} attempted again after a recorded command result")
            if row["outcome"] in {"passed", "exit-nonzero"}:
                returned.add(job_id)
        return sorted(findings)


def aws_evidence(attempts, inventories, activities_files):
    inventory = {}
    for path in inventories:
        data = json.loads(path.read_text())
        for reservation in data["Reservations"]:
            for instance in reservation.get("Instances", []):
                inventory[instance["InstanceId"]] = {
                    "instance_type": instance.get("InstanceType"),
                    "availability_zone": instance.get("Placement", {}).get("AvailabilityZone"),
                }

    activities = {}
    for path in activities_files:
        data = json.loads(path.read_text())
        activities.update((entry["ActivityId"], entry) for entry in data["Activities"])
    by_instance = {}
    for activity_id, entry in activities.items():
        description = entry.get("Description", "")
        for instance_id in set(INSTANCE_ID.findall(description)):
            by_instance.setdefault(instance_id, []).append(activity_id)

    workers = {}
    for attempt in attempts:
        name = attempt["worker"] or ""
        instance_id = name.removeprefix("ec2-")
        if not INSTANCE_ID.fullmatch(instance_id):
            continue
        worker = workers.setdefault(instance_id, {
            "instance_type": None,
            "availability_zone": None,
            **inventory.get(instance_id, {}),
            "activity_ids": sorted(by_instance.get(instance_id, [])),
            "attempts": 0,
            "interruptions": 0,
        })
        worker["attempts"] += 1
        worker["interruptions"] += int(attempt["outcome"] == "interrupted")
    failures = [
        {
            "activity_id": entry["ActivityId"],
            "started_at": entry.get("StartTime"),
            "status": entry["StatusCode"],
            "reason": entry.get("StatusMessage"),
        }
        for entry in activities.values() if entry["StatusCode"] in {"Failed", "Cancelled"}
    ]
    return {
        "workers": workers,
        "scaling_activities": len(activities),
        "failed_or_cancelled_activities": failures,
    }


def compare(spot, baseline, safety, findings):
    if safety == "failed" or findings:
        return "stop", findings or ["The controlled pilot safety checks failed"], None

    pending = []
    if safety != "passed":
        pending.append("Record the controlled pilot safety checks")
    for name, cohort in (("Spot", spot), ("On-Demand", baseline)):
        if cohort["pending"]:
            pending.append(f"Drain the {name} measurement cohort")
        if cohort["succeeded"] < MIN_SUCCEEDED:
            pending.append(f"Collect {MIN_SUCCEEDED} successful {name} jobs")
        if cohort["p95_first_lease_ms"] is None:
            pending.append(f"Collect {name} first-lease timings")
        if not cohort["cohort_cost_usd"]:
            pending.append(f"Collect the positive, observed {name} cohort cost")
    if pending:
        return "keep_measuring", pending, None

    savings = 1 - spot["cost_per_success_usd"] / baseline["cost_per_success_usd"]
    tune = []
    if savings < MIN_SAVINGS:
        tune.append("Savings per successful job are below 30%")
    if spot["p95_first_lease_ms"] - baseline["p95_first_lease_ms"] > MAX_QUEUE_INCREASE_MS:
        tune.append("p95 first lease is more than 30 seconds slower")
    if spot["failure_rate"] - baseline["failure_rate"] > MAX_FAILURE_INCREASE:
        tune.append("The failure rate increased by more than one percentage point")
    if spot["spot_success_share"] < MIN_SPOT_SHARE:
        tune.append("Fewer than 80% of successful pilot jobs finished on Spot")
    return ("tune", tune, savings) if tune else ("expand_one_cohort", [], savings)


def money(value):
    try:
        amount = Decimal(value)
    except InvalidOperation as error:
        raise argparse.ArgumentTypeError("expected a cost in USD") from error
    if not amount.is_finite() or amount < 0:
        raise argparse.ArgumentTypeError("expected a finite, nonnegative cost")
    return amount


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--spot-db", type=Path, required=True)
    parser.add_argument("--baseline-db", type=Path, required=True)
    parser.add_argument("--spot-cost-usd", type=money)
    parser.add_argument("--baseline-cost-usd", type=money)
    parser.add_argument("--safety", choices=["pending", "passed", "failed"], default="pending")
    parser.add_argument("--spot-inventory", type=Path, action="append", default=[])
    parser.add_argument("--spot-scaling-activities", type=Path, action="append", default=[])
    args = parser.parse_args()
    try:
        if args.spot_db.samefile(args.baseline_db):
            raise ValueError("the pilot and the baseline require separate controller databases")
        spot = Cohort.read(args.spot_db, args.spot_cost_usd)
        baseline = Cohort.read(args.baseline_db, args.baseline_cost_usd)
        findings = spot.safety_findings() + baseline.safety_findings()
        if any(row["market"] == "spot" for row in baseline.attempts):
            findings.append("The On-Demand comparison cohort contains Spot attempts")
        spot_summary = spot.summarize()
        baseline_summary = baseline.summarize()
        verdict, reasons, savings = compare(spot_summary, baseline_summary, args.safety, findings)
        evidence = aws_evidence(spot.attempts, args.spot_inventory, args.spot_scaling_activities)
    except (OSError, ValueError, KeyError, TypeError, sqlite3.Error) as error:
        parser.exit(2, f"spot pilot report: {error}\n")

    print(json.dumps({
        "decision": verdict,
        "reasons": reasons,
        "safety": args.safety,
        "savings_per_success": savings,
        "spot": spot_summary,
        "on_demand_baseline": baseline_summary,
        "aws": evidence,
    }, indent=2, default=lambda amount: float(amount), allow_nan=False))


if __name__ == "__main__":
    main()
