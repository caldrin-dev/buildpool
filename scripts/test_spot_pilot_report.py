"""Fixture checks for the read-only pilot report and rollout gates."""

import json
import sqlite3
import subprocess
import sys
import unittest
from contextlib import closing
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

from spot_pilot_report import Cohort, aws_evidence, compare, p95

ROOT = Path(__file__).resolve().parent.parent
SCHEMA = (ROOT / "crates/buildpool/src/controller/database/schema.rs").read_text().split(
    'const SCHEMA: &str = r#"'
)[1].split('"#;', 1)[0]
INSTANCE = "i-00000000000000001"


def add_job(db, status, attempts, *, opted=True, wait=500, elapsed=5000):
    job_id = db.execute(
        """INSERT INTO jobs(status,config_version,submitted_ms,started_ms,finished_ms,spec,request)
           VALUES (?,1,0,?,?,?,?)""",
        (status, wait, elapsed, "{}", json.dumps({"spot": opted})),
    ).lastrowid
    for number, (market, outcome) in enumerate(attempts, start=1):
        payload = {
            "worker": f"ec2-{INSTANCE}", "market": market, "outcome": outcome,
            "timing": {"aws_start_to_ready_ms": 200, "total_ms": 2000},
        }
        db.execute("INSERT INTO attempts(job_id,number,record) VALUES(?,?,?)",
                   (job_id, number, json.dumps(payload)))


def create(database, market, successes=100):
    with closing(sqlite3.connect(database)) as db, db:
        db.executescript(SCHEMA)
        for _ in range(successes):
            add_job(db, "succeeded", [(market, "passed")], opted=market == "spot")


class SpotPilotReportTests(unittest.TestCase):
    def setUp(self):
        self.temporary = TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.spot = self.root / "spot sqlite"
        self.baseline = self.root / "baseline.sqlite"
        create(self.spot, "spot")
        create(self.baseline, "on-demand")

    def compare(self, spot_cost=Decimal(70), safety="passed"):
        spot = Cohort.read(self.spot, spot_cost)
        baseline = Cohort.read(self.baseline, Decimal(100))
        return compare(spot.summarize(), baseline.summarize(), safety, spot.safety_findings())

    def test_promotes_on_inclusive_thresholds_and_emits_report(self):
        result = subprocess.run([
            sys.executable, str(ROOT / "scripts/spot_pilot_report.py"),
            "--spot-db", str(self.spot), "--baseline-db", str(self.baseline),
            "--spot-cost-usd", "70", "--baseline-cost-usd", "100", "--safety", "passed",
        ], check=True, text=True, capture_output=True)
        report = json.loads(result.stdout)
        self.assertEqual(report["decision"], "expand_one_cohort")
        self.assertEqual(report["savings_per_success"], 0.30)

    def test_waits_for_evidence_and_stops_on_failed_safety(self):
        self.assertEqual(self.compare(safety="pending")[0], "keep_measuring")
        self.assertEqual(self.compare(spot_cost=None)[0], "keep_measuring")
        self.assertEqual(self.compare(safety="failed")[0], "stop")
        with closing(sqlite3.connect(self.spot)) as db, db:
            add_job(db, "queued", [], wait=None, elapsed=None)
        self.assertEqual(self.compare()[0], "keep_measuring")

    def test_report_separates_reclaims_from_duplicate_results(self):
        with closing(sqlite3.connect(self.spot)) as db, db:
            add_job(db, "succeeded", [("spot", "interrupted"), ("on-demand", "passed")])
            add_job(db, "interrupted", [("spot", "interrupted")])
        spot = Cohort.read(self.spot, Decimal(70))
        self.assertEqual(spot.safety_findings(), [])
        self.assertEqual(spot.summarize()["interrupted_attempt_ms"], 4000)
        self.assertEqual(spot.summarize()["retry_attempts"], 1)

        with closing(sqlite3.connect(self.spot)) as db, db:
            add_job(db, "succeeded", [("spot", "passed"), ("spot", "passed")], opted=False)
        verdict, reasons, _ = self.compare()
        self.assertEqual(verdict, "stop")
        self.assertEqual(len(reasons), 2)

    def test_tunes_each_quality_gate(self):
        spot = Cohort.read(self.spot, Decimal(70)).summarize()
        baseline = Cohort.read(self.baseline, Decimal(100)).summarize()
        for key, value in (
            ("cost_per_success_usd", Decimal("0.71")),
            ("p95_first_lease_ms", 30_501),
            ("failure_rate", Decimal("0.02")),
            ("spot_success_share", Decimal("0.79")),
        ):
            with self.subTest(key=key):
                decision, reasons, _ = compare({**spot, key: value}, baseline, "passed", [])
                self.assertEqual(decision, "tune")
                self.assertEqual(len(reasons), 1)

    def test_joins_inventory_and_retains_launch_failures_without_an_instance(self):
        inventory = self.root / "inventory.json"
        inventory.write_text(json.dumps({"Reservations": [{"Instances": [{
            "InstanceId": INSTANCE, "InstanceType": "c7i.xlarge",
            "Placement": {"AvailabilityZone": "us-east-2a"},
        }]}]}))
        activities = self.root / "activities.json"
        activities.write_text(json.dumps({"Activities": [
            {"ActivityId": "launch", "StatusCode": "Successful", "Description": f"Launching {INSTANCE}"},
            {"ActivityId": "failed", "StatusCode": "Failed", "StatusMessage": "No Spot capacity"},
        ]}))
        evidence = aws_evidence(Cohort.read(self.spot, None).attempts, [inventory], [activities])
        self.assertEqual(evidence["workers"][INSTANCE]["activity_ids"], ["launch"])
        self.assertEqual(evidence["workers"][INSTANCE]["availability_zone"], "us-east-2a")
        self.assertEqual(evidence["failed_or_cancelled_activities"][0]["reason"], "No Spot capacity")
        self.assertEqual(p95([None, *range(1, 101)]), 95)


if __name__ == "__main__":
    unittest.main()
