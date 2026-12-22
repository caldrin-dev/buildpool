import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from studio_capacity import report, simulate


class Capacity(unittest.TestCase):
    def test_reserves_future_mac_load_and_reuses_slot_at_exact_end(self):
        rows = [(0, 10, "aws"), (0, 5, "aws"), (4, 9, "aws"),
                (5, 10, "mac"), (10, 12, "aws")]
        self.assertEqual(simulate(rows, 2)["fit"], 3)
        self.assertEqual(simulate(rows, 1)["fit"], 2)

    def test_overlapping_work_can_finish_before_reserved_capacity(self):
        self.assertEqual(simulate([(0, 4, "aws"), (1, 10, "aws"),
                                   (4, 8, "mac")], 2)["fit"], 2)

    def test_read_only_mix_excludes_queue_and_missing_timings(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "history.sqlite"
            with closing(sqlite3.connect(path)) as db:
                db.executescript("""
                    CREATE TABLE job_metrics(platform, submitted_ms);
                    INSERT INTO job_metrics VALUES ('linux/amd64', 0), ('linux/arm64', 1);
                    CREATE TABLE attempts(job_id, number, finished_ms, total_ms, queue_ms, provider, platform);
                    INSERT INTO attempts VALUES
                    (1,1,7200000,7200000,3600000,'aws','linux/amd64'),
                    (1,2,8000000,800000,NULL,'aws','linux/amd64'),
                    (2,1,3600000,3600000,0,'aws','linux/arm64'),
                    (3,1,3600000,3600000,0,NULL,'linux/arm64');
                """)
            before = path.read_bytes()
            result = report(path, 1)
            self.assertEqual(result["missing_or_invalid_timings"], 1)
            self.assertEqual(result["aws_arm64_only"]["fit_hours"], 1)
            self.assertEqual(result["if_all_aws_amd64_also_portable"]["fit_hours"], 2)
            self.assertEqual(path.read_bytes(), before)


if __name__ == "__main__":
    unittest.main()
