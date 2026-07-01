import unittest
from datetime import datetime, timezone

import pandas as pd

from src.reports.realized import build_batches_from_runs


class RealizedBatchTests(unittest.TestCase):
    def test_build_batches_groups_bronze_silver_gold_sequence(self):
        runs = pd.DataFrame(
            [
                {
                    "id": 1,
                    "job_id": "bronze_ingest_hourly",
                    "run_tag": "ui",
                    "workload_hours": 3,
                    "started_at": datetime(2026, 4, 1, 10, 0, tzinfo=timezone.utc),
                    "ended_at": datetime(2026, 4, 1, 10, 1, tzinfo=timezone.utc),
                    "runtime_seconds": 60,
                },
                {
                    "id": 2,
                    "job_id": "silver_clean_hourly",
                    "run_tag": "ui",
                    "workload_hours": 3,
                    "started_at": datetime(2026, 4, 1, 10, 2, tzinfo=timezone.utc),
                    "ended_at": datetime(2026, 4, 1, 10, 3, tzinfo=timezone.utc),
                    "runtime_seconds": 60,
                },
                {
                    "id": 3,
                    "job_id": "gold_daily_aggregate",
                    "run_tag": "ui",
                    "workload_hours": 3,
                    "started_at": datetime(2026, 4, 1, 10, 4, tzinfo=timezone.utc),
                    "ended_at": datetime(2026, 4, 1, 10, 5, tzinfo=timezone.utc),
                    "runtime_seconds": 60,
                },
            ]
        )

        batches = build_batches_from_runs(runs)

        self.assertEqual(len(batches), 1)
        self.assertEqual([run.job_id for run in batches[0]], [
            "bronze_ingest_hourly",
            "silver_clean_hourly",
            "gold_daily_aggregate",
        ])


if __name__ == "__main__":
    unittest.main()
