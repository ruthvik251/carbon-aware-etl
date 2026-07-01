import unittest
from datetime import datetime, timezone

import pandas as pd

from src.scheduler.policies import compare_policies, plan_chain


class SchedulerPolicyTests(unittest.TestCase):
    def setUp(self):
        self.slots = pd.DataFrame(
            [
                {
                    "from_time": datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc),
                    "to_time": datetime(2026, 1, 1, 0, 30, tzinfo=timezone.utc),
                    "forecast_gco2_per_kwh": 220,
                },
                {
                    "from_time": datetime(2026, 1, 1, 0, 30, tzinfo=timezone.utc),
                    "to_time": datetime(2026, 1, 1, 1, 0, tzinfo=timezone.utc),
                    "forecast_gco2_per_kwh": 40,
                },
                {
                    "from_time": datetime(2026, 1, 1, 1, 0, tzinfo=timezone.utc),
                    "to_time": datetime(2026, 1, 1, 1, 30, tzinfo=timezone.utc),
                    "forecast_gco2_per_kwh": 280,
                },
                {
                    "from_time": datetime(2026, 1, 1, 1, 30, tzinfo=timezone.utc),
                    "to_time": datetime(2026, 1, 1, 2, 0, tzinfo=timezone.utc),
                    "forecast_gco2_per_kwh": 60,
                },
            ]
        )
        self.jobs = ["bronze_ingest_hourly", "silver_clean_hourly"]
        self.window_start = datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc)
        self.window_end = datetime(2026, 1, 1, 2, 0, tzinfo=timezone.utc)

    def test_carbon_min_policy_chooses_cleanest_slot(self):
        result = plan_chain(
            slots=self.slots,
            job_ids=self.jobs,
            window_start_utc=self.window_start,
            window_end_utc=self.window_end,
            policy_name="carbon_min_ci",
            workload_hours=1,
        )

        self.assertEqual(result.chain_start, datetime(2026, 1, 1, 0, 30, tzinfo=timezone.utc))

    def test_robust_policy_reserves_more_runtime(self):
        standard = plan_chain(
            slots=self.slots,
            job_ids=self.jobs,
            window_start_utc=self.window_start,
            window_end_utc=self.window_end,
            policy_name="carbon_min_ci",
            workload_hours=4,
        )
        robust = plan_chain(
            slots=self.slots,
            job_ids=self.jobs,
            window_start_utc=self.window_start,
            window_end_utc=self.window_end,
            policy_name="robust_carbon_min",
            workload_hours=4,
        )

        self.assertGreater(robust.total_runtime_minutes, standard.total_runtime_minutes)

    def test_compare_policies_reports_zero_regret_for_best(self):
        rows = compare_policies(
            slots=self.slots,
            job_ids=self.jobs,
            window_start_utc=self.window_start,
            window_end_utc=self.window_end,
            workload_hours=1,
            policies=["earliest_feasible", "carbon_min_ci", "latest_feasible"],
        )

        best = min((row for row in rows if row["status"] == "ok"), key=lambda row: row["result"].total_co2_g)
        self.assertAlmostEqual(best["regret_g"], 0.0)


if __name__ == "__main__":
    unittest.main()
