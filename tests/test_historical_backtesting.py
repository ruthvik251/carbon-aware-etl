import unittest
from datetime import datetime, timezone

import pandas as pd

from src.reports.backtesting import actualize_plan_result, has_full_ci_coverage
from src.scheduler.policies import PlanResult, PlannedJob


class HistoricalBacktestingTests(unittest.TestCase):
    def test_has_full_ci_coverage_requires_contiguous_non_null_slots(self):
        slots = pd.DataFrame(
            [
                {
                    "from_time": datetime(2026, 4, 1, 0, 0, tzinfo=timezone.utc),
                    "to_time": datetime(2026, 4, 1, 0, 30, tzinfo=timezone.utc),
                    "forecast_gco2_per_kwh": 100,
                    "actual_gco2_per_kwh": 120,
                },
                {
                    "from_time": datetime(2026, 4, 1, 0, 30, tzinfo=timezone.utc),
                    "to_time": datetime(2026, 4, 1, 1, 0, tzinfo=timezone.utc),
                    "forecast_gco2_per_kwh": 90,
                    "actual_gco2_per_kwh": None,
                },
            ]
        )

        self.assertFalse(
            has_full_ci_coverage(
                slots,
                datetime(2026, 4, 1, 0, 0, tzinfo=timezone.utc),
                datetime(2026, 4, 1, 1, 0, tzinfo=timezone.utc),
                "actual_gco2_per_kwh",
            )
        )

    def test_actualize_plan_result_recomputes_ci_and_co2_using_actual_slots(self):
        plan = PlanResult(
            policy_name="carbon_min_ci",
            workload_hours=1,
            window_start_utc=datetime(2026, 4, 1, 0, 0, tzinfo=timezone.utc),
            window_end_utc=datetime(2026, 4, 1, 1, 0, tzinfo=timezone.utc),
            chain_start=datetime(2026, 4, 1, 0, 0, tzinfo=timezone.utc),
            chain_end=datetime(2026, 4, 1, 0, 30, tzinfo=timezone.utc),
            total_runtime_minutes=30,
            total_energy_kwh=0.05,
            total_co2_g=5.0,
            avg_ci=100.0,
            deadline_slack_minutes=30.0,
            freshness_delay_minutes=0.0,
            jobs=[
                PlannedJob(
                    job_id="bronze_ingest_hourly",
                    planned_start=datetime(2026, 4, 1, 0, 0, tzinfo=timezone.utc),
                    planned_end=datetime(2026, 4, 1, 0, 30, tzinfo=timezone.utc),
                    runtime_minutes=30,
                    avg_ci=100.0,
                    assumed_power_kw=0.1,
                    estimated_energy_kwh=0.05,
                    estimated_co2_g=5.0,
                )
            ],
        )
        slots = pd.DataFrame(
            [
                {
                    "from_time": datetime(2026, 4, 1, 0, 0, tzinfo=timezone.utc),
                    "to_time": datetime(2026, 4, 1, 0, 30, tzinfo=timezone.utc),
                    "forecast_gco2_per_kwh": 100,
                    "actual_gco2_per_kwh": 120,
                }
            ]
        )

        actualized = actualize_plan_result(plan, slots, ci_col="actual_gco2_per_kwh")

        self.assertAlmostEqual(actualized.avg_ci, 120.0)
        self.assertAlmostEqual(actualized.total_energy_kwh, 0.05)
        self.assertAlmostEqual(actualized.total_co2_g, 6.0)
        self.assertEqual(actualized.chain_start, plan.chain_start)
        self.assertEqual(actualized.chain_end, plan.chain_end)


if __name__ == "__main__":
    unittest.main()
