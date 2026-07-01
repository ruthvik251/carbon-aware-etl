import json
import unittest
from datetime import datetime, timezone

from src.reports.experiments import _result_row_to_record
from src.scheduler.policies import PlanResult, PlannedJob


class ExperimentSerializationTests(unittest.TestCase):
    def test_result_row_to_record_serializes_datetime_job_breakdown(self):
        job = PlannedJob(
            job_id="bronze_ingest_hourly",
            planned_start=datetime(2026, 4, 1, 12, 0, tzinfo=timezone.utc),
            planned_end=datetime(2026, 4, 1, 12, 5, tzinfo=timezone.utc),
            runtime_minutes=5,
            avg_ci=100.0,
            assumed_power_kw=0.05,
            estimated_energy_kwh=0.01,
            estimated_co2_g=1.0,
        )
        result = PlanResult(
            policy_name="carbon_min_ci",
            workload_hours=1,
            window_start_utc=datetime(2026, 4, 1, 12, 0, tzinfo=timezone.utc),
            window_end_utc=datetime(2026, 4, 1, 18, 0, tzinfo=timezone.utc),
            chain_start=job.planned_start,
            chain_end=job.planned_end,
            total_runtime_minutes=5,
            total_energy_kwh=0.01,
            total_co2_g=1.0,
            avg_ci=100.0,
            deadline_slack_minutes=355.0,
            freshness_delay_minutes=0.0,
            jobs=[job],
        )

        record = _result_row_to_record(
            experiment_id="exp-1",
            row={
                "policy_name": "carbon_min_ci",
                "status": "ok",
                "result": result,
                "error_message": None,
                "regret_g": 0.0,
                "relative_to_best_percent": 0.0,
            },
            jobs=["bronze_ingest_hourly"],
            workload_hours=1,
            window_start_utc=datetime(2026, 4, 1, 12, 0, tzinfo=timezone.utc),
            window_end_utc=datetime(2026, 4, 1, 18, 0, tzinfo=timezone.utc),
        )

        payload = json.loads(record["job_breakdown_json"])
        self.assertEqual(payload[0]["planned_start"], "2026-04-01T12:00:00+00:00")
        self.assertEqual(payload[0]["planned_end"], "2026-04-01T12:05:00+00:00")


if __name__ == "__main__":
    unittest.main()
