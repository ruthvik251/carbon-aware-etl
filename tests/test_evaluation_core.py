import unittest
from datetime import datetime, timezone

from src.reports.evaluation_core import evaluate_policy_pair
from src.scheduler.policies import PlanResult, PlannedJob


def build_plan(policy_name: str, avg_ci: float, total_co2_g: float, chain_start_hour: int) -> PlanResult:
    job = PlannedJob(
        job_id="gold_daily_aggregate",
        planned_start=datetime(2026, 1, 1, chain_start_hour, 0, tzinfo=timezone.utc),
        planned_end=datetime(2026, 1, 1, chain_start_hour, 30, tzinfo=timezone.utc),
        runtime_minutes=30,
        avg_ci=avg_ci,
        assumed_power_kw=0.25,
        estimated_energy_kwh=0.125,
        estimated_co2_g=total_co2_g,
    )
    return PlanResult(
        policy_name=policy_name,
        workload_hours=12,
        window_start_utc=datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc),
        window_end_utc=datetime(2026, 1, 1, 9, 0, tzinfo=timezone.utc),
        chain_start=job.planned_start,
        chain_end=job.planned_end,
        total_runtime_minutes=30,
        total_energy_kwh=0.125,
        total_co2_g=total_co2_g,
        avg_ci=avg_ci,
        deadline_slack_minutes=60.0,
        freshness_delay_minutes=15.0,
        jobs=[job],
    )


class EvaluationCoreTests(unittest.TestCase):
    def test_evaluation_summary_computes_reduction_and_regret(self):
        planned = build_plan("carbon_min_ci", avg_ci=80.0, total_co2_g=10.0, chain_start_hour=1)
        baseline = build_plan("latest_feasible", avg_ci=100.0, total_co2_g=12.5, chain_start_hour=2)
        best = build_plan("carbon_min_ci", avg_ci=80.0, total_co2_g=10.0, chain_start_hour=1)

        summary = evaluate_policy_pair(planned, baseline, best)

        self.assertAlmostEqual(summary.ci_reduction_percent, 20.0)
        self.assertAlmostEqual(summary.co2_saved_percent, 20.0)
        self.assertAlmostEqual(summary.regret_vs_best_g, 0.0)


if __name__ == "__main__":
    unittest.main()
