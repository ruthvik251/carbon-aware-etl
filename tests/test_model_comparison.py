import unittest
from datetime import datetime, timezone
from unittest.mock import patch

from src.reports.model_comparison import run_model_comparison
from src.scheduler.calibration import blend_runtime_models, resolve_calibration_scope
from src.scheduler import profiles


class _FakeConnection:
    def execute(self, *args, **kwargs):
        return None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


class _FakeEngine:
    def begin(self):
        return _FakeConnection()


class CalibrationScopeTests(unittest.TestCase):
    def test_resolve_calibration_scope_supports_default_and_cold_start(self):
        self.assertEqual(resolve_calibration_scope(), ("all_runs", None))
        self.assertEqual(resolve_calibration_scope(scope="cold_start_only"), ("cold_start_only", ["calibration"]))

    def test_resolve_calibration_scope_rejects_empty_custom_tags(self):
        with self.assertRaises(ValueError):
            resolve_calibration_scope(scope="custom_tags", run_tags=[])

    def test_blend_runtime_models_keeps_default_and_calibrated_in_mix(self):
        blended = blend_runtime_models(
            {
                "gold_daily_aggregate": {
                    "base_minutes": 2.0,
                    "increment_minutes_per_extra_hour": 1.0,
                    "sample_count": 5,
                    "unique_workload_count": 5,
                    "r2": 0.99,
                    "mae_minutes": 0.1,
                }
            },
            calibrated_weight=0.35,
        )

        gold = blended["gold_daily_aggregate"]
        self.assertAlmostEqual(gold["base_minutes"], 39.7, places=4)
        self.assertAlmostEqual(gold["increment_minutes_per_extra_hour"], 4.25, places=4)
        self.assertEqual(gold["sample_count"], 5)
        self.assertEqual(gold["source"], "blended_default_65_calibrated_35")


class ModelComparisonTests(unittest.TestCase):
    def tearDown(self):
        profiles.clear_calibrated_models()

    def test_run_model_comparison_builds_three_model_summary(self):
        cold_start_calibration = {
            "calibration_id": "cold-1",
            "calibration_scope": "cold_start_only",
            "calibration_scope_label": "cold_start_only",
            "run_tag_filter": ["calibration"],
            "runtime_models": {
                "bronze_ingest_hourly": {"base_minutes": 1.0, "increment_minutes_per_extra_hour": 0.25, "sample_count": 5, "unique_workload_count": 5},
                "silver_clean_hourly": {"base_minutes": 1.0, "increment_minutes_per_extra_hour": 0.15, "sample_count": 5, "unique_workload_count": 5},
                "gold_daily_aggregate": {"base_minutes": 1.0, "increment_minutes_per_extra_hour": 0.09, "sample_count": 5, "unique_workload_count": 5},
            },
            "power_models": {},
        }
        backtests = [
            {
                "summary": {
                    "study_id": "default-study",
                    "scenario_count": 10,
                    "avg_forecast_ci_error_abs_percent": 14.0,
                    "avg_forecast_ci_error_abs_gco2_per_kwh": 11.0,
                    "avg_forecast_error_abs_percent": 22.0,
                    "avg_actual_saved_vs_baseline_percent": 18.0,
                },
                "by_policy": [
                    {"policy_name": "carbon_min_ci", "actual_win_count": 6, "avg_actual_saved_vs_baseline_percent": 18.0, "avg_forecast_ci_error_abs_percent": 14.0, "avg_forecast_error_abs_percent": 22.0, "avg_actual_regret_g": 1.2},
                ],
            },
            {
                "summary": {
                    "study_id": "cold-start-study",
                    "scenario_count": 10,
                    "avg_forecast_ci_error_abs_percent": 9.0,
                    "avg_forecast_ci_error_abs_gco2_per_kwh": 6.0,
                    "avg_forecast_error_abs_percent": 15.0,
                    "avg_actual_saved_vs_baseline_percent": 21.0,
                },
                "by_policy": [
                    {"policy_name": "carbon_min_ci", "actual_win_count": 7, "avg_actual_saved_vs_baseline_percent": 21.0, "avg_forecast_ci_error_abs_percent": 9.0, "avg_forecast_error_abs_percent": 15.0, "avg_actual_regret_g": 0.8},
                ],
            },
            {
                "summary": {
                    "study_id": "blended-study",
                    "scenario_count": 10,
                    "avg_forecast_ci_error_abs_percent": 7.5,
                    "avg_forecast_ci_error_abs_gco2_per_kwh": 5.0,
                    "avg_forecast_error_abs_percent": 12.0,
                    "avg_actual_saved_vs_baseline_percent": 26.0,
                },
                "by_policy": [
                    {"policy_name": "carbon_min_ci", "actual_win_count": 8, "avg_actual_saved_vs_baseline_percent": 26.0, "avg_forecast_ci_error_abs_percent": 7.5, "avg_forecast_error_abs_percent": 12.0, "avg_actual_regret_g": 0.5},
                ],
            },
        ]

        with (
            patch("src.reports.model_comparison.ensure_table"),
            patch("src.reports.model_comparison.get_engine", return_value=_FakeEngine()),
            patch("src.reports.model_comparison.calibrate_models", side_effect=[cold_start_calibration, cold_start_calibration]),
            patch("src.reports.model_comparison.run_historical_backtest", side_effect=backtests),
        ):
            result = run_model_comparison(
                history_start_utc=datetime(2026, 4, 1, tzinfo=timezone.utc),
                history_end_utc=datetime(2026, 4, 15, tzinfo=timezone.utc),
                workload_hours_options=[1, 6, 12],
                window_hours_options=[8, 24],
                backfill_missing=False,
            )

        self.assertEqual(len(result["models"]), 3)
        self.assertEqual(result["headline"]["lowest_ci_error_model"], "Blended cold-start calibrated")
        self.assertEqual(result["headline"]["lowest_co2_error_model"], "Blended cold-start calibrated")
        self.assertEqual(result["headline"]["highest_savings_model"], "Blended cold-start calibrated")
        self.assertEqual(result["models"][1]["runtime_sample_total"], 15)
        self.assertEqual(result["models"][2]["runtime_sample_total"], 15)
        self.assertAlmostEqual(result["models"][2]["blend_calibrated_weight"], 0.35, places=6)


if __name__ == "__main__":
    unittest.main()
