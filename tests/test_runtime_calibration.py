import unittest

import pandas as pd

from src.scheduler.calibration import fit_runtime_calibration
from src.scheduler import profiles


class RuntimeCalibrationTests(unittest.TestCase):
    def tearDown(self):
        profiles.clear_calibrated_models()

    def test_fit_runtime_calibration_learns_linear_runtime_curve(self):
        samples = pd.DataFrame(
            [
                {"job_id": "silver_clean_hourly", "workload_hours": 1, "runtime_seconds": 600},
                {"job_id": "silver_clean_hourly", "workload_hours": 3, "runtime_seconds": 840},
                {"job_id": "silver_clean_hourly", "workload_hours": 5, "runtime_seconds": 1080},
            ]
        )

        model = fit_runtime_calibration("silver_clean_hourly", samples)

        self.assertEqual(model.source, "fitted_linear_runtime_model")
        self.assertAlmostEqual(model.base_minutes, 10.0, places=4)
        self.assertAlmostEqual(model.increment_minutes_per_extra_hour, 2.0, places=4)
        self.assertEqual(model.sample_count, 3)

    def test_estimate_runtime_uses_calibrated_override_when_applied(self):
        profiles.set_calibrated_models(
            runtime_models={
                "bronze_ingest_hourly": {
                    "base_minutes": 8.0,
                    "increment_minutes_per_extra_hour": 4.0,
                    "source": "test_override",
                }
            }
        )

        runtime = profiles.estimate_runtime_minutes("bronze_ingest_hourly", workload_hours=3)

        self.assertEqual(runtime, 16)


if __name__ == "__main__":
    unittest.main()
