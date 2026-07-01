import unittest
from datetime import datetime, timezone

import pandas as pd

from src.carbon.metrics import weighted_average_ci


class CarbonMetricsTests(unittest.TestCase):
    def test_weighted_average_ci_uses_overlap_seconds(self):
        slots = pd.DataFrame(
            [
                {
                    "from_time": datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc),
                    "to_time": datetime(2026, 1, 1, 0, 30, tzinfo=timezone.utc),
                    "forecast_gco2_per_kwh": 100,
                },
                {
                    "from_time": datetime(2026, 1, 1, 0, 30, tzinfo=timezone.utc),
                    "to_time": datetime(2026, 1, 1, 1, 0, tzinfo=timezone.utc),
                    "forecast_gco2_per_kwh": 200,
                },
            ]
        )

        start = datetime(2026, 1, 1, 0, 15, tzinfo=timezone.utc)
        end = datetime(2026, 1, 1, 0, 45, tzinfo=timezone.utc)

        self.assertAlmostEqual(weighted_average_ci(slots, start, end), 150.0)


if __name__ == "__main__":
    unittest.main()
