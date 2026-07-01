import shutil
import unittest
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from src.etl import wiki_gold


class GoldWorkloadTests(unittest.TestCase):
    def setUp(self):
        self.tmpdir = Path("tests_tmp/gold_workload")
        shutil.rmtree(self.tmpdir, ignore_errors=True)
        self.tmpdir.mkdir(parents=True, exist_ok=True)
        self.orig_silver_dir = wiki_gold.SILVER_DIR
        self.orig_gold_dir = wiki_gold.GOLD_DIR
        wiki_gold.SILVER_DIR = self.tmpdir / "silver"
        wiki_gold.GOLD_DIR = self.tmpdir / "gold"

        self._write_partition("20260101", "00", [{"project": "en", "article": "A", "views": 10, "bytes_sent": 1}])
        self._write_partition("20260101", "01", [{"project": "en", "article": "A", "views": 20, "bytes_sent": 1}])
        self._write_partition("20260101", "02", [{"project": "en", "article": "B", "views": 5, "bytes_sent": 1}])

    def tearDown(self):
        wiki_gold.SILVER_DIR = self.orig_silver_dir
        wiki_gold.GOLD_DIR = self.orig_gold_dir
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def _write_partition(self, day: str, hour: str, rows: list[dict]):
        outdir = wiki_gold.SILVER_DIR / f"date={day}" / f"hour={hour}"
        outdir.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist(rows), outdir / "data.parquet")

    def test_run_gold_aggregates_requested_recent_hours(self):
        summary = wiki_gold.run_gold(hours=2, top_n=10)
        out_df = pq.read_table(summary["gold_file"]).to_pandas()

        self.assertEqual(summary["source_partitions"], 2)
        self.assertTrue((out_df["window_hours"] == 2).all())
        self.assertEqual(out_df["views"].sum(), 25)
        self.assertEqual(
            summary["window_end_utc"],
            datetime(2026, 1, 1, 3, 0, tzinfo=timezone.utc).isoformat(),
        )


if __name__ == "__main__":
    unittest.main()
