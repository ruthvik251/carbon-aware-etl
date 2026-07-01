import gzip
import shutil
import unittest
from pathlib import Path

from src.etl import wiki_silver


class SilverValidationTests(unittest.TestCase):
    def setUp(self):
        self.tmpdir = Path("tests_tmp/silver_validation")
        shutil.rmtree(self.tmpdir, ignore_errors=True)
        self.tmpdir.mkdir(parents=True, exist_ok=True)

        self.orig_bronze_dir = wiki_silver.BRONZE_DIR
        self.orig_silver_dir = wiki_silver.SILVER_DIR
        wiki_silver.BRONZE_DIR = self.tmpdir / "bronze"
        wiki_silver.SILVER_DIR = self.tmpdir / "silver"

        bronze_dir = wiki_silver.BRONZE_DIR / "2026" / "2026-01-01"
        bronze_dir.mkdir(parents=True, exist_ok=True)
        self.gz_path = bronze_dir / "pageviews-20260101-010000.gz"
        with gzip.open(self.gz_path, "wt", encoding="utf-8") as handle:
            handle.write("en Main_Page 10 100\n")

    def tearDown(self):
        wiki_silver.BRONZE_DIR = self.orig_bronze_dir
        wiki_silver.SILVER_DIR = self.orig_silver_dir
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def test_invalid_existing_parquet_is_not_treated_as_valid(self):
        outpath = wiki_silver.silver_path_for_gz(self.gz_path)
        outpath.parent.mkdir(parents=True, exist_ok=True)
        outpath.write_bytes(b"not-a-real-parquet-file")

        self.assertFalse(wiki_silver.silver_exists_for_gz(self.gz_path))
        self.assertFalse(outpath.exists())


if __name__ == "__main__":
    unittest.main()
