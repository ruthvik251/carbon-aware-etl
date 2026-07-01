from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


SILVER_DIR = Path("data/silver/wiki_pageviews")
GOLD_DIR = Path("data/gold/wiki_pageviews_window")
ProgressCallback = Callable[[dict], None]


def _partition_timestamp(parquet_path: Path) -> datetime:
    hour_part = parquet_path.parent.name.split("=")[1]
    date_part = parquet_path.parent.parent.name.split("=")[1]
    return datetime.strptime(f"{date_part}{hour_part}", "%Y%m%d%H").replace(tzinfo=timezone.utc)


def list_silver_partitions() -> list[tuple[datetime, Path]]:
    partitions = []
    for parquet_path in SILVER_DIR.rglob("data.parquet"):
        try:
            partitions.append((_partition_timestamp(parquet_path), parquet_path))
        except Exception:
            continue
    return sorted(partitions, key=lambda item: item[0])


def latest_silver_partitions(hours: int) -> list[tuple[datetime, Path]]:
    partitions = list_silver_partitions()
    if not partitions:
        raise RuntimeError("No silver parquet found. Run silver first.")
    requested = max(int(hours), 1)
    if len(partitions) < requested:
        raise RuntimeError(f"Requested {requested} silver partition(s), but only found {len(partitions)}.")
    return partitions[-requested:]


def aggregate_recent_hours(hours: int, top_n: int = 200, progress_callback: ProgressCallback | None = None) -> dict:
    selected = latest_silver_partitions(hours)
    frames = []
    total = len(selected)
    if progress_callback:
        progress_callback(
            {
                "phase": "reading_partitions",
                "current": 0,
                "total": total,
                "message": f"Gold reading {total} Silver partition(s)",
                "log": True,
            }
        )

    for index, (_, path) in enumerate(selected, start=1):
        try:
            frames.append(pq.read_table(path).to_pandas())
            if progress_callback:
                progress_callback(
                    {
                        "phase": "reading_partitions",
                        "current": index,
                        "total": total,
                        "message": f"Gold loaded {index}/{total} Silver partition(s)",
                        "current_file": str(path),
                    }
                )
        except Exception as exc:
            raise RuntimeError(f"Invalid silver parquet partition at {path}: {exc}") from exc

    if progress_callback:
        progress_callback(
            {
                "phase": "aggregating",
                "current": total,
                "total": total,
                "message": f"Gold aggregating {total} partition(s) into ranked output",
                "log": True,
            }
        )

    df = pd.concat(frames, ignore_index=True)
    if df.empty:
        raise RuntimeError("No silver data found for the requested aggregation window.")

    agg = (
        df.groupby(["project", "article"], as_index=False)["views"]
        .sum()
        .sort_values(["project", "views"], ascending=[True, False])
    )
    agg["rank"] = agg.groupby("project")["views"].rank(method="first", ascending=False)
    out_df = agg[agg["rank"] <= int(top_n)].copy()
    out_df["rank"] = out_df["rank"].astype("int64")

    start_ts = selected[0][0]
    end_ts = selected[-1][0] + timedelta(hours=1)
    window_hours = len(selected)

    out_df["window_hours"] = window_hours
    out_df["source_partition_count"] = len(selected)
    out_df["window_start_utc"] = start_ts.isoformat()
    out_df["window_end_utc"] = end_ts.isoformat()

    outdir = GOLD_DIR / f"hours={window_hours}" / f"end_hour={selected[-1][0]:%Y%m%d%H}"
    outdir.mkdir(parents=True, exist_ok=True)
    outpath = outdir / "top_pages.parquet"
    pq.write_table(pa.Table.from_pandas(out_df, preserve_index=False), outpath, compression="snappy")

    if progress_callback:
        progress_callback(
            {
                "phase": "complete",
                "current": total,
                "total": total,
                "message": f"Gold complete: wrote aggregate output for {window_hours} hour(s)",
                "gold_file": str(outpath),
                "log": True,
            }
        )

    return {
        "hours_requested": max(int(hours), 1),
        "source_partitions": len(selected),
        "window_start_utc": start_ts.isoformat(),
        "window_end_utc": end_ts.isoformat(),
        "gold_file": str(outpath),
    }


def run_gold(hours: int = 1, top_n: int = 200, progress_callback: ProgressCallback | None = None) -> dict:
    return aggregate_recent_hours(hours=hours, top_n=top_n, progress_callback=progress_callback)


def main():
    summary = run_gold(hours=1)
    print(summary)


if __name__ == "__main__":
    main()
