from __future__ import annotations

import gzip
from pathlib import Path
from typing import Callable

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


BRONZE_DIR = Path("data/bronze/wiki_pageviews")
SILVER_DIR = Path("data/silver/wiki_pageviews")
ProgressCallback = Callable[[dict], None]


def parse_pageviews_gz(gz_path: Path) -> pd.DataFrame:
    rows = []
    with gzip.open(gz_path, "rt", encoding="utf-8", errors="ignore") as handle:
        for line in handle:
            parts = line.strip().split(" ")
            if len(parts) < 4:
                continue

            project = parts[0]
            article = parts[1]
            try:
                views = int(parts[2])
            except ValueError:
                continue

            try:
                bytes_sent = int(parts[3])
            except ValueError:
                bytes_sent = None

            rows.append((project, article, views, bytes_sent))

    return pd.DataFrame(rows, columns=["project", "article", "views", "bytes_sent"])


def silver_path_for_gz(gz_path: Path) -> Path:
    name = gz_path.name.replace("pageviews-", "").replace(".gz", "")
    day = name.split("-")[0]
    hour = name.split("-")[1][:2]
    return SILVER_DIR / f"date={day}" / f"hour={hour}" / "data.parquet"


def bronze_to_silver(gz_path: Path) -> Path:
    outpath = silver_path_for_gz(gz_path)
    outpath.parent.mkdir(parents=True, exist_ok=True)

    if silver_exists_for_gz(gz_path):
        return outpath

    df = parse_pageviews_gz(gz_path)
    df["project"] = df["project"].astype("string")
    df["article"] = df["article"].astype("string")
    df["views"] = df["views"].astype("int64")

    table = pa.Table.from_pandas(df, preserve_index=False)
    tmp = outpath.parent / "data.parquet.part"
    if tmp.exists():
        tmp.unlink()

    pq.write_table(table, tmp, compression="snappy")
    pq.read_schema(tmp)
    tmp.replace(outpath)
    return outpath


def silver_exists_for_gz(gz_path: Path) -> bool:
    outpath = silver_path_for_gz(gz_path)
    if not outpath.exists() or outpath.stat().st_size <= 0:
        return False
    try:
        pq.read_schema(outpath)
        return True
    except Exception:
        try:
            outpath.unlink()
        except OSError:
            pass
        return False


def list_bronze_files() -> list[Path]:
    return sorted(BRONZE_DIR.rglob("*.gz"))


def latest_bronze_files(hours: int) -> list[Path]:
    files = list_bronze_files()
    if not files:
        raise RuntimeError("No bronze .gz files found. Run bronze first.")
    requested = max(int(hours), 1)
    if len(files) < requested:
        raise RuntimeError(f"Requested {requested} bronze file(s), but only found {len(files)}.")
    return files[-requested:]


def run_silver(hours: int = 1, progress_callback: ProgressCallback | None = None) -> dict:
    requested = max(int(hours), 1)
    return run_silver_batch(max_files=requested, latest_hours=requested, progress_callback=progress_callback)


def run_silver_batch(
    max_files: int = 24,
    latest_hours: int | None = None,
    progress_callback: ProgressCallback | None = None,
) -> dict:
    gz_files = latest_bronze_files(latest_hours) if latest_hours else list_bronze_files()
    if not gz_files:
        raise RuntimeError("No bronze .gz files found. Run bronze first.")

    converted = 0
    skipped = 0
    errors = []
    outputs = []
    total = len(gz_files)

    if progress_callback:
        progress_callback(
            {
                "phase": "converting",
                "current": 0,
                "total": total,
                "message": f"Silver preparing to process {total} Bronze file(s)",
                "log": True,
            }
        )

    for index, gz in enumerate(gz_files, start=1):
        if converted >= max(int(max_files), 1):
            break
        try:
            if silver_exists_for_gz(gz):
                skipped += 1
                outputs.append(str(silver_path_for_gz(gz)))
                if progress_callback:
                    progress_callback(
                        {
                            "phase": "converting",
                            "current": index,
                            "total": total,
                            "message": f"Silver reused {index}/{total} partitions",
                            "current_file": str(gz),
                            "converted": converted,
                            "skipped": skipped,
                            "log": True,
                        }
                    )
                continue
            out = bronze_to_silver(gz)
            converted += 1
            outputs.append(str(out))
            if progress_callback:
                progress_callback(
                    {
                        "phase": "converting",
                        "current": index,
                        "total": total,
                        "message": f"Silver converted {index}/{total} Bronze files",
                        "current_file": str(gz),
                        "converted": converted,
                        "skipped": skipped,
                        "log": True,
                    }
                )
        except Exception as exc:
            errors.append({"file": str(gz), "error": str(exc)})
            if progress_callback:
                progress_callback(
                    {
                        "phase": "converting",
                        "current": index,
                        "total": total,
                        "message": f"Silver error at file {index}/{total}: {gz.name}",
                        "current_file": str(gz),
                        "converted": converted,
                        "skipped": skipped,
                        "errors": len(errors),
                        "log": True,
                    }
                )

    if progress_callback:
        progress_callback(
            {
                "phase": "complete",
                "current": converted + skipped,
                "total": total,
                "message": f"Silver complete: converted={converted}, skipped={skipped}, errors={len(errors)}",
                "converted": converted,
                "skipped": skipped,
                "errors": len(errors),
                "log": True,
            }
        )

    return {
        "hours_requested": max(int(latest_hours or max_files), 1),
        "scanned": len(gz_files),
        "converted": converted,
        "skipped": skipped,
        "errors": errors,
        "outputs": outputs,
    }


def main():
    summary = run_silver(hours=1)
    print(summary)


if __name__ == "__main__":
    main()
