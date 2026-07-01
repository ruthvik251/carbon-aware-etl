from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable

import requests


BASE_URL = "https://dumps.wikimedia.org/other/pageviews"
DATA_DIR = Path("data/bronze/wiki_pageviews")
ProgressCallback = Callable[[dict], None]


def hour_fname(dt: datetime) -> str:
    return f"pageviews-{dt:%Y%m%d}-{dt:%H}0000.gz"


def build_url(dt: datetime) -> str:
    dt = dt.astimezone(timezone.utc)
    ym = dt.strftime("%Y/%Y-%m")
    return f"{BASE_URL}/{ym}/{hour_fname(dt)}"


def head_exists(url: str) -> bool:
    try:
        response = requests.head(url, allow_redirects=True, timeout=10)
        try:
            if response.status_code == 200:
                return True
            if response.status_code not in (403, 405):
                return False
        finally:
            response.close()
    except requests.RequestException:
        pass

    try:
        with requests.get(url, stream=True, timeout=20, headers={"Range": "bytes=0-0"}) as response:
            if response.status_code == 206:
                return True
            return response.status_code == 200
    except requests.RequestException:
        return False


def find_latest_available_hours(
    hours: int = 1,
    max_lookback_hours: int = 168,
    progress_callback: ProgressCallback | None = None,
) -> list[datetime]:
    requested = max(int(hours), 1)
    now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    found: list[datetime] = []

    if progress_callback:
        progress_callback(
            {
                "phase": "discovering_hours",
                "current": 0,
                "total": requested,
                "message": f"Bronze scanning Wikimedia availability for {requested} hour(s)",
                "log": True,
            }
        )

    for offset in range(2, max_lookback_hours + 2):
        dt = now - timedelta(hours=offset)
        if head_exists(build_url(dt)):
            found.append(dt)
            if progress_callback:
                progress_callback(
                    {
                        "phase": "discovering_hours",
                        "current": len(found),
                        "total": requested,
                        "message": f"Bronze found {len(found)}/{requested} available hour(s)",
                        "current_hour_utc": dt.isoformat(),
                        "log": True,
                    }
                )
            if len(found) >= requested:
                break

    if len(found) < requested:
        raise RuntimeError(
            f"Only found {len(found)} available pageviews hour(s) in the last {max_lookback_hours} hours."
        )
    return sorted(found)


def download_hour(dt: datetime) -> tuple[Path, bool]:
    dt = dt.astimezone(timezone.utc)
    url = build_url(dt)

    outdir = DATA_DIR / dt.strftime("%Y/%Y-%m-%d")
    outdir.mkdir(parents=True, exist_ok=True)
    outpath = outdir / hour_fname(dt)
    tmp = outdir / f"{hour_fname(dt)}.part"

    if outpath.exists() and outpath.stat().st_size > 0:
        return outpath, False

    if tmp.exists():
        tmp.unlink()

    with requests.get(url, stream=True, timeout=60) as response:
        response.raise_for_status()
        with open(tmp, "wb") as handle:
            for chunk in response.iter_content(chunk_size=1024 * 1024):
                if chunk:
                    handle.write(chunk)

    tmp.replace(outpath)
    return outpath, True


def run_bronze(hours: int = 1, progress_callback: ProgressCallback | None = None) -> dict:
    requested = max(int(hours), 1)
    lookback = max(96, requested * 8)
    available_hours = find_latest_available_hours(
        hours=requested,
        max_lookback_hours=lookback,
        progress_callback=progress_callback,
    )
    files: list[Path] = []
    downloaded_count = 0
    reused_count = 0

    for index, dt in enumerate(available_hours, start=1):
        if progress_callback:
            progress_callback(
                {
                    "phase": "downloading",
                    "current": index - 1,
                    "total": len(available_hours),
                    "message": f"Bronze starting file {index}/{len(available_hours)}: {hour_fname(dt)}",
                    "current_hour_utc": dt.isoformat(),
                }
            )

        path, downloaded = download_hour(dt)
        files.append(path)
        if downloaded:
            downloaded_count += 1
        else:
            reused_count += 1

        if progress_callback:
            status_word = "downloaded" if downloaded else "reused"
            progress_callback(
                {
                    "phase": "downloading",
                    "current": index,
                    "total": len(available_hours),
                    "message": f"Bronze {status_word} {index}/{len(available_hours)} files",
                    "current_file": str(path),
                    "current_hour_utc": dt.isoformat(),
                    "downloaded_count": downloaded_count,
                    "reused_count": reused_count,
                    "log": True,
                }
            )

    if progress_callback:
        progress_callback(
            {
                "phase": "complete",
                "current": len(files),
                "total": len(available_hours),
                "message": f"Bronze complete: {len(files)}/{requested} files ready",
                "downloaded_count": downloaded_count,
                "reused_count": reused_count,
                "log": True,
            }
        )
    return {
        "hours_requested": requested,
        "hours_downloaded": len(files),
        "available_hours": [dt.isoformat() for dt in available_hours],
        "files": [str(path) for path in files],
        "new_downloads": downloaded_count,
        "reused_existing": reused_count,
    }


def main():
    summary = run_bronze(hours=1)
    print(summary)


if __name__ == "__main__":
    main()
