from __future__ import annotations

import argparse
from datetime import datetime, timezone

from dateutil.parser import isoparse

from src.carbon.store import clear_forecast_data, get_forecast_overview


def _parse_utc_timestamp(value: str) -> datetime:
    ts = isoparse(value)
    if ts.tzinfo is None:
        return ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


def _cmd_check(limit: int) -> None:
    summary, df = get_forecast_overview(limit=limit)
    row_count = int(summary.get("row_count") or 0)

    print(f"carbon_forecast rows: {row_count}")
    print(f"earliest_from_time: {summary.get('earliest_from_time')}")
    print(f"latest_to_time: {summary.get('latest_to_time')}")
    print(f"latest_fetched_at: {summary.get('latest_fetched_at')}")

    if df.empty:
        print("No rows to show.")
        return

    print("")
    print(f"Latest {len(df)} rows:")
    print(df.to_string(index=False))


def _cmd_clear(before: str | None, yes: bool) -> None:
    if not yes:
        scope = f"rows ending on/before {before}" if before else "ALL rows"
        raise SystemExit(f"Refusing to clear {scope}. Re-run with --yes.")

    before_utc = _parse_utc_timestamp(before) if before else None
    deleted = clear_forecast_data(before_utc=before_utc)
    if before_utc is None:
        print(f"Deleted {deleted} rows from carbon_forecast.")
    else:
        print(f"Deleted {deleted} rows from carbon_forecast where to_time <= {before_utc.isoformat()}.")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Inspect and clear carbon intensity forecast rows in Postgres.")
    sub = parser.add_subparsers(dest="command", required=True)

    check_p = sub.add_parser("check", help="Show row counts and latest forecast rows from carbon_forecast.")
    check_p.add_argument("--limit", type=int, default=20, help="Number of latest rows to display (default: 20).")

    clear_p = sub.add_parser("clear", help="Delete rows from carbon_forecast.")
    clear_p.add_argument(
        "--before",
        type=str,
        default=None,
        help="Optional UTC timestamp; delete rows with to_time <= this value (ISO-8601).",
    )
    clear_p.add_argument(
        "--yes",
        action="store_true",
        help="Required confirmation flag for deletion.",
    )
    return parser


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()

    if args.command == "check":
        _cmd_check(limit=args.limit)
        return
    if args.command == "clear":
        _cmd_clear(before=args.before, yes=args.yes)
        return
    parser.error("Unknown command")


if __name__ == "__main__":
    main()
