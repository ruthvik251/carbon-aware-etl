from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone

import pandas as pd
from sqlalchemy import text

from src.carbon.fetch_forecast import fetch_forecast_between, write_to_postgres
from src.carbon.metrics import ensure_utc_timestamp, estimate_co2_g, weighted_average_ci
from src.db.connection import get_engine
from src.db.job_runs import ensure_table as ensure_job_runs_table
from src.reports.evaluation import ensure_eval_table
from src.scheduler.profiles import estimate_power_kw


JOB_SEQUENCE = [
    "bronze_ingest_hourly",
    "silver_clean_hourly",
    "gold_daily_aggregate",
]


@dataclass
class BatchRun:
    run_id: int
    job_id: str
    run_tag: str | None
    workload_hours: int | None
    started_at: datetime
    ended_at: datetime
    runtime_seconds: int


@dataclass
class RealizedBatch:
    batch_id: int
    run_tag: str | None
    workload_hours: int
    actual_start: datetime
    actual_end: datetime
    total_runtime_seconds: int
    actual_avg_ci: float
    actual_total_energy_kwh: float
    actual_total_co2_g: float
    linked_evaluation_id: int | None
    linked_planning_policy: str | None
    linked_baseline_policy: str | None
    planned_start: datetime | None
    planned_end: datetime | None
    baseline_start: datetime | None
    baseline_end: datetime | None
    planned_avg_ci: float | None
    baseline_avg_ci: float | None
    planned_co2_g: float | None
    baseline_co2_g: float | None
    actual_vs_planned_percent: float | None
    actual_vs_baseline_percent: float | None
    timing_status: str | None
    link_method: str | None

    def to_dict(self) -> dict:
        return asdict(self)


def _floor_to_half_hour(dt: datetime) -> datetime:
    dt = ensure_utc_timestamp(dt).to_pydatetime()
    minute = 30 if dt.minute >= 30 else 0
    return dt.replace(minute=minute, second=0, microsecond=0)


def _ceil_to_half_hour(dt: datetime) -> datetime:
    dt = ensure_utc_timestamp(dt).to_pydatetime()
    if dt.minute == 0 and dt.second == 0 and dt.microsecond == 0:
        return dt
    if dt.minute <= 30:
        return dt.replace(minute=30, second=0, microsecond=0)
    return (dt.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1))


def _timing_status(actual_start: datetime, planned_start: datetime | None, planned_end: datetime | None) -> str | None:
    if planned_start is None or planned_end is None:
        return None
    if actual_start < planned_start:
        return "before_planned_window"
    if actual_start > planned_end:
        return "after_planned_window"
    return "inside_planned_window"


def _load_successful_runs(limit: int = 300) -> pd.DataFrame:
    ensure_job_runs_table()
    eng = get_engine()
    return pd.read_sql(
        text(
            """
            SELECT id, job_id, run_tag, workload_hours, started_at, ended_at, runtime_seconds
            FROM job_runs
            WHERE status = 'success'
              AND started_at IS NOT NULL
              AND ended_at IS NOT NULL
            ORDER BY started_at ASC, id ASC
            LIMIT :limit
            """
        ),
        eng,
        params={"limit": int(limit)},
    )


def build_batches_from_runs(runs_df: pd.DataFrame, max_gap_minutes: int = 240) -> list[list[BatchRun]]:
    if runs_df.empty:
        return []

    df = runs_df.copy()
    df["started_at"] = pd.to_datetime(df["started_at"], utc=True)
    df["ended_at"] = pd.to_datetime(df["ended_at"], utc=True)
    rows = df.to_dict(orient="records")

    batches: list[list[BatchRun]] = []
    i = 0
    while i < len(rows):
        row = rows[i]
        if row["job_id"] != JOB_SEQUENCE[0]:
            i += 1
            continue

        batch = [
            BatchRun(
                run_id=int(row["id"]),
                job_id=str(row["job_id"]),
                run_tag=row.get("run_tag"),
                workload_hours=None if pd.isna(row.get("workload_hours")) else int(row["workload_hours"]),
                started_at=pd.to_datetime(row["started_at"], utc=True).to_pydatetime(),
                ended_at=pd.to_datetime(row["ended_at"], utc=True).to_pydatetime(),
                runtime_seconds=int(row["runtime_seconds"]),
            )
        ]
        previous_end = batch[0].ended_at
        success = True
        next_index = i

        for expected_job in JOB_SEQUENCE[1:]:
            found = None
            for j in range(next_index + 1, len(rows)):
                candidate = rows[j]
                candidate_start = pd.to_datetime(candidate["started_at"], utc=True).to_pydatetime()
                gap_minutes = (candidate_start - previous_end).total_seconds() / 60.0
                if gap_minutes > max_gap_minutes:
                    break
                if candidate["job_id"] == expected_job:
                    found = (j, candidate)
                    break
            if found is None:
                success = False
                break

            next_index, candidate = found
            run = BatchRun(
                run_id=int(candidate["id"]),
                job_id=str(candidate["job_id"]),
                run_tag=candidate.get("run_tag"),
                workload_hours=None if pd.isna(candidate.get("workload_hours")) else int(candidate["workload_hours"]),
                started_at=pd.to_datetime(candidate["started_at"], utc=True).to_pydatetime(),
                ended_at=pd.to_datetime(candidate["ended_at"], utc=True).to_pydatetime(),
                runtime_seconds=int(candidate["runtime_seconds"]),
            )
            batch.append(run)
            previous_end = run.ended_at

        if success and len(batch) == len(JOB_SEQUENCE):
            batches.append(batch)
            i = next_index + 1
        else:
            i += 1

    return batches


def _backfill_actual_slots(start_utc: datetime, end_utc: datetime) -> None:
    cursor = _floor_to_half_hour(start_utc)
    end_boundary = _ceil_to_half_hour(end_utc)

    while cursor < end_boundary:
        chunk_end = min(cursor + timedelta(hours=24), end_boundary)
        df = fetch_forecast_between(cursor, chunk_end)
        write_to_postgres(df)
        cursor = chunk_end


def _load_actual_slots(start_utc: datetime, end_utc: datetime) -> pd.DataFrame:
    eng = get_engine()
    return pd.read_sql(
        text(
            """
            SELECT from_time, to_time, actual_gco2_per_kwh
            FROM carbon_forecast
            WHERE actual_gco2_per_kwh IS NOT NULL
              AND to_time > :start_utc
              AND from_time < :end_utc
            ORDER BY from_time
            """
        ),
        eng,
        params={"start_utc": start_utc, "end_utc": end_utc},
    )


def _load_evaluations() -> pd.DataFrame:
    ensure_eval_table()
    eng = get_engine()
    df = pd.read_sql(
        text(
            """
            SELECT id, created_at, planning_policy, baseline_policy, workload_hours,
                   planned_start, planned_end, baseline_start, baseline_end,
                   avg_ci_planned, avg_ci_baseline, co2_planned_g, co2_baseline_g
            FROM evaluation_results
            ORDER BY created_at ASC, id ASC
            """
        ),
        eng,
    )
    if not df.empty:
        for col in ("created_at", "planned_start", "planned_end", "baseline_start", "baseline_end"):
            df[col] = pd.to_datetime(df[col], utc=True)
    return df


def _link_evaluation(batch: list[BatchRun], evaluations_df: pd.DataFrame) -> tuple[dict | None, str | None]:
    if evaluations_df.empty:
        return None, None

    workload_hours = max((run.workload_hours or 1) for run in batch)
    batch_end = max(run.ended_at for run in batch)

    candidates = evaluations_df[evaluations_df["workload_hours"] == workload_hours].copy()
    link_method = "same_workload_nearest_created_at"
    if candidates.empty:
        candidates = evaluations_df.copy()
        link_method = "nearest_created_at"

    candidates["distance_seconds"] = (
        pd.to_datetime(candidates["created_at"], utc=True) - ensure_utc_timestamp(batch_end)
    ).abs().dt.total_seconds()
    best = candidates.sort_values(["distance_seconds", "id"]).iloc[0].to_dict()
    return best, link_method


def analyze_realized_batches(limit: int = 30) -> dict:
    runs_df = _load_successful_runs(limit=max(int(limit), 3) * 3)
    batches = build_batches_from_runs(runs_df)
    if not batches:
        return {"summary": None, "batches": []}

    earliest_start = min(batch[0].started_at for batch in batches)
    latest_end = max(batch[-1].ended_at for batch in batches)
    backfill_failed = False
    try:
        _backfill_actual_slots(earliest_start, latest_end)
    except Exception:
        # If actual backfill fails, continue with whatever historical actual data already exists.
        backfill_failed = True

    actual_slots = _load_actual_slots(earliest_start, latest_end)
    evaluations_df = _load_evaluations()

    realized_rows: list[RealizedBatch] = []
    skipped_batches = 0
    for batch_id, batch in enumerate(batches[-limit:], start=1):
        total_energy_kwh = 0.0
        total_co2_g = 0.0
        actual_start = min(run.started_at for run in batch)
        actual_end = max(run.ended_at for run in batch)
        workload_hours = max((run.workload_hours or 1) for run in batch)

        try:
            for run in batch:
                avg_actual_ci = weighted_average_ci(
                    actual_slots,
                    run.started_at,
                    run.ended_at,
                    ci_col="actual_gco2_per_kwh",
                )
                power_kw = float(estimate_power_kw(run.job_id))
                energy_kwh, co2_g = estimate_co2_g(avg_actual_ci, run.runtime_seconds, power_kw)
                total_energy_kwh += energy_kwh
                total_co2_g += co2_g
        except Exception:
            skipped_batches += 1
            continue

        batch_avg_ci = (total_co2_g / total_energy_kwh) if total_energy_kwh else 0.0
        linked_eval, link_method = _link_evaluation(batch, evaluations_df)

        planned_co2_g = None if linked_eval is None else float(linked_eval.get("co2_planned_g") or 0.0)
        baseline_co2_g = None if linked_eval is None else float(linked_eval.get("co2_baseline_g") or 0.0)
        actual_vs_planned_percent = None
        if planned_co2_g:
            actual_vs_planned_percent = ((total_co2_g - planned_co2_g) / planned_co2_g) * 100.0
        actual_vs_baseline_percent = None
        if baseline_co2_g:
            actual_vs_baseline_percent = ((baseline_co2_g - total_co2_g) / baseline_co2_g) * 100.0

        planned_start = None if linked_eval is None else pd.to_datetime(linked_eval.get("planned_start"), utc=True).to_pydatetime()
        planned_end = None if linked_eval is None else pd.to_datetime(linked_eval.get("planned_end"), utc=True).to_pydatetime()
        baseline_start = None if linked_eval is None else pd.to_datetime(linked_eval.get("baseline_start"), utc=True).to_pydatetime()
        baseline_end = None if linked_eval is None else pd.to_datetime(linked_eval.get("baseline_end"), utc=True).to_pydatetime()

        realized_rows.append(
            RealizedBatch(
                batch_id=batch_id,
                run_tag=batch[0].run_tag,
                workload_hours=workload_hours,
                actual_start=actual_start,
                actual_end=actual_end,
                total_runtime_seconds=sum(run.runtime_seconds for run in batch),
                actual_avg_ci=float(batch_avg_ci),
                actual_total_energy_kwh=float(total_energy_kwh),
                actual_total_co2_g=float(total_co2_g),
                linked_evaluation_id=None if linked_eval is None else int(linked_eval["id"]),
                linked_planning_policy=None if linked_eval is None else str(linked_eval.get("planning_policy")),
                linked_baseline_policy=None if linked_eval is None else str(linked_eval.get("baseline_policy")),
                planned_start=planned_start,
                planned_end=planned_end,
                baseline_start=baseline_start,
                baseline_end=baseline_end,
                planned_avg_ci=None if linked_eval is None else float(linked_eval.get("avg_ci_planned") or 0.0),
                baseline_avg_ci=None if linked_eval is None else float(linked_eval.get("avg_ci_baseline") or 0.0),
                planned_co2_g=planned_co2_g,
                baseline_co2_g=baseline_co2_g,
                actual_vs_planned_percent=actual_vs_planned_percent,
                actual_vs_baseline_percent=actual_vs_baseline_percent,
                timing_status=_timing_status(actual_start, planned_start, planned_end),
                link_method=link_method,
            )
        )

    if not realized_rows:
        return {
            "summary": None,
            "batches": [],
            "skipped_batches": skipped_batches,
            "error": (
                "Actual CI could not be resolved for the available batch runs."
                if backfill_failed or skipped_batches
                else None
            ),
        }

    summary = {
        "batch_count": len(realized_rows),
        "avg_actual_ci": float(sum(row.actual_avg_ci for row in realized_rows) / len(realized_rows)),
        "total_actual_co2_g": float(sum(row.actual_total_co2_g for row in realized_rows)),
        "avg_actual_vs_planned_percent": float(
            sum(row.actual_vs_planned_percent for row in realized_rows if row.actual_vs_planned_percent is not None)
            / max(sum(1 for row in realized_rows if row.actual_vs_planned_percent is not None), 1)
        ),
        "avg_actual_vs_baseline_percent": float(
            sum(row.actual_vs_baseline_percent for row in realized_rows if row.actual_vs_baseline_percent is not None)
            / max(sum(1 for row in realized_rows if row.actual_vs_baseline_percent is not None), 1)
        ),
        "skipped_batches": skipped_batches,
        "backfill_failed": backfill_failed,
    }
    return {"summary": summary, "batches": [row.to_dict() for row in realized_rows]}
