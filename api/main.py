from __future__ import annotations

import gzip
import json
import os
import threading
import traceback
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

from copy import deepcopy

import numpy as np
import pandas as pd
from dateutil.parser import isoparse
from dotenv import load_dotenv
from fastapi import Body, FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from sqlalchemy import text
from starlette.requests import Request

from src.carbon.metrics import ensure_utc_timestamp
from src.carbon.store import load_forecast_slots
from src.db.connection import get_engine
from src.db.emissions import ensure_table as ensure_emissions_table
from src.db.execution_plan import ensure_table as ensure_execution_plan_table
from src.db.execution_plan import get_latest_plan_snapshot, update_plan_status, upsert_plan_rows
from src.db.job_runs import ensure_table as ensure_job_runs_table
from src.orchestration.run_job import run_with_logging
from src.reports.backtesting import (
    backfill_historical_carbon,
    ensure_table as ensure_backtest_table,
    latest_backtest_payload,
    run_historical_backtest,
)
from src.reports.evaluation import ensure_eval_table, main as run_evaluation_report
from src.reports.experiments import (
    ensure_table as ensure_experiment_table,
    get_latest_experiment,
    run_experiments,
)
from src.reports.realized import analyze_realized_batches
from src.reports.model_comparison import (
    ensure_table as ensure_model_comparison_table,
    latest_model_comparison_payload,
    run_model_comparison,
)
from src.scheduler.calibration import (
    apply_latest_calibration,
    calibrate_models,
    ensure_table as ensure_calibration_table,
    latest_calibration_payload,
)
from src.scheduler.policies import plan_chain
from src.scheduler.profiles import DEFAULT_POLICY, JOB_ORDER, SUPPORTED_POLICIES, canonical_job_order

load_dotenv()

ENGINE = get_engine()
DEBUG_TRACE = os.getenv("DEBUG", "0") == "1"
EXECUTION_TRACKER: dict[str, dict[str, Any]] = {}
EXECUTION_LOCK = threading.Lock()
MAX_TRACKED_EXECUTIONS = 25
RUNNING_STATES = {"queued", "running"}


def read_df(sql: str, params: dict | None = None) -> pd.DataFrame:
    return pd.read_sql(text(sql), ENGINE, params=params or {})


def df_json(df: pd.DataFrame):
    df = df.copy()
    for col in df.columns:
        if pd.api.types.is_datetime64_any_dtype(df[col]):
            df[col] = pd.to_datetime(df[col], utc=True).dt.strftime("%Y-%m-%dT%H:%M:%SZ")

    df = df.replace({np.nan: None})
    df = df.where(df.notna(), None)
    return df.to_dict(orient="records")


def ok(data: Any = None, message: str = "ok"):
    return {"status": "ok", "message": message, "data": data}


def _parse_run_tags(value: Any) -> list[str] | None:
    if value is None:
        return None
    if isinstance(value, str):
        tags = [part.strip() for part in value.split(",")]
        normalized = [tag for tag in tags if tag]
        return normalized or None
    if isinstance(value, (list, tuple, set)):
        normalized = [str(tag).strip() for tag in value if str(tag).strip()]
        return normalized or None
    return None


def _now_utc() -> datetime:
    return datetime.now(timezone.utc)


def _now_iso() -> str:
    return _now_utc().isoformat()


def _trim_execution_tracker():
    with EXECUTION_LOCK:
        if len(EXECUTION_TRACKER) <= MAX_TRACKED_EXECUTIONS:
            return
        ranked = sorted(
            EXECUTION_TRACKER.items(),
            key=lambda item: item[1].get("created_at") or "",
        )
        for execution_id, record in ranked:
            if len(EXECUTION_TRACKER) <= MAX_TRACKED_EXECUTIONS:
                break
            if record.get("status") in RUNNING_STATES:
                continue
            EXECUTION_TRACKER.pop(execution_id, None)


def _append_execution_log(record: dict[str, Any], message: str):
    record.setdefault("logs", []).append(
        {
            "ts": _now_iso(),
            "message": message,
        }
    )


def _current_active_execution() -> dict[str, Any] | None:
    with EXECUTION_LOCK:
        for record in EXECUTION_TRACKER.values():
            if record.get("status") in RUNNING_STATES:
                return deepcopy(record)
    return None


def _get_execution_record(execution_id: str) -> dict[str, Any] | None:
    with EXECUTION_LOCK:
        record = EXECUTION_TRACKER.get(execution_id)
        return deepcopy(record) if record else None


def _create_execution_record(mode: str, payload: dict[str, Any]) -> dict[str, Any]:
    execution_id = uuid4().hex[:12]
    record = {
        "execution_id": execution_id,
        "mode": mode,
        "status": "queued",
        "created_at": _now_iso(),
        "started_at": None,
        "finished_at": None,
        "payload": payload,
        "current_stage": None,
        "current_stage_label": None,
        "current_stage_status": None,
        "current_stage_progress": None,
        "result": None,
        "error": None,
        "logs": [],
        "stages": [],
    }
    _append_execution_log(record, f"Execution queued in mode={mode}")
    with EXECUTION_LOCK:
        EXECUTION_TRACKER[execution_id] = record
    _trim_execution_tracker()
    return deepcopy(record)


app = FastAPI(title="Carbon-Aware ETL API", version="2.0.0")

BASE_DIR = Path(__file__).resolve().parent.parent
WEB_DIR = BASE_DIR / "web"
STATIC_DIR = WEB_DIR / "static"
TEMPLATES_DIR = WEB_DIR / "templates"

app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")
templates = Jinja2Templates(directory=str(TEMPLATES_DIR))
ASSET_VERSION = str(int(datetime.now(timezone.utc).timestamp()))


@app.on_event("shutdown")
def shutdown_event():
    ENGINE.dispose()


@app.on_event("startup")
def startup_event():
    _ensure_operational_tables()
    apply_latest_calibration()


@app.exception_handler(Exception)
async def unhandled_exception_handler(request: Request, exc: Exception):
    content = {"status": "error", "message": str(exc)}
    if DEBUG_TRACE:
        content["detail"] = traceback.format_exc()
    return JSONResponse(status_code=500, content=content)


@app.get("/", response_class=HTMLResponse)
def home(request: Request):
    return templates.TemplateResponse(
        request=request,
        name="index.html",
        context={"request": request, "asset_version": ASSET_VERSION},
    )


def _ensure_operational_tables():
    ensure_job_runs_table()
    ensure_emissions_table()
    ensure_execution_plan_table()
    ensure_eval_table()
    ensure_experiment_table()
    ensure_calibration_table()
    ensure_backtest_table()
    ensure_model_comparison_table()


def _latest_gold_output_summary() -> dict | None:
    import pyarrow.parquet as pq

    files = list((BASE_DIR / "data/gold").rglob("*.parquet"))
    if not files:
        return None

    latest = max(files, key=lambda path: path.stat().st_mtime)
    table = pq.read_table(latest)
    df = table.to_pandas().head(1)
    if df.empty:
        return {"file": str(latest)}

    row = df.iloc[0].to_dict()
    return {
        "file": str(latest),
        "window_hours": row.get("window_hours"),
        "source_partition_count": row.get("source_partition_count"),
        "window_start_utc": row.get("window_start_utc"),
        "window_end_utc": row.get("window_end_utc"),
        "last_modified_at": datetime.fromtimestamp(latest.stat().st_mtime, tz=timezone.utc),
    }


def _timing_status(actual_start: datetime | None, planned_start: datetime, planned_end: datetime) -> str | None:
    if actual_start is None:
        return None
    if actual_start < planned_start:
        return "before_planned_window"
    if actual_start > planned_end:
        return "after_planned_window"
    return "inside_planned_window"


def _summarize_job_result(job_id: str, result_payload: dict | list | None) -> str | None:
    if not isinstance(result_payload, dict):
        return None

    if job_id == "bronze_ingest_hourly":
        return (
            f"requested={result_payload.get('hours_requested', '-')}, "
            f"downloaded={result_payload.get('hours_downloaded', '-')}"
        )
    if job_id == "silver_clean_hourly":
        return (
            f"requested={result_payload.get('hours_requested', '-')}, "
            f"scanned={result_payload.get('scanned', '-')}, "
            f"converted={result_payload.get('converted', '-')}, "
            f"skipped={result_payload.get('skipped', '-')}"
        )
    if job_id == "gold_daily_aggregate":
        return (
            f"requested={result_payload.get('hours_requested', '-')}, "
            f"partitions={result_payload.get('source_partitions', '-')}, "
            f"window={result_payload.get('window_start_utc', '-')} -> {result_payload.get('window_end_utc', '-')}"
        )
    return None


def _latest_results_payload() -> dict | None:
    _ensure_operational_tables()
    plan_df = get_latest_plan_snapshot(JOB_ORDER)
    if plan_df.empty:
        return None

    run_ids = [int(value) for value in plan_df["last_run_id"].dropna().tolist()]
    runs_df = (
        read_df(
            """
            SELECT id, job_id, status, run_tag, workload_hours,
                   started_at, ended_at, runtime_seconds, notes, result_json
            FROM job_runs
            WHERE id = ANY(:run_ids)
            """,
            {"run_ids": run_ids},
        )
        if run_ids
        else pd.DataFrame()
    )

    merged = plan_df.copy()
    if not runs_df.empty:
        merged = merged.merge(
            runs_df,
            left_on="last_run_id",
            right_on="id",
            how="left",
            suffixes=("", "_run"),
        )

    planning_policy = next((str(v) for v in merged["planning_policy"].tolist() if pd.notna(v)), DEFAULT_POLICY)
    declared_workload_hours = next((int(v) for v in merged["workload_hours"].tolist() if pd.notna(v)), 1)
    executed_workload_hours = next((int(v) for v in merged.get("workload_hours_run", pd.Series(dtype=float)).tolist() if pd.notna(v)), None)

    planned_chain_start = pd.to_datetime(merged["planned_start"].min(), utc=True).to_pydatetime()
    planned_chain_end = pd.to_datetime(merged["planned_end"].max(), utc=True).to_pydatetime()
    plan_created_at = pd.to_datetime(merged["created_at"].max(), utc=True).to_pydatetime()
    window_start = pd.to_datetime(merged["window_start_utc"].iloc[-1], utc=True).to_pydatetime()
    window_end = pd.to_datetime(merged["window_end_utc"].iloc[-1], utc=True).to_pydatetime()

    run_started_values = pd.to_datetime(merged.get("started_at", pd.Series(dtype=object)), utc=True, errors="coerce")
    run_ended_values = pd.to_datetime(merged.get("ended_at", pd.Series(dtype=object)), utc=True, errors="coerce")
    execution_started_at = run_started_values.min().to_pydatetime() if run_started_values.notna().any() else None
    execution_completed_at = run_ended_values.max().to_pydatetime() if run_ended_values.notna().any() else None
    run_tags = [str(v) for v in merged.get("run_tag", pd.Series(dtype=object)).tolist() if pd.notna(v)]
    if not run_tags:
        execution_mode = "not_executed"
    elif all(tag == "planned_ui" for tag in run_tags):
        execution_mode = "planned_sequence_replay"
    elif all(tag == "ui" for tag in run_tags):
        execution_mode = "manual_immediate"
    else:
        execution_mode = "mixed"
    execution_timing_status = _timing_status(execution_started_at, planned_chain_start, planned_chain_end)

    run_statuses = [str(v) for v in merged.get("status", pd.Series(dtype=object)).tolist() if pd.notna(v)]
    if not run_statuses:
        execution_status = "not_executed"
    elif any(status == "failed" for status in run_statuses):
        execution_status = "failed"
    elif all(status == "success" for status in run_statuses):
        execution_status = "success"
    else:
        execution_status = "partial"

    eval_df = read_df(
        """
        SELECT id, created_at, job_id, plan_date, planning_policy, baseline_policy,
               workload_hours, window_start_utc, window_end_utc,
               planned_start, planned_end, baseline_start, baseline_end,
               avg_ci_baseline, avg_ci_planned, ci_reduction_percent,
               runtime_seconds, assumed_power_kw, total_energy_kwh,
               deadline_slack_minutes, freshness_delay_minutes, regret_vs_best_g,
               co2_planned_g, co2_baseline_g, co2_saved_g, co2_saved_percent
        FROM evaluation_results
        ORDER BY id DESC
        LIMIT 1
        """
    )
    latest_evaluation = df_json(eval_df)[0] if not eval_df.empty else None
    if latest_evaluation:
        latest_evaluation["planned_matches_baseline"] = (
            latest_evaluation.get("planned_start") == latest_evaluation.get("baseline_start")
            and latest_evaluation.get("planned_end") == latest_evaluation.get("baseline_end")
        )
        latest_evaluation["interpretation"] = (
            "Planned schedule matched the baseline schedule for this window."
            if latest_evaluation["planned_matches_baseline"]
            else "Planned schedule differed from baseline."
        )

    experiments_df = get_latest_experiment()
    latest_experiments = df_json(experiments_df) if not experiments_df.empty else []
    latest_gold = _latest_gold_output_summary()

    job_columns = [
        "job_id",
        "planned_start",
        "planned_end",
        "slot_forecast_gco2_per_kwh",
        "planning_policy",
        "workload_hours",
        "total_runtime_minutes",
        "last_status",
        "last_executed_at",
        "last_run_id",
        "run_tag",
        "started_at",
        "ended_at",
        "runtime_seconds",
        "notes",
        "result_json",
    ]
    plan_jobs = merged[[col for col in job_columns if col in merged.columns]].copy()
    plan_jobs_records = df_json(plan_jobs)
    for row in plan_jobs_records:
        parsed_result = None
        raw_result = row.get("result_json")
        if raw_result:
            try:
                parsed_result = json.loads(raw_result)
            except json.JSONDecodeError:
                parsed_result = None
        row["result_summary"] = parsed_result
        row["actual_output_summary"] = _summarize_job_result(str(row.get("job_id")), parsed_result)

    return {
        "summary": {
            "plan_created_at": plan_created_at,
            "planning_policy": planning_policy,
            "declared_workload_hours": declared_workload_hours,
            "executed_workload_hours": executed_workload_hours,
            "actual_gold_window_hours": latest_gold.get("window_hours") if latest_gold else None,
            "actual_gold_source_partitions": latest_gold.get("source_partition_count") if latest_gold else None,
            "window_start_utc": window_start,
            "window_end_utc": window_end,
            "planned_chain_start": planned_chain_start,
            "planned_chain_end": planned_chain_end,
            "baseline_chain_start": latest_evaluation.get("baseline_start") if latest_evaluation else None,
            "baseline_chain_end": latest_evaluation.get("baseline_end") if latest_evaluation else None,
            "planned_avg_ci": latest_evaluation.get("avg_ci_planned") if latest_evaluation else None,
            "baseline_avg_ci": latest_evaluation.get("avg_ci_baseline") if latest_evaluation else None,
            "co2_saved_percent": latest_evaluation.get("co2_saved_percent") if latest_evaluation else None,
            "execution_started_at": execution_started_at,
            "execution_completed_at": execution_completed_at,
            "execution_status": execution_status,
            "execution_mode": execution_mode,
            "execution_timing_status": execution_timing_status,
        },
        "plan_jobs": plan_jobs_records,
        "latest_gold": latest_gold,
        "latest_evaluation": latest_evaluation,
        "latest_experiments": latest_experiments,
    }


def _evaluation_overall_payload() -> dict:
    ensure_eval_table()
    summary_df = read_df(
        """
        SELECT
          COUNT(*) AS evaluation_count,
          AVG(ci_reduction_percent) AS avg_ci_reduction_percent,
          AVG(co2_saved_percent) AS avg_co2_saved_percent,
          SUM(co2_saved_g) AS total_co2_saved_g,
          AVG(deadline_slack_minutes) AS avg_deadline_slack_minutes,
          AVG(freshness_delay_minutes) AS avg_freshness_delay_minutes,
          AVG(regret_vs_best_g) AS avg_regret_g,
          SUM(CASE WHEN planned_start = baseline_start AND planned_end = baseline_end THEN 1 ELSE 0 END) AS matched_baseline_count,
          MAX(co2_saved_percent) AS best_saved_percent,
          MIN(co2_saved_percent) AS worst_saved_percent
        FROM evaluation_results
        """
    )
    by_policy_df = read_df(
        """
        SELECT
          planning_policy,
          COUNT(*) AS evaluation_count,
          AVG(ci_reduction_percent) AS avg_ci_reduction_percent,
          AVG(co2_saved_percent) AS avg_co2_saved_percent,
          SUM(co2_saved_g) AS total_co2_saved_g,
          AVG(deadline_slack_minutes) AS avg_deadline_slack_minutes,
          AVG(freshness_delay_minutes) AS avg_freshness_delay_minutes,
          SUM(CASE WHEN planned_start = baseline_start AND planned_end = baseline_end THEN 1 ELSE 0 END) AS matched_baseline_count
        FROM evaluation_results
        GROUP BY planning_policy
        ORDER BY avg_co2_saved_percent DESC NULLS LAST, planning_policy
        """
    )
    summary = df_json(summary_df)[0] if not summary_df.empty else {}
    return {
        "summary": summary,
        "by_policy": df_json(by_policy_df),
    }


def _latest_path(paths: list[Path]) -> Path | None:
    if not paths:
        return None
    return max(paths, key=lambda path: path.stat().st_mtime)


def _parse_bronze_hour_from_name(path: Path) -> datetime | None:
    try:
        token = path.name.replace("pageviews-", "").replace(".gz", "")
        return datetime.strptime(token, "%Y%m%d-%H0000").replace(tzinfo=timezone.utc)
    except Exception:
        return None


def _parse_silver_hour_from_path(path: Path) -> datetime | None:
    try:
        hour_part = path.parent.name.split("=")[1]
        date_part = path.parent.parent.name.split("=")[1]
        return datetime.strptime(f"{date_part}{hour_part}", "%Y%m%d%H").replace(tzinfo=timezone.utc)
    except Exception:
        return None


def _serialize_json_safe(value: Any):
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, pd.Timestamp):
        return value.to_pydatetime().isoformat()
    if isinstance(value, np.generic):
        return value.item()
    return value


def _json_safe_dict(payload: dict[str, Any]) -> dict[str, Any]:
    return {key: _serialize_json_safe(value) for key, value in payload.items()}


def _data_layer_overview() -> dict:
    import pyarrow.parquet as pq

    bronze_files = list((BASE_DIR / "data/bronze/wiki_pageviews").rglob("*.gz"))
    silver_files = list((BASE_DIR / "data/silver/wiki_pageviews").rglob("data.parquet"))
    gold_files = list((BASE_DIR / "data/gold").rglob("*.parquet"))

    latest_bronze = _latest_path(bronze_files)
    latest_silver = _latest_path(silver_files)
    latest_gold = _latest_path(gold_files)

    bronze = _json_safe_dict({
        "layer": "bronze",
        "description": "Raw Wikimedia hourly pageview dumps stored as downloaded gzip files.",
        "purpose": "Preserve the original source data exactly as ingested so the pipeline remains reproducible and auditable.",
        "file_count": len(bronze_files),
        "latest_file": str(latest_bronze) if latest_bronze else None,
        "latest_hour_utc": _parse_bronze_hour_from_name(latest_bronze).isoformat() if latest_bronze and _parse_bronze_hour_from_name(latest_bronze) else None,
        "latest_modified_at": datetime.fromtimestamp(latest_bronze.stat().st_mtime, tz=timezone.utc) if latest_bronze else None,
    })

    silver = _json_safe_dict({
        "layer": "silver",
        "description": "Structured parquet partitions with typed columns for project, article, views, and bytes sent.",
        "purpose": "Turn raw text lines into a clean, queryable dataset that downstream jobs can scan consistently.",
        "partition_count": len(silver_files),
        "latest_partition": str(latest_silver) if latest_silver else None,
        "latest_partition_hour_utc": _parse_silver_hour_from_path(latest_silver).isoformat() if latest_silver and _parse_silver_hour_from_path(latest_silver) else None,
        "latest_modified_at": datetime.fromtimestamp(latest_silver.stat().st_mtime, tz=timezone.utc) if latest_silver else None,
        "latest_row_count": None,
        "columns": [],
    })
    if latest_silver:
        table = pq.read_table(latest_silver)
        silver["latest_row_count"] = int(table.num_rows)
        silver["columns"] = list(table.schema.names)

    gold = _json_safe_dict({
        "layer": "gold",
        "description": "Aggregated analytics output that ranks top pages over the requested workload window.",
        "purpose": "Produce a business-friendly artifact that demonstrates why carbon-aware ETL still delivers analytics-ready value.",
        "file_count": len(gold_files),
        "latest_file": str(latest_gold) if latest_gold else None,
        "latest_modified_at": datetime.fromtimestamp(latest_gold.stat().st_mtime, tz=timezone.utc) if latest_gold else None,
        "latest_row_count": None,
        "columns": [],
        "window_hours": None,
        "source_partition_count": None,
        "window_start_utc": None,
        "window_end_utc": None,
        "top_example": None,
    })
    if latest_gold:
        table = pq.read_table(latest_gold)
        gold["latest_row_count"] = int(table.num_rows)
        gold["columns"] = list(table.schema.names)
        gold_df = table.to_pandas().head(1)
        if not gold_df.empty:
            row = gold_df.iloc[0].to_dict()
            gold["window_hours"] = _serialize_json_safe(row.get("window_hours"))
            gold["source_partition_count"] = _serialize_json_safe(row.get("source_partition_count"))
            gold["window_start_utc"] = _serialize_json_safe(row.get("window_start_utc"))
            gold["window_end_utc"] = _serialize_json_safe(row.get("window_end_utc"))
            gold["top_example"] = _json_safe_dict({
                "project": row.get("project"),
                "article": row.get("article"),
                "views": row.get("views"),
                "rank": row.get("rank"),
            })

    return {"bronze": bronze, "silver": silver, "gold": gold}


def _create_and_store_plan(
    jobs: list[str],
    window_start_utc: datetime,
    window_end_utc: datetime,
    policy_name: str,
    workload_hours: int,
):
    selected_jobs = canonical_job_order(jobs)
    if not selected_jobs:
        raise HTTPException(status_code=400, detail="No supported jobs selected.")
    if policy_name not in SUPPORTED_POLICIES:
        raise HTTPException(status_code=400, detail=f"Unsupported policy. Use one of: {', '.join(SUPPORTED_POLICIES)}")

    slots = load_forecast_slots(window_start_utc, window_end_utc)
    result = plan_chain(
        slots=slots,
        job_ids=selected_jobs,
        window_start_utc=window_start_utc,
        window_end_utc=window_end_utc,
        policy_name=policy_name,
        workload_hours=workload_hours,
    )

    plan_rows = [
        {
            "job_id": job.job_id,
            "planned_start": job.planned_start,
            "planned_end": job.planned_end,
            "avg_ci": job.avg_ci,
        }
        for job in result.jobs
    ]
    upsert_plan_rows(
        plan_date=ensure_utc_timestamp(window_start_utc).date(),
        rows=plan_rows,
        window_start_utc=window_start_utc,
        window_end_utc=window_end_utc,
        planning_policy=policy_name,
        workload_hours=workload_hours,
        total_runtime_minutes=result.total_runtime_minutes,
    )
    return result


def _last_run_id() -> int:
    df = read_df("SELECT id FROM job_runs ORDER BY id DESC LIMIT 1")
    return 0 if df.empty else int(df["id"].iloc[0])


def _job_label(job: str) -> str:
    mapping = {
        "bronze": "Bronze",
        "silver": "Silver",
        "gold": "Gold",
        "bronze_ingest_hourly": "Bronze",
        "silver_clean_hourly": "Silver",
        "gold_daily_aggregate": "Gold",
    }
    return mapping.get(job, job)


def _job_api_name(plan_job_id: str) -> str:
    mapping = {
        "bronze_ingest_hourly": "bronze",
        "silver_clean_hourly": "silver",
        "gold_daily_aggregate": "gold",
    }
    if plan_job_id not in mapping:
        raise HTTPException(status_code=400, detail=f"Unsupported planned job_id: {plan_job_id}")
    return mapping[plan_job_id]


def has_any_bronze_files() -> bool:
    base = BASE_DIR / "data/bronze/wiki_pageviews"
    return base.exists() and any(base.rglob("*.gz"))


def has_any_silver_files() -> bool:
    base = BASE_DIR / "data/silver/wiki_pageviews"
    return base.exists() and any(base.rglob("*.parquet"))


def _build_planned_execution_context(job_ids: list[str] | None = None, respect_plan_start: bool = False) -> dict:
    selected_jobs = canonical_job_order(job_ids or JOB_ORDER)
    plan_rows = get_latest_plan_snapshot(selected_jobs)
    if plan_rows.empty:
        raise HTTPException(status_code=400, detail="No stored execution plan found for the selected jobs.")

    if len(plan_rows) != len(selected_jobs):
        found = set(plan_rows["job_id"])
        missing = [job_id for job_id in selected_jobs if job_id not in found]
        raise HTTPException(
            status_code=400,
            detail=f"Stored execution plan is missing rows for: {', '.join(missing)}",
        )

    workload_values = {int(v) for v in plan_rows["workload_hours"].dropna().tolist() if int(v) > 0}
    workload_hours = workload_values.pop() if workload_values else 1
    if workload_values:
        raise HTTPException(status_code=400, detail="Stored execution plan has inconsistent workload_hours values.")

    policy_values = [str(v) for v in plan_rows["planning_policy"].dropna().tolist()]
    planning_policy = policy_values[0] if policy_values else DEFAULT_POLICY

    first_start = pd.to_datetime(plan_rows["planned_start"].min(), utc=True).to_pydatetime()
    last_end = pd.to_datetime(plan_rows["planned_end"].max(), utc=True).to_pydatetime()
    now = _now_utc()

    if now < first_start:
        timing_status = "before_planned_window"
        offset_minutes = int(round((first_start - now).total_seconds() / 60.0))
    elif now > last_end:
        timing_status = "after_planned_window"
        offset_minutes = int(round((now - last_end).total_seconds() / 60.0))
    else:
        timing_status = "inside_planned_window"
        offset_minutes = 0

    if respect_plan_start and now < first_start:
        raise HTTPException(
            status_code=400,
            detail=f"Planned run starts at {first_start.isoformat()}. Wait until that time or run without respecting plan start.",
        )

    order_map = {job_id: index for index, job_id in enumerate(selected_jobs)}
    sorted_rows = plan_rows.copy()
    sorted_rows["job_order_rank"] = sorted_rows["job_id"].map(order_map)
    sorted_rows = sorted_rows.sort_values("job_order_rank").reset_index(drop=True)

    return {
        "selected_jobs": selected_jobs,
        "plan_rows": sorted_rows,
        "workload_hours": workload_hours,
        "planning_policy": planning_policy,
        "timing_status": timing_status,
        "offset_from_plan_minutes": offset_minutes,
        "first_planned_start": first_start,
        "last_planned_end": last_end,
    }


def _register_stage_start(record: dict[str, Any], stage_payload: dict[str, Any]) -> int:
    with EXECUTION_LOCK:
        stored = EXECUTION_TRACKER.get(record["execution_id"])
        if stored is None:
            return -1
        stored.setdefault("stages", []).append(stage_payload)
        stored["current_stage"] = stage_payload.get("job_id")
        stored["current_stage_label"] = stage_payload.get("label")
        stored["current_stage_status"] = "running"
        stored["current_stage_progress"] = {
            "phase": "starting",
            "current": 0,
            "total": stage_payload.get("total_stages"),
            "message": f"{stage_payload.get('label')} stage started",
        }
        _append_execution_log(stored, f"{stage_payload.get('label')} stage started")
        return len(stored["stages"]) - 1


def _update_stage_progress(execution_id: str, stage_index: int, event: dict[str, Any]):
    with EXECUTION_LOCK:
        stored = EXECUTION_TRACKER.get(execution_id)
        if stored is None or stage_index >= len(stored.get("stages", [])):
            return
        stage = stored["stages"][stage_index]
        safe_event = {key: _serialize_json_safe(value) for key, value in event.items()}
        stage["progress"] = safe_event
        stored["current_stage"] = stage.get("job_id")
        stored["current_stage_label"] = stage.get("label")
        stored["current_stage_status"] = "running"
        stored["current_stage_progress"] = safe_event
        if safe_event.get("log"):
            _append_execution_log(stored, str(safe_event.get("message") or f"{stage.get('label')} progress update"))


def _register_stage_end(execution_id: str, stage_index: int, status: str, result: Any = None, error: str | None = None):
    with EXECUTION_LOCK:
        stored = EXECUTION_TRACKER.get(execution_id)
        if stored is None or stage_index >= len(stored.get("stages", [])):
            return
        stage = stored["stages"][stage_index]
        stage["status"] = status
        stage["ended_at"] = _now_iso()
        if result is not None:
            stage["result"] = result
        if error:
            stage["error"] = error
        stored["current_stage"] = stage.get("job_id")
        stored["current_stage_label"] = stage.get("label")
        stored["current_stage_status"] = status
        if status == "success":
            _append_execution_log(stored, f"{stage.get('label')} stage completed")
        else:
            _append_execution_log(stored, f"{stage.get('label')} stage failed: {error}")


def _set_execution_running(execution_id: str):
    with EXECUTION_LOCK:
        stored = EXECUTION_TRACKER.get(execution_id)
        if stored is None:
            return
        stored["status"] = "running"
        stored["started_at"] = _now_iso()
        _append_execution_log(stored, "Execution started")


def _set_execution_finished(execution_id: str, status: str, result: Any = None, error: str | None = None):
    with EXECUTION_LOCK:
        stored = EXECUTION_TRACKER.get(execution_id)
        if stored is None:
            return
        stored["status"] = status
        stored["finished_at"] = _now_iso()
        stored["result"] = result
        stored["error"] = error
        if status == "success":
            _append_execution_log(stored, "Execution finished successfully")
        elif error:
            _append_execution_log(stored, f"Execution failed: {error}")


def _run_etl_job(
    job: str,
    hours: int,
    run_tag: str = "ui",
    note_context: str | None = None,
    progress_callback=None,
):
    job = job.lower().strip()
    workload_hours = max(int(hours), 1)
    note_prefix = note_context or "UI run"

    if job == "bronze":
        from src.etl.wiki_bronze import run_bronze

        summary = run_with_logging(
            "bronze_ingest_hourly",
            lambda: run_bronze(hours=workload_hours, progress_callback=progress_callback),
            notes=f"{note_prefix} | workload_hours={workload_hours}",
            run_tag=run_tag,
            workload_hours=workload_hours,
        )
        run_id = _last_run_id()
        if run_id:
            update_plan_status("bronze_ingest_hourly", "success", run_id)
        return summary

    if job == "silver":
        if not has_any_bronze_files():
            raise HTTPException(
                status_code=400,
                detail="Silver depends on Bronze. Run Bronze first (no bronze .gz files found).",
            )

        from src.etl.wiki_silver import run_silver

        summary = run_with_logging(
            "silver_clean_hourly",
            lambda: run_silver(hours=workload_hours, progress_callback=progress_callback),
            notes=f"{note_prefix} | workload_hours={workload_hours}",
            run_tag=run_tag,
            workload_hours=workload_hours,
        )
        run_id = _last_run_id()
        if run_id:
            update_plan_status("silver_clean_hourly", "success", run_id)
        return summary

    if job == "gold":
        if not has_any_silver_files():
            raise HTTPException(
                status_code=400,
                detail="Gold depends on Silver. Run Silver first (no silver parquet found).",
            )

        from src.etl.wiki_gold import run_gold

        summary = run_with_logging(
            "gold_daily_aggregate",
            lambda: run_gold(hours=workload_hours, progress_callback=progress_callback),
            notes=f"{note_prefix} | workload_hours={workload_hours}",
            run_tag=run_tag,
            workload_hours=workload_hours,
        )
        run_id = _last_run_id()
        if run_id:
            update_plan_status("gold_daily_aggregate", "success", run_id)
        return summary

    if job == "pipeline":
        results = []
        for stage in ("bronze", "silver", "gold"):
            try:
                results.append({"job": stage, "result": _run_etl_job(stage, workload_hours, progress_callback=progress_callback)})
            except HTTPException as exc:
                detail = exc.detail if isinstance(exc.detail, str) else str(exc.detail)
                raise HTTPException(
                    status_code=exc.status_code,
                    detail=f"Pipeline failed during {stage}: {detail}",
                ) from exc
            except Exception as exc:
                raise HTTPException(
                    status_code=500,
                    detail=f"Pipeline failed during {stage}: {exc}",
                ) from exc
        return results

    raise HTTPException(status_code=400, detail="Invalid job param. Use bronze|silver|gold|pipeline")


def _run_planned_jobs(
    job_ids: list[str] | None = None,
    respect_plan_start: bool = False,
    stage_callback=None,
) -> dict:
    context = _build_planned_execution_context(job_ids=job_ids, respect_plan_start=respect_plan_start)
    executed = []
    for _, row in context["plan_rows"].iterrows():
        api_job = _job_api_name(str(row["job_id"]))
        planned_start = pd.to_datetime(row["planned_start"], utc=True).to_pydatetime()
        planned_end = pd.to_datetime(row["planned_end"], utc=True).to_pydatetime()
        result = _run_etl_job(
            api_job,
            context["workload_hours"],
            run_tag="planned_ui",
            note_context=(
                "Planned execution"
                f" | planning_policy={context['planning_policy']}"
                f" | planned_start={planned_start.isoformat()}"
                f" | planned_end={planned_end.isoformat()}"
                f" | timing_status={context['timing_status']}"
            ),
            progress_callback=stage_callback,
        )
        executed.append(
            {
                "job_id": row["job_id"],
                "planned_start": planned_start.isoformat(),
                "planned_end": planned_end.isoformat(),
                "result": result,
            }
        )

    return {
        "execution_mode": "planned_sequence_immediate",
        "planning_policy": context["planning_policy"],
        "workload_hours": context["workload_hours"],
        "timing_status": context["timing_status"],
        "offset_from_plan_minutes": context["offset_from_plan_minutes"],
        "first_planned_start": context["first_planned_start"].isoformat(),
        "last_planned_end": context["last_planned_end"].isoformat(),
        "jobs": executed,
    }


def _annotate_execution_payload(execution_id: str, extra_payload: dict[str, Any]):
    with EXECUTION_LOCK:
        stored = EXECUTION_TRACKER.get(execution_id)
        if stored is None:
            return
        payload = stored.setdefault("payload", {})
        for key, value in extra_payload.items():
            payload[key] = _serialize_json_safe(value)


def _execute_stage_job(
    execution_id: str,
    stage_job_id: str,
    api_job: str,
    workload_hours: int,
    run_tag: str,
    note_context: str,
    sequence_index: int,
    total_stages: int,
    planned_start: str | None = None,
    planned_end: str | None = None,
) -> dict:
    stage_payload = {
        "job_id": stage_job_id,
        "api_job": api_job,
        "label": _job_label(stage_job_id),
        "status": "running",
        "started_at": _now_iso(),
        "ended_at": None,
        "sequence_index": sequence_index,
        "total_stages": total_stages,
        "workload_hours": workload_hours,
        "planned_start": planned_start,
        "planned_end": planned_end,
        "progress": {
            "phase": "starting",
            "current": 0,
            "total": total_stages,
            "message": f"{_job_label(stage_job_id)} stage starting",
        },
    }
    stage_index = _register_stage_start({"execution_id": execution_id}, stage_payload)

    def progress_callback(event: dict):
        _update_stage_progress(execution_id, stage_index, event)

    try:
        result = _run_etl_job(
            api_job,
            workload_hours,
            run_tag=run_tag,
            note_context=note_context,
            progress_callback=progress_callback,
        )
        _register_stage_end(execution_id, stage_index, "success", result=result)
        return {
            "job_id": stage_job_id,
            "planned_start": planned_start,
            "planned_end": planned_end,
            "result": result,
        }
    except Exception as exc:
        _register_stage_end(execution_id, stage_index, "failed", error=str(exc))
        raise


def _run_background_execution(execution_id: str, mode: str, payload: dict[str, Any]):
    try:
        _set_execution_running(execution_id)

        if mode == "single":
            job = str(payload["job"])
            hours = max(int(payload.get("hours", 1)), 1)
            result = _execute_stage_job(
                execution_id=execution_id,
                stage_job_id=job,
                api_job=job,
                workload_hours=hours,
                run_tag="ui",
                note_context="UI run",
                sequence_index=1,
                total_stages=1,
            )
            _set_execution_finished(execution_id, "success", result={"job": job, "result": result["result"]})
            return

        if mode == "full_chain":
            hours = max(int(payload.get("hours", 1)), 1)
            stages = ["bronze", "silver", "gold"]
            results = []
            for index, stage in enumerate(stages, start=1):
                results.append(
                    {
                        "job": stage,
                        "result": _execute_stage_job(
                            execution_id=execution_id,
                            stage_job_id=stage,
                            api_job=stage,
                            workload_hours=hours,
                            run_tag="ui",
                            note_context="UI run",
                            sequence_index=index,
                            total_stages=len(stages),
                        )["result"],
                    }
                )
            _set_execution_finished(execution_id, "success", result=results)
            return

        if mode == "selected":
            selected_jobs = [str(job).lower().strip() for job in payload.get("jobs", [])]
            if not selected_jobs:
                raise HTTPException(status_code=400, detail="Select at least one job to run.")
            hours = max(int(payload.get("hours", 1)), 1)
            results = []
            for index, stage in enumerate(selected_jobs, start=1):
                results.append(
                    {
                        "job": stage,
                        "result": _execute_stage_job(
                            execution_id=execution_id,
                            stage_job_id=stage,
                            api_job=stage,
                            workload_hours=hours,
                            run_tag="ui",
                            note_context="UI run",
                            sequence_index=index,
                            total_stages=len(selected_jobs),
                        )["result"],
                    }
                )
            _set_execution_finished(execution_id, "success", result=results)
            return

        if mode == "planned":
            jobs = payload.get("jobs")
            respect_plan_start = bool(payload.get("respect_plan_start", False))
            context = _build_planned_execution_context(job_ids=jobs, respect_plan_start=respect_plan_start)
            _annotate_execution_payload(
                execution_id,
                {
                    "planning_policy": context["planning_policy"],
                    "workload_hours": context["workload_hours"],
                    "timing_status": context["timing_status"],
                    "offset_from_plan_minutes": context["offset_from_plan_minutes"],
                    "first_planned_start": context["first_planned_start"],
                    "last_planned_end": context["last_planned_end"],
                },
            )
            executed = []
            for index, row in enumerate(context["plan_rows"].itertuples(index=False), start=1):
                planned_start = pd.to_datetime(row.planned_start, utc=True).to_pydatetime().isoformat()
                planned_end = pd.to_datetime(row.planned_end, utc=True).to_pydatetime().isoformat()
                executed.append(
                    _execute_stage_job(
                        execution_id=execution_id,
                        stage_job_id=str(row.job_id),
                        api_job=_job_api_name(str(row.job_id)),
                        workload_hours=context["workload_hours"],
                        run_tag="planned_ui",
                        note_context=(
                            "Planned execution"
                            f" | planning_policy={context['planning_policy']}"
                            f" | planned_start={planned_start}"
                            f" | planned_end={planned_end}"
                            f" | timing_status={context['timing_status']}"
                        ),
                        sequence_index=index,
                        total_stages=len(context["selected_jobs"]),
                        planned_start=planned_start,
                        planned_end=planned_end,
                    )
                )
            result = {
                "execution_mode": "planned_sequence_immediate",
                "planning_policy": context["planning_policy"],
                "workload_hours": context["workload_hours"],
                "timing_status": context["timing_status"],
                "offset_from_plan_minutes": context["offset_from_plan_minutes"],
                "first_planned_start": context["first_planned_start"].isoformat(),
                "last_planned_end": context["last_planned_end"].isoformat(),
                "jobs": executed,
            }
            _set_execution_finished(execution_id, "success", result=result)
            return

        raise HTTPException(status_code=400, detail=f"Unsupported execution mode: {mode}")
    except Exception as exc:
        detail = exc.detail if isinstance(exc, HTTPException) and isinstance(exc.detail, str) else str(exc)
        _set_execution_finished(execution_id, "failed", error=detail)


def _start_background_execution(mode: str, payload: dict[str, Any]) -> dict[str, Any]:
    active = _current_active_execution()
    if active:
        raise HTTPException(
            status_code=409,
            detail=f"Another execution is already active ({active.get('execution_id')}). Wait for it to finish.",
        )
    record = _create_execution_record(mode, payload)
    thread = threading.Thread(
        target=_run_background_execution,
        args=(record["execution_id"], mode, deepcopy(payload)),
        daemon=True,
    )
    thread.start()
    return record


@app.post("/api/admin/reset_execution_db")
def reset_execution_db():
    _ensure_operational_tables()
    tables = [
        "job_emissions",
        "job_runs",
        "evaluation_results",
        "experiment_results",
        "execution_plan",
    ]
    with ENGINE.begin() as conn:
        for table_name in tables:
            conn.execute(text(f"TRUNCATE TABLE {table_name} RESTART IDENTITY;"))
    return ok(None, "Execution DB reset complete")


@app.post("/api/admin/reset_data_folders")
def reset_data_folders():
    import shutil

    for rel in ("data/bronze", "data/silver", "data/gold"):
        path = BASE_DIR / rel
        if path.exists():
            shutil.rmtree(path)
        path.mkdir(parents=True, exist_ok=True)
    return ok(None, "Data folders reset complete")


@app.post("/api/forecast/refresh")
def refresh_forecast():
    from src.carbon.fetch_forecast import fetch_next_48h, write_to_postgres

    df = fetch_next_48h()
    rows_upserted = write_to_postgres(df)
    return ok({"rows_upserted": int(rows_upserted)}, "Forecast refreshed")


@app.get("/api/forecast")
def get_forecast(
    limit: int = Query(5000, ge=1, le=100000),
    scope: str = Query("all", pattern="^(all|recent)$"),
):
    params: dict[str, Any] = {"limit": limit}
    sql = """
        SELECT from_time, to_time, forecast_gco2_per_kwh, index_band
        FROM carbon_forecast
    """
    if scope == "recent":
        params["cutoff"] = datetime.now(timezone.utc) - timedelta(hours=1)
        sql += " WHERE to_time >= :cutoff"
    sql += " ORDER BY from_time LIMIT :limit"
    df = read_df(sql, params)
    return ok(df_json(df))


@app.get("/api/forecast/current")
def get_current_forecast_value():
    now = datetime.now(timezone.utc)
    df = read_df(
        """
        SELECT from_time, to_time, forecast_gco2_per_kwh, index_band
        FROM carbon_forecast
        WHERE from_time <= :now AND to_time > :now
        ORDER BY from_time DESC
        LIMIT 1
        """,
        {"now": now},
    )
    if df.empty:
        return ok(None, "No current slot found. Refresh forecast first.")
    return ok(df_json(df)[0])


@app.post("/api/plan/create_default")
def create_plan_default():
    now = datetime.now(timezone.utc)
    window_start_utc = now + timedelta(hours=1)
    window_end_utc = window_start_utc + timedelta(hours=8)
    result = _create_and_store_plan(
        jobs=JOB_ORDER,
        window_start_utc=window_start_utc,
        window_end_utc=window_end_utc,
        policy_name=DEFAULT_POLICY,
        workload_hours=1,
    )
    return ok(result.to_summary_dict(), "Default plan created")


@app.post("/api/plan/create_custom")
def create_custom_plan(payload: dict = Body(...)):
    jobs = payload.get("jobs", [])
    ws = payload.get("window_start_utc")
    we = payload.get("window_end_utc")
    policy_name = payload.get("policy", DEFAULT_POLICY)
    workload_hours = max(int(payload.get("workload_hours", 1)), 1)

    if not jobs:
        raise HTTPException(status_code=400, detail="jobs list required")
    if not ws or not we:
        raise HTTPException(status_code=400, detail="window_start_utc and window_end_utc required")

    window_start_utc = isoparse(ws)
    window_end_utc = isoparse(we)
    if window_start_utc >= window_end_utc:
        raise HTTPException(status_code=400, detail="window_start must be before window_end")

    result = _create_and_store_plan(
        jobs=jobs,
        window_start_utc=window_start_utc,
        window_end_utc=window_end_utc,
        policy_name=policy_name,
        workload_hours=workload_hours,
    )
    return ok(result.to_summary_dict(), "Custom plan created")


@app.get("/api/plan/recent")
def recent_plans(limit: int = Query(50, ge=1, le=500)):
    ensure_execution_plan_table()
    df = read_df(
        """
        SELECT plan_date, job_id, planned_start, planned_end,
               slot_forecast_gco2_per_kwh, planning_policy, workload_hours,
               total_runtime_minutes, last_status, last_executed_at, created_at
        FROM execution_plan
        ORDER BY created_at DESC
        LIMIT :limit
        """,
        {"limit": limit},
    )
    return ok(df_json(df))


@app.post("/api/etl/run")
def run_etl(
    job: str = Query(..., description="bronze|silver|gold|pipeline"),
    hours: int = Query(1, ge=1, le=168),
):
    result = _run_etl_job(job, hours)
    return ok(result, f"{job} executed")


@app.post("/api/etl/run_selected")
def run_selected(payload: dict = Body(...)):
    jobs = payload.get("jobs", [])
    workload_hours = max(int(payload.get("hours", 1)), 1)
    if not jobs:
        raise HTTPException(status_code=400, detail="jobs list required")

    results = [{"job": job, "result": _run_etl_job(job, workload_hours)} for job in jobs]
    return ok(results, "Selected ETL jobs executed")


@app.post("/api/etl/run_planned")
def run_planned(payload: dict | None = Body(default=None)):
    payload = payload or {}
    jobs = payload.get("jobs")
    respect_plan_start = bool(payload.get("respect_plan_start", False))
    result = _run_planned_jobs(job_ids=jobs, respect_plan_start=respect_plan_start)
    return ok(result, "Planned jobs executed")


@app.post("/api/etl/start")
def start_etl_execution(payload: dict = Body(...)):
    mode = str(payload.get("mode", "")).strip().lower()
    if mode not in {"single", "full_chain", "selected", "planned"}:
        raise HTTPException(status_code=400, detail="mode must be one of: single, full_chain, selected, planned")

    normalized_payload = dict(payload)
    if mode == "single":
        job = str(payload.get("job", "")).strip().lower()
        if job not in {"bronze", "silver", "gold"}:
            raise HTTPException(status_code=400, detail="single mode requires job=bronze|silver|gold")
        normalized_payload["job"] = job
        normalized_payload["hours"] = max(int(payload.get("hours", 1)), 1)
    elif mode in {"full_chain", "selected"}:
        normalized_payload["hours"] = max(int(payload.get("hours", 1)), 1)
        if mode == "selected":
            jobs = [str(job).strip().lower() for job in payload.get("jobs", [])]
            if not jobs:
                raise HTTPException(status_code=400, detail="selected mode requires jobs")
            normalized_payload["jobs"] = jobs
    elif mode == "planned":
        jobs = payload.get("jobs")
        respect_plan_start = bool(payload.get("respect_plan_start", False))
        planned_context = _build_planned_execution_context(job_ids=jobs, respect_plan_start=respect_plan_start)
        normalized_payload["jobs"] = planned_context["selected_jobs"]
        normalized_payload["respect_plan_start"] = respect_plan_start
        normalized_payload["workload_hours"] = planned_context["workload_hours"]
        normalized_payload["planning_policy"] = planned_context["planning_policy"]
        normalized_payload["timing_status"] = planned_context["timing_status"]
        normalized_payload["offset_from_plan_minutes"] = planned_context["offset_from_plan_minutes"]
        normalized_payload["first_planned_start"] = planned_context["first_planned_start"].isoformat()
        normalized_payload["last_planned_end"] = planned_context["last_planned_end"].isoformat()

    record = _start_background_execution(mode=mode, payload=normalized_payload)
    return ok(record, "Execution started")


@app.get("/api/etl/status/{execution_id}")
def get_etl_execution_status(execution_id: str):
    record = _get_execution_record(execution_id)
    if not record:
        raise HTTPException(status_code=404, detail="Execution not found")
    return ok(record)


@app.get("/api/etl/active")
def get_active_etl_execution():
    return ok(_current_active_execution())


@app.get("/api/runs")
def get_runs(limit: int = Query(50, ge=1, le=500)):
    ensure_job_runs_table()
    df = read_df(
        """
        SELECT id, job_id, status, run_tag, workload_hours,
               started_at, ended_at, runtime_seconds, notes
        FROM job_runs
        ORDER BY id DESC
        LIMIT :limit
        """,
        {"limit": limit},
    )
    return ok(df_json(df))


@app.post("/api/emissions/recompute")
def recompute_emissions():
    from src.carbon.emissions_calc import process_new_runs

    process_new_runs()
    return ok(None, "Emissions recomputed")


@app.get("/api/emissions")
def get_emissions(limit: int = Query(50, ge=1, le=500)):
    df = read_df(
        """
        SELECT id, job_run_id, job_id, runtime_seconds, avg_carbon_gco2_per_kwh,
               assumed_power_kw, energy_kwh, co2_g, method, created_at
        FROM job_emissions
        ORDER BY id DESC
        LIMIT :limit
        """,
        {"limit": limit},
    )
    return ok(df_json(df))


@app.post("/api/calibration/run")
def run_calibration(payload: dict | None = Body(default=None)):
    payload = payload or {}
    apply_now = bool(payload.get("apply", True))
    allow_power_from_emissions = bool(payload.get("allow_power_from_emissions", False))
    scope = payload.get("scope")
    run_tags = _parse_run_tags(payload.get("run_tags"))
    result = calibrate_models(
        apply=apply_now,
        allow_power_from_emissions=allow_power_from_emissions,
        scope=scope,
        run_tags=run_tags,
    )
    return ok(result, "Calibration executed")


@app.get("/api/calibration/latest")
def calibration_latest(scope: str | None = Query(None)):
    payload = latest_calibration_payload(calibration_scope=scope)
    if payload is None:
        return ok(None, "No model_calibrations yet")
    return ok(payload)


@app.post("/api/experiments/run")
def run_policy_experiments(payload: dict = Body(...)):
    jobs = payload.get("jobs", JOB_ORDER)
    ws = payload.get("window_start_utc")
    we = payload.get("window_end_utc")
    policies = payload.get("policies")
    workload_hours = max(int(payload.get("workload_hours", 1)), 1)

    if not ws or not we:
        raise HTTPException(status_code=400, detail="window_start_utc and window_end_utc required")

    window_start_utc = isoparse(ws)
    window_end_utc = isoparse(we)
    if window_start_utc >= window_end_utc:
        raise HTTPException(status_code=400, detail="window_start must be before window_end")

    records = run_experiments(
        window_start_utc=window_start_utc,
        window_end_utc=window_end_utc,
        jobs=jobs,
        workload_hours=workload_hours,
        policies=policies,
    )
    return ok(records, "Policy comparison executed")


@app.get("/api/experiments/latest")
def latest_experiment():
    ensure_experiment_table()
    df = get_latest_experiment()
    if df.empty:
        return ok([], "No experiment_results yet")
    return ok(df_json(df))


@app.post("/api/research/backfill_history")
def research_backfill_history(payload: dict = Body(...)):
    ws = payload.get("history_start_utc")
    we = payload.get("history_end_utc")
    if not ws or not we:
        raise HTTPException(status_code=400, detail="history_start_utc and history_end_utc required")

    history_start_utc = isoparse(ws)
    history_end_utc = isoparse(we)
    if history_start_utc >= history_end_utc:
        raise HTTPException(status_code=400, detail="history_start_utc must be before history_end_utc")

    result = backfill_historical_carbon(history_start_utc, history_end_utc)
    return ok(result, "Historical carbon data backfilled")


@app.post("/api/research/backtest/run")
def research_backtest_run(payload: dict = Body(...)):
    history_start_raw = payload.get("history_start_utc")
    history_end_raw = payload.get("history_end_utc")
    if history_start_raw and history_end_raw:
        history_start_utc = isoparse(history_start_raw)
        history_end_utc = isoparse(history_end_raw)
    else:
        lookback_days = max(int(payload.get("lookback_days", 14)), 1)
        history_end_utc = datetime.now(timezone.utc)
        history_start_utc = history_end_utc - timedelta(days=lookback_days)

    if history_start_utc >= history_end_utc:
        raise HTTPException(status_code=400, detail="history_start_utc must be before history_end_utc")

    workload_hours_options = payload.get("workload_hours_options") or [1, 3, 6, 12, 24]
    window_hours_options = payload.get("window_hours_options") or [8, 12, 24]
    max_scenarios = max(int(payload.get("max_scenarios", 36)), 1)
    stride_hours = max(int(payload.get("stride_hours", 6)), 1)
    jobs = payload.get("jobs") or JOB_ORDER
    policies = payload.get("policies") or list(SUPPORTED_POLICIES)
    backfill_missing = bool(payload.get("backfill_missing", False))

    result = run_historical_backtest(
        history_start_utc=history_start_utc,
        history_end_utc=history_end_utc,
        workload_hours_options=[max(int(value), 1) for value in workload_hours_options],
        window_hours_options=[max(int(value), 1) for value in window_hours_options],
        jobs=jobs,
        policies=policies,
        max_scenarios=max_scenarios,
        stride_hours=stride_hours,
        backfill_missing=backfill_missing,
    )
    return ok(result, "Historical backtest executed")


@app.get("/api/research/backtest/latest")
def research_backtest_latest():
    payload = latest_backtest_payload()
    if payload is None:
        return ok(None, "No historical_backtest_results yet")
    return ok(payload)


@app.post("/api/research/model_compare/run")
def research_model_compare_run(payload: dict = Body(...)):
    history_start_raw = payload.get("history_start_utc")
    history_end_raw = payload.get("history_end_utc")
    if history_start_raw and history_end_raw:
        history_start_utc = isoparse(history_start_raw)
        history_end_utc = isoparse(history_end_raw)
    else:
        lookback_days = max(int(payload.get("lookback_days", 14)), 1)
        history_end_utc = datetime.now(timezone.utc)
        history_start_utc = history_end_utc - timedelta(days=lookback_days)

    if history_start_utc >= history_end_utc:
        raise HTTPException(status_code=400, detail="history_start_utc must be before history_end_utc")

    workload_hours_options = payload.get("workload_hours_options") or [1, 3, 6, 12, 24]
    window_hours_options = payload.get("window_hours_options") or [8, 12, 24]
    max_scenarios = max(int(payload.get("max_scenarios", 24)), 1)
    stride_hours = max(int(payload.get("stride_hours", 12)), 1)
    jobs = payload.get("jobs") or JOB_ORDER
    policies = payload.get("policies") or list(SUPPORTED_POLICIES)
    backfill_missing = bool(payload.get("backfill_missing", True))
    model_keys = payload.get("model_keys") or [
        "default_model",
        "cold_start_only_calibrated",
        "blended_cold_start_calibrated",
    ]

    result = run_model_comparison(
        history_start_utc=history_start_utc,
        history_end_utc=history_end_utc,
        workload_hours_options=[max(int(value), 1) for value in workload_hours_options],
        window_hours_options=[max(int(value), 1) for value in window_hours_options],
        jobs=jobs,
        policies=policies,
        max_scenarios=max_scenarios,
        stride_hours=stride_hours,
        backfill_missing=backfill_missing,
        model_keys=model_keys,
    )
    return ok(result, "Model comparison executed")


@app.get("/api/research/model_compare/latest")
def research_model_compare_latest():
    payload = latest_model_comparison_payload()
    if payload is None:
        return ok(None, "No model_comparison_results yet")
    return ok(payload)


@app.post("/api/evaluation/run")
def run_evaluation():
    result = run_evaluation_report()
    result["planned_matches_baseline"] = (
        result.get("planned_start") == result.get("baseline_start")
        and result.get("planned_end") == result.get("baseline_end")
    )
    result["interpretation"] = (
        "Planned schedule matched the baseline schedule for this window."
        if result["planned_matches_baseline"]
        else "Planned schedule differed from baseline."
    )
    return ok(result, "Evaluation executed")


@app.get("/api/evaluation/latest")
def evaluation_latest():
    ensure_eval_table()
    df = read_df(
        """
        SELECT id, created_at, job_id, plan_date, planning_policy, baseline_policy,
               workload_hours, window_start_utc, window_end_utc,
               planned_start, planned_end, baseline_start, baseline_end,
               avg_ci_baseline, avg_ci_planned, ci_reduction_percent,
               runtime_seconds, assumed_power_kw, total_energy_kwh,
               deadline_slack_minutes, freshness_delay_minutes, regret_vs_best_g,
               co2_planned_g, co2_baseline_g, co2_saved_g, co2_saved_percent
        FROM evaluation_results
        ORDER BY id DESC
        LIMIT 1
        """
    )
    if df.empty:
        return ok(None, "No evaluation_results yet")
    row = df_json(df)[0]
    row["planned_matches_baseline"] = (
        row.get("planned_start") == row.get("baseline_start")
        and row.get("planned_end") == row.get("baseline_end")
    )
    row["interpretation"] = (
        "Planned schedule matched the baseline schedule for this window."
        if row["planned_matches_baseline"]
        else "Planned schedule differed from baseline."
    )
    return ok(row)


@app.get("/api/evaluation/overall")
def evaluation_overall():
    payload = _evaluation_overall_payload()
    if not payload["summary"] or payload["summary"].get("evaluation_count") in (None, 0):
        return ok({"summary": None, "by_policy": []}, "No evaluation_results yet")
    return ok(payload)


@app.get("/api/results/latest")
def results_latest():
    payload = _latest_results_payload()
    if payload is None:
        return ok(None, "No execution plan or run results yet")
    return ok(payload)


@app.get("/api/results/realized")
def results_realized(limit: int = Query(20, ge=1, le=200)):
    try:
        payload = analyze_realized_batches(limit=limit)
        return ok(payload, "Realized batch analysis loaded")
    except Exception as exc:
        return ok({"summary": None, "batches": [], "error": str(exc)}, "Realized batch analysis unavailable")


@app.get("/api/data/overview")
def data_overview():
    return ok(_data_layer_overview())


@app.get("/api/data/bronze/latest")
def bronze_latest():
    base = BASE_DIR / "data/bronze/wiki_pageviews"
    files = list(base.rglob("*.gz"))
    if not files:
        return ok(None, "No bronze files yet")
    latest = max(files, key=lambda path: path.stat().st_mtime)
    return ok({"file": str(latest)})


@app.get("/api/data/bronze/sample")
def bronze_sample(lines: int = Query(10, ge=1, le=200)):
    base = BASE_DIR / "data/bronze/wiki_pageviews"
    files = list(base.rglob("*.gz"))
    if not files:
        return ok([], "No bronze files yet")

    sample_lines = []
    fpath = max(files, key=lambda path: path.stat().st_mtime)
    with gzip.open(fpath, "rt", encoding="utf-8", errors="ignore") as handle:
        for _ in range(lines):
            line = handle.readline()
            if not line:
                break
            sample_lines.append(line.rstrip("\n"))
    return ok({"file": str(fpath), "lines": sample_lines})


@app.get("/api/data/silver/sample")
def silver_sample(rows: int = Query(20, ge=1, le=500)):
    import pyarrow.parquet as pq

    base = BASE_DIR / "data/silver/wiki_pageviews"
    files = list(base.rglob("*.parquet"))
    if not files:
        return ok([], "No silver parquet yet")

    latest = max(files, key=lambda path: path.stat().st_mtime)
    table = pq.read_table(latest)
    df = table.to_pandas().head(rows)
    df = df.where(pd.notna(df), None)
    return ok({"file": str(latest), "rows": df.to_dict(orient="records")})


@app.get("/api/data/gold/sample")
def gold_sample(rows: int = Query(20, ge=1, le=500)):
    import pyarrow.parquet as pq

    base = BASE_DIR / "data/gold"
    files = list(base.rglob("*.parquet"))
    if not files:
        return ok([], "No gold parquet yet")

    latest = max(files, key=lambda path: path.stat().st_mtime)
    table = pq.read_table(latest)
    df = table.to_pandas().head(rows)
    df = df.where(pd.notna(df), None)
    return ok({"file": str(latest), "rows": df.to_dict(orient="records")})


@app.get("/data-explorer", response_class=HTMLResponse)
def data_explorer(request: Request):
    return templates.TemplateResponse(
        request=request,
        name="data_explorer.html",
        context={"request": request, "asset_version": ASSET_VERSION},
    )


@app.get("/results", response_class=HTMLResponse)
def results_page(request: Request):
    return templates.TemplateResponse(
        request=request,
        name="results.html",
        context={"request": request, "asset_version": ASSET_VERSION},
    )
