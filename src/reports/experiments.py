from __future__ import annotations

import json
from datetime import datetime
from uuid import uuid4

import pandas as pd
from sqlalchemy import text

from src.carbon.store import load_forecast_slots
from src.db.connection import get_engine
from src.scheduler.policies import compare_policies
from src.scheduler.profiles import JOB_ORDER, SUPPORTED_POLICIES, canonical_job_order


CREATE_SQL = """
CREATE TABLE IF NOT EXISTS experiment_results (
  id BIGSERIAL PRIMARY KEY,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  experiment_id TEXT NOT NULL,
  policy_name TEXT NOT NULL,
  status TEXT NOT NULL,
  error_message TEXT,
  workload_hours INTEGER NOT NULL,
  selected_jobs TEXT NOT NULL,
  window_start_utc TIMESTAMPTZ NOT NULL,
  window_end_utc TIMESTAMPTZ NOT NULL,
  chain_start TIMESTAMPTZ,
  chain_end TIMESTAMPTZ,
  total_runtime_minutes INTEGER,
  deadline_slack_minutes NUMERIC,
  freshness_delay_minutes NUMERIC,
  total_energy_kwh NUMERIC,
  total_co2_g NUMERIC,
  avg_ci NUMERIC,
  regret_g NUMERIC,
  relative_to_best_percent NUMERIC,
  job_breakdown_json TEXT
);
"""


def ensure_table():
    eng = get_engine()
    with eng.begin() as conn:
        conn.execute(text(CREATE_SQL))


def _json_default(value):
    if isinstance(value, datetime):
        return value.isoformat()
    raise TypeError(f"Object of type {type(value).__name__} is not JSON serializable")


def _result_row_to_record(
    experiment_id: str,
    row: dict,
    jobs: list[str],
    workload_hours: int,
    window_start_utc: datetime,
    window_end_utc: datetime,
) -> dict:
    if row["status"] != "ok":
        return {
            "experiment_id": experiment_id,
            "policy_name": row["policy_name"],
            "status": row["status"],
            "error_message": row["error_message"],
            "workload_hours": workload_hours,
            "selected_jobs": ",".join(jobs),
            "window_start_utc": window_start_utc,
            "window_end_utc": window_end_utc,
            "chain_start": None,
            "chain_end": None,
            "total_runtime_minutes": None,
            "deadline_slack_minutes": None,
            "freshness_delay_minutes": None,
            "total_energy_kwh": None,
            "total_co2_g": None,
            "avg_ci": None,
            "regret_g": None,
            "relative_to_best_percent": None,
            "job_breakdown_json": None,
        }

    result = row["result"]
    return {
        "experiment_id": experiment_id,
        "policy_name": row["policy_name"],
        "status": row["status"],
        "error_message": None,
        "workload_hours": workload_hours,
        "selected_jobs": ",".join(jobs),
        "window_start_utc": window_start_utc,
        "window_end_utc": window_end_utc,
        "chain_start": result.chain_start,
        "chain_end": result.chain_end,
        "total_runtime_minutes": int(result.total_runtime_minutes),
        "deadline_slack_minutes": float(result.deadline_slack_minutes),
        "freshness_delay_minutes": float(result.freshness_delay_minutes),
        "total_energy_kwh": float(result.total_energy_kwh),
        "total_co2_g": float(result.total_co2_g),
        "avg_ci": float(result.avg_ci),
        "regret_g": row["regret_g"],
        "relative_to_best_percent": row["relative_to_best_percent"],
        "job_breakdown_json": json.dumps(result.to_summary_dict()["jobs"], default=_json_default),
    }


def run_experiments(
    window_start_utc: datetime,
    window_end_utc: datetime,
    jobs: list[str] | None = None,
    workload_hours: int = 1,
    policies: list[str] | None = None,
) -> list[dict]:
    ensure_table()

    selected_jobs = canonical_job_order(jobs or JOB_ORDER)
    if not selected_jobs:
        raise RuntimeError("No supported jobs selected for experiment execution.")

    selected_policies = list(policies or SUPPORTED_POLICIES)
    slots = load_forecast_slots(window_start_utc, window_end_utc)
    results = compare_policies(
        slots=slots,
        job_ids=selected_jobs,
        window_start_utc=window_start_utc,
        window_end_utc=window_end_utc,
        workload_hours=workload_hours,
        policies=selected_policies,
    )

    experiment_id = str(uuid4())
    records = [
        _result_row_to_record(
            experiment_id=experiment_id,
            row=row,
            jobs=selected_jobs,
            workload_hours=max(int(workload_hours), 1),
            window_start_utc=window_start_utc,
            window_end_utc=window_end_utc,
        )
        for row in results
    ]

    eng = get_engine()
    with eng.begin() as conn:
        conn.execute(
            text(
                """
                INSERT INTO experiment_results (
                  experiment_id, policy_name, status, error_message,
                  workload_hours, selected_jobs, window_start_utc, window_end_utc,
                  chain_start, chain_end, total_runtime_minutes, deadline_slack_minutes,
                  freshness_delay_minutes, total_energy_kwh, total_co2_g, avg_ci,
                  regret_g, relative_to_best_percent, job_breakdown_json
                )
                VALUES (
                  :experiment_id, :policy_name, :status, :error_message,
                  :workload_hours, :selected_jobs, :window_start_utc, :window_end_utc,
                  :chain_start, :chain_end, :total_runtime_minutes, :deadline_slack_minutes,
                  :freshness_delay_minutes, :total_energy_kwh, :total_co2_g, :avg_ci,
                  :regret_g, :relative_to_best_percent, :job_breakdown_json
                )
                """
            ),
            records,
        )

    return records


def get_latest_experiment() -> pd.DataFrame:
    eng = get_engine()
    latest = pd.read_sql(
        text(
            """
            SELECT experiment_id
            FROM experiment_results
            ORDER BY created_at DESC, id DESC
            LIMIT 1
            """
        ),
        eng,
    )
    if latest.empty:
        return latest

    experiment_id = latest.iloc[0]["experiment_id"]
    return pd.read_sql(
        text(
            """
            SELECT id, created_at, experiment_id, policy_name, status, error_message,
                   workload_hours, selected_jobs, window_start_utc, window_end_utc,
                   chain_start, chain_end, total_runtime_minutes, deadline_slack_minutes,
                   freshness_delay_minutes, total_energy_kwh, total_co2_g, avg_ci,
                   regret_g, relative_to_best_percent, job_breakdown_json
            FROM experiment_results
            WHERE experiment_id = :experiment_id
            ORDER BY total_co2_g NULLS LAST, policy_name
            """
        ),
        eng,
        params={"experiment_id": experiment_id},
    )
