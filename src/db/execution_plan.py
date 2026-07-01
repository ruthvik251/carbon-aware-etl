from __future__ import annotations

from datetime import date, datetime

import pandas as pd
from sqlalchemy import text

from src.db.connection import get_engine


CREATE_SQL = """
CREATE TABLE IF NOT EXISTS execution_plan (
  id BIGSERIAL PRIMARY KEY,
  plan_date DATE NOT NULL,
  job_id TEXT NOT NULL,
  planned_start TIMESTAMPTZ NOT NULL,
  planned_end TIMESTAMPTZ NOT NULL,
  slot_forecast_gco2_per_kwh INTEGER NOT NULL,
  window_start_utc TIMESTAMPTZ,
  window_end_utc TIMESTAMPTZ,
  planning_policy TEXT,
  workload_hours INTEGER,
  total_runtime_minutes INTEGER,
  last_executed_at TIMESTAMPTZ,
  last_status TEXT,
  last_run_id BIGINT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  UNIQUE(plan_date, job_id)
);
"""

ALTERS = [
    "ALTER TABLE execution_plan ADD COLUMN IF NOT EXISTS window_start_utc TIMESTAMPTZ;",
    "ALTER TABLE execution_plan ADD COLUMN IF NOT EXISTS window_end_utc TIMESTAMPTZ;",
    "ALTER TABLE execution_plan ADD COLUMN IF NOT EXISTS planning_policy TEXT;",
    "ALTER TABLE execution_plan ADD COLUMN IF NOT EXISTS workload_hours INTEGER;",
    "ALTER TABLE execution_plan ADD COLUMN IF NOT EXISTS total_runtime_minutes INTEGER;",
    "ALTER TABLE execution_plan ADD COLUMN IF NOT EXISTS last_executed_at TIMESTAMPTZ;",
    "ALTER TABLE execution_plan ADD COLUMN IF NOT EXISTS last_status TEXT;",
    "ALTER TABLE execution_plan ADD COLUMN IF NOT EXISTS last_run_id BIGINT;",
]


def ensure_table():
    eng = get_engine()
    with eng.begin() as conn:
        conn.execute(text(CREATE_SQL))
        for stmt in ALTERS:
            conn.execute(text(stmt))


def upsert_plan_rows(
    plan_date: date,
    rows: list[dict],
    window_start_utc: datetime,
    window_end_utc: datetime,
    planning_policy: str,
    workload_hours: int,
    total_runtime_minutes: int,
):
    ensure_table()
    eng = get_engine()
    payload = [
        {
            "plan_date": plan_date,
            "job_id": row["job_id"],
            "planned_start": row["planned_start"],
            "planned_end": row["planned_end"],
            "slot_forecast_gco2_per_kwh": int(round(float(row["avg_ci"]))),
            "window_start_utc": window_start_utc,
            "window_end_utc": window_end_utc,
            "planning_policy": planning_policy,
            "workload_hours": max(int(workload_hours), 1),
            "total_runtime_minutes": int(total_runtime_minutes),
        }
        for row in rows
    ]
    with eng.begin() as conn:
        conn.execute(
            text(
                """
                INSERT INTO execution_plan (
                  plan_date, job_id, planned_start, planned_end,
                  slot_forecast_gco2_per_kwh, window_start_utc, window_end_utc,
                  planning_policy, workload_hours, total_runtime_minutes
                )
                VALUES (
                  :plan_date, :job_id, :planned_start, :planned_end,
                  :slot_forecast_gco2_per_kwh, :window_start_utc, :window_end_utc,
                  :planning_policy, :workload_hours, :total_runtime_minutes
                )
                ON CONFLICT (plan_date, job_id)
                DO UPDATE SET
                  planned_start = EXCLUDED.planned_start,
                  planned_end = EXCLUDED.planned_end,
                  slot_forecast_gco2_per_kwh = EXCLUDED.slot_forecast_gco2_per_kwh,
                  window_start_utc = EXCLUDED.window_start_utc,
                  window_end_utc = EXCLUDED.window_end_utc,
                  planning_policy = EXCLUDED.planning_policy,
                  workload_hours = EXCLUDED.workload_hours,
                  total_runtime_minutes = EXCLUDED.total_runtime_minutes,
                  created_at = NOW()
                """
            ),
            payload,
        )


def get_latest_plan_rows(job_ids: list[str]) -> pd.DataFrame:
    ensure_table()
    eng = get_engine()
    return pd.read_sql(
        text(
            """
            SELECT id, plan_date, job_id, planned_start, planned_end,
                   slot_forecast_gco2_per_kwh, window_start_utc, window_end_utc,
                   planning_policy, workload_hours, total_runtime_minutes,
                   last_executed_at, last_status, last_run_id, created_at
            FROM execution_plan
            WHERE job_id = ANY(:job_ids)
            ORDER BY created_at DESC
            """
        ),
        eng,
        params={"job_ids": job_ids},
    )


def get_latest_plan_snapshot(job_ids: list[str]) -> pd.DataFrame:
    df = get_latest_plan_rows(job_ids)
    if df.empty:
        return df

    df["created_at"] = pd.to_datetime(df["created_at"], utc=True)
    latest = (
        df.sort_values("created_at", ascending=False)
        .drop_duplicates(subset=["job_id"], keep="first")
        .copy()
    )
    latest["planned_start"] = pd.to_datetime(latest["planned_start"], utc=True)
    latest["planned_end"] = pd.to_datetime(latest["planned_end"], utc=True)
    latest["window_start_utc"] = pd.to_datetime(latest["window_start_utc"], utc=True)
    latest["window_end_utc"] = pd.to_datetime(latest["window_end_utc"], utc=True)
    return latest.sort_values("planned_start").reset_index(drop=True)


def update_plan_status(job_id: str, status: str, run_id: int | None):
    ensure_table()
    eng = get_engine()
    with eng.begin() as conn:
        conn.execute(
            text(
                """
                UPDATE execution_plan
                SET last_executed_at = NOW(),
                    last_status = :status,
                    last_run_id = :run_id
                WHERE id = (
                  SELECT id
                  FROM execution_plan
                  WHERE job_id = :job_id
                  ORDER BY created_at DESC
                  LIMIT 1
                )
                """
            ),
            {"status": status, "run_id": run_id, "job_id": job_id},
        )
