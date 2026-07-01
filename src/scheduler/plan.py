import yaml
import pandas as pd
from datetime import datetime, timedelta, timezone, date
from sqlalchemy import text
from src.db.connection import get_engine

CREATE_PLAN_TABLE = """
CREATE TABLE IF NOT EXISTS execution_plan (
  id BIGSERIAL PRIMARY KEY,
  plan_date DATE NOT NULL,
  job_id TEXT NOT NULL,
  planned_start TIMESTAMPTZ NOT NULL,
  planned_end   TIMESTAMPTZ NOT NULL,
  slot_forecast_gco2_per_kwh INTEGER NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  UNIQUE(plan_date, job_id)
);
"""

UPSERT_PLAN = """
INSERT INTO execution_plan (plan_date, job_id, planned_start, planned_end, slot_forecast_gco2_per_kwh)
VALUES (:plan_date, :job_id, :planned_start, :planned_end, :ci)
ON CONFLICT (plan_date, job_id)
DO UPDATE SET
  planned_start = EXCLUDED.planned_start,
  planned_end = EXCLUDED.planned_end,
  slot_forecast_gco2_per_kwh = EXCLUDED.slot_forecast_gco2_per_kwh,
  created_at = NOW();
"""

def load_jobs(path="config/jobs.yaml"):
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)

def get_carbon_slots(start_utc: datetime, end_utc: datetime) -> pd.DataFrame:
    engine = get_engine()
    q = """
    SELECT from_time, to_time, forecast_gco2_per_kwh
    FROM carbon_forecast
    WHERE from_time >= :s AND to_time <= :e
    ORDER BY from_time
    """
    df = pd.read_sql(text(q), engine, params={"s": start_utc, "e": end_utc})
    if df.empty:
        raise RuntimeError("No carbon slots found in DB for requested window. Run carbon fetch first.")
    df["from_time"] = pd.to_datetime(df["from_time"], utc=True)
    df["to_time"] = pd.to_datetime(df["to_time"], utc=True)
    return df

def pick_lowest_carbon_slot(slots: pd.DataFrame, window_start: datetime, window_end: datetime) -> pd.Series:
    cand = slots[(slots["from_time"] >= window_start) & (slots["to_time"] <= window_end)].copy()
    if cand.empty:
        raise RuntimeError("No carbon slots available inside the window.")
    return cand.sort_values("forecast_gco2_per_kwh", ascending=True).iloc[0]

def plan_daily_shiftable_job(job, plan_day: date, slots: pd.DataFrame):
    # plan_day interpreted in UTC
    # window_start_hour_utc -> window_end_hour_utc (end is the latest slot END allowed)
    ws = datetime(plan_day.year, plan_day.month, plan_day.day, job["window_start_hour_utc"], 0, tzinfo=timezone.utc)
    we = datetime(plan_day.year, plan_day.month, plan_day.day, job["window_end_hour_utc"], 0, tzinfo=timezone.utc)
    runtime = timedelta(minutes=int(job["expected_runtime_min"]))

    # We will pick a start slot such that [start, start+runtime] is within [ws, we]
    # For MVP, we pick the lowest CI start slot and assume runtime fits in that hour-window.
    # Later we’ll improve to average CI over all covered slots.
    feasible_end = we
    feasible_start_latest = feasible_end - runtime

    # Choose a best start slot between ws and feasible_start_latest
    best_slot = pick_lowest_carbon_slot(slots, ws, feasible_start_latest + timedelta(minutes=30))
    start = best_slot["from_time"].to_pydatetime()
    end = start + runtime
    return start, end, int(best_slot["forecast_gco2_per_kwh"])

def write_plan(plan_date: date, job_id: str, start: datetime, end: datetime, ci: int):
    engine = get_engine()
    with engine.begin() as conn:
        conn.execute(text(CREATE_PLAN_TABLE))
        conn.execute(
            text(UPSERT_PLAN),
            {"plan_date": plan_date, "job_id": job_id, "planned_start": start, "planned_end": end, "ci": ci},
        )

def main():
    cfg = load_jobs()
    jobs = cfg["jobs"]

    #  Plan for TOMORROW in UTC (so the 01:00–09:00 window is in the future)
    plan_day = (datetime.now(timezone.utc) + timedelta(days=1)).date()

    day_start = datetime(plan_day.year, plan_day.month, plan_day.day, 0, 0, tzinfo=timezone.utc)
    day_end = day_start + timedelta(days=1)

    # Use whatever carbon slots exist within the next 48h horizon
    slots = get_carbon_slots(day_start, min(day_end, day_start + timedelta(hours=48)))

    planned_any = False

    for job in jobs:
        if job["type"] != "shiftable":
            continue
        start, end, ci = plan_daily_shiftable_job(job, plan_day, slots)
        write_plan(plan_day, job["job_id"], start, end, ci)
        planned_any = True
        print(f"Planned {job['job_id']} on {plan_day}: {start.isoformat()} -> {end.isoformat()} (CI={ci})")

    if not planned_any:
        print("No shiftable jobs found in config/jobs.yaml")

if __name__ == "__main__":
    main()
