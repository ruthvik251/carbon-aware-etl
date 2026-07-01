import pandas as pd
from sqlalchemy import text
from datetime import datetime, timezone, timedelta

from src.db.connection import get_engine

def get_latest_plan(job_id: str = "gold_daily_aggregate"):
    eng = get_engine()
    q = """
    SELECT plan_date, job_id, planned_start, planned_end, slot_forecast_gco2_per_kwh,
           planning_policy, workload_hours, total_runtime_minutes
    FROM execution_plan
    WHERE job_id = :job_id
    ORDER BY created_at DESC
    LIMIT 1;
    """
    df = pd.read_sql(text(q), eng, params={"job_id": job_id})
    if df.empty:
        raise RuntimeError("No execution_plan found. Run src.scheduler.plan first.")
    row = df.iloc[0].to_dict()
    row["planned_start"] = pd.to_datetime(row["planned_start"], utc=True).to_pydatetime()
    row["planned_end"] = pd.to_datetime(row["planned_end"], utc=True).to_pydatetime()
    return row

if __name__ == "__main__":
    print(get_latest_plan())
