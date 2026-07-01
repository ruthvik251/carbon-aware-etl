import os
import requests
import pandas as pd
from datetime import datetime, timedelta, timezone
from dotenv import load_dotenv
from sqlalchemy import text
from src.db.connection import get_engine

load_dotenv()

CARBON_API_BASE = os.getenv("CARBON_API_BASE", "https://api.carbonintensity.org.uk")

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS carbon_forecast (
  id BIGSERIAL PRIMARY KEY,
  from_time TIMESTAMPTZ NOT NULL,
  to_time   TIMESTAMPTZ NOT NULL,
  forecast_gco2_per_kwh INTEGER NOT NULL,
  actual_gco2_per_kwh   INTEGER,
  index_band TEXT,
  fetched_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  UNIQUE(from_time, to_time)
);
"""

UPSERT_SQL = """
INSERT INTO carbon_forecast (from_time, to_time, forecast_gco2_per_kwh, actual_gco2_per_kwh, index_band)
VALUES (:from_time, :to_time, :forecast, :actual, :index_band)
ON CONFLICT (from_time, to_time)
DO UPDATE SET
  forecast_gco2_per_kwh = EXCLUDED.forecast_gco2_per_kwh,
  actual_gco2_per_kwh   = EXCLUDED.actual_gco2_per_kwh,
  index_band            = EXCLUDED.index_band,
  fetched_at            = NOW();
"""

def _ceil_to_half_hour(dt: datetime) -> datetime:
    # Round up to the next half-hour boundary in UTC
    minute = dt.minute
    if minute < 30:
        return dt.replace(minute=30, second=0, microsecond=0)
    else:
        return (dt.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1))

def fetch_forecast_between(dt_from: datetime, dt_to: datetime) -> pd.DataFrame:
    # Endpoint: /intensity/{from}/{to} (UTC)
    # Docs: maximum date range is limited; times are UTC. :contentReference[oaicite:1]{index=1}
    from_str = dt_from.strftime("%Y-%m-%dT%H:%MZ")
    to_str   = dt_to.strftime("%Y-%m-%dT%H:%MZ")
    url = f"{CARBON_API_BASE}/intensity/{from_str}/{to_str}"

    r = requests.get(url, timeout=30)
    r.raise_for_status()
    payload = r.json()

    rows = []
    for item in payload.get("data", []):
        intensity = item.get("intensity", {}) or {}
        rows.append({
            "from_time": item.get("from"),
            "to_time": item.get("to"),
            "forecast": intensity.get("forecast"),
            "actual": intensity.get("actual"),
            "index_band": intensity.get("index"),
        })

    df = pd.DataFrame(rows)
    if df.empty:
        raise RuntimeError(f"Carbon API returned no rows for {from_str} -> {to_str}")

    df["from_time"] = pd.to_datetime(df["from_time"], utc=True)
    df["to_time"]   = pd.to_datetime(df["to_time"], utc=True)
    df["forecast"]  = df["forecast"].astype("int64")
    return df.sort_values("from_time")

def fetch_next_48h() -> pd.DataFrame:
    now = datetime.now(timezone.utc)
    start = _ceil_to_half_hour(now)
    end = start + timedelta(hours=48)
    return fetch_forecast_between(start, end)

def write_to_postgres(df: pd.DataFrame) -> int:
    engine = get_engine()
    rows = [
        {
            "from_time": row["from_time"].to_pydatetime(),
            "to_time": row["to_time"].to_pydatetime(),
            "forecast": int(row["forecast"]),
            "actual": None if pd.isna(row.get("actual")) else int(row["actual"]),
            "index_band": None if pd.isna(row.get("index_band")) else str(row["index_band"]),
        }
        for _, row in df.iterrows()
    ]
    with engine.begin() as conn:
        conn.execute(text(CREATE_TABLE_SQL))
        conn.execute(text(UPSERT_SQL), rows)
    return len(rows)

if __name__ == "__main__":
    df = fetch_next_48h()
    n = write_to_postgres(df)
    print(f"Upserted {n} carbon forecast rows into Postgres.")
    print(df.head(5).to_string(index=False))
    print("Last rows:")
    print(df.tail(3).to_string(index=False))
