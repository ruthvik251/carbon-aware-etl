from __future__ import annotations

from datetime import datetime
from typing import Any

import pandas as pd
from sqlalchemy import text

from src.carbon.metrics import normalize_slots
from src.db.connection import get_engine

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


def ensure_forecast_table() -> None:
    eng = get_engine()
    with eng.begin() as conn:
        conn.execute(text(CREATE_TABLE_SQL))


def load_forecast_slots(
    start_utc: datetime,
    end_utc: datetime,
) -> pd.DataFrame:
    ensure_forecast_table()
    eng = get_engine()
    df = pd.read_sql(
        text(
            """
            SELECT from_time, to_time, forecast_gco2_per_kwh, actual_gco2_per_kwh, index_band
            FROM carbon_forecast
            WHERE to_time > :start_utc
              AND from_time < :end_utc
            ORDER BY from_time
            """
        ),
        eng,
        params={"start_utc": start_utc, "end_utc": end_utc},
    )
    if df.empty:
        raise RuntimeError("No carbon forecast rows overlap the requested window. Refresh forecast first.")
    return normalize_slots(df)


def get_forecast_overview(limit: int = 20) -> tuple[dict[str, Any], pd.DataFrame]:
    if limit < 1:
        raise ValueError("limit must be >= 1")

    ensure_forecast_table()
    eng = get_engine()

    summary_df = pd.read_sql(
        text(
            """
            SELECT
              COUNT(*)::BIGINT AS row_count,
              MIN(from_time) AS earliest_from_time,
              MAX(to_time) AS latest_to_time,
              MAX(fetched_at) AS latest_fetched_at
            FROM carbon_forecast
            """
        ),
        eng,
    )
    summary_row = summary_df.iloc[0].to_dict()

    rows_df = pd.read_sql(
        text(
            """
            SELECT from_time, to_time, forecast_gco2_per_kwh, actual_gco2_per_kwh, index_band, fetched_at
            FROM carbon_forecast
            ORDER BY from_time DESC
            LIMIT :limit
            """
        ),
        eng,
        params={"limit": int(limit)},
    )
    if not rows_df.empty:
        rows_df = normalize_slots(rows_df)
        rows_df["fetched_at"] = pd.to_datetime(rows_df["fetched_at"], utc=True)

    return summary_row, rows_df


def clear_forecast_data(before_utc: datetime | None = None) -> int:
    ensure_forecast_table()
    eng = get_engine()

    if before_utc is None:
        sql = text("DELETE FROM carbon_forecast")
        params: dict[str, Any] = {}
    else:
        sql = text("DELETE FROM carbon_forecast WHERE to_time <= :before_utc")
        params = {"before_utc": pd.Timestamp(before_utc).to_pydatetime()}

    with eng.begin() as conn:
        result = conn.execute(sql, params)
    return int(result.rowcount or 0)
