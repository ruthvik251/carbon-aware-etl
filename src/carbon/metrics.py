from __future__ import annotations

from datetime import datetime

import pandas as pd


def ensure_utc_timestamp(value: datetime | pd.Timestamp) -> pd.Timestamp:
    ts = pd.Timestamp(value)
    return ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")


def normalize_slots(
    slots: pd.DataFrame,
    from_col: str = "from_time",
    to_col: str = "to_time",
) -> pd.DataFrame:
    if slots.empty:
        return slots.copy()

    df = slots.copy()
    df[from_col] = pd.to_datetime(df[from_col], utc=True)
    df[to_col] = pd.to_datetime(df[to_col], utc=True)
    return df.sort_values(from_col).reset_index(drop=True)


def overlapping_slots(
    slots: pd.DataFrame,
    start: datetime | pd.Timestamp,
    end: datetime | pd.Timestamp,
    from_col: str = "from_time",
    to_col: str = "to_time",
) -> pd.DataFrame:
    df = normalize_slots(slots, from_col=from_col, to_col=to_col)
    s = ensure_utc_timestamp(start)
    e = ensure_utc_timestamp(end)
    return df[(df[to_col] > s) & (df[from_col] < e)].copy()


def weighted_average_ci(
    slots: pd.DataFrame,
    start: datetime | pd.Timestamp,
    end: datetime | pd.Timestamp,
    ci_col: str = "forecast_gco2_per_kwh",
    from_col: str = "from_time",
    to_col: str = "to_time",
) -> float:
    cand = overlapping_slots(slots, start, end, from_col=from_col, to_col=to_col)
    if cand.empty:
        raise RuntimeError("No carbon forecast slots found overlapping the requested interval.")

    s = ensure_utc_timestamp(start)
    e = ensure_utc_timestamp(end)

    total_overlap = 0.0
    weighted_sum = 0.0

    for _, row in cand.iterrows():
        a = max(s, row[from_col])
        b = min(e, row[to_col])
        overlap_seconds = (b - a).total_seconds()
        if overlap_seconds > 0:
            total_overlap += overlap_seconds
            weighted_sum += overlap_seconds * float(row[ci_col])

    if total_overlap <= 0:
        raise RuntimeError("Carbon slot overlap computed as 0 seconds.")
    return weighted_sum / total_overlap


def interval_duration_minutes(
    start: datetime | pd.Timestamp,
    end: datetime | pd.Timestamp,
) -> float:
    s = ensure_utc_timestamp(start)
    e = ensure_utc_timestamp(end)
    return max((e - s).total_seconds() / 60.0, 0.0)


def estimate_energy_kwh(runtime_seconds: int, power_kw: float) -> float:
    runtime_hours = max(runtime_seconds, 0) / 3600.0
    return float(power_kw) * runtime_hours


def estimate_co2_g(avg_ci: float, runtime_seconds: int, power_kw: float) -> tuple[float, float]:
    energy_kwh = estimate_energy_kwh(runtime_seconds, power_kw)
    return energy_kwh, energy_kwh * float(avg_ci)
