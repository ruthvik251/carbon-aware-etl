from datetime import datetime, timezone

import pandas as pd
from sqlalchemy import text

from src.carbon.metrics import estimate_co2_g, weighted_average_ci
from src.carbon.store import load_forecast_slots
from src.db.connection import get_engine
from src.db.emissions import ensure_table, insert_emission
from src.scheduler.profiles import estimate_power_kw


def get_unprocessed_success_runs(limit: int = 50) -> pd.DataFrame:
    eng = get_engine()
    q = """
    SELECT r.id as job_run_id, r.job_id, r.started_at, r.ended_at, r.runtime_seconds, r.notes
    FROM job_runs r
    LEFT JOIN job_emissions e ON e.job_run_id = r.id
    WHERE r.status = 'success'
      AND r.ended_at IS NOT NULL
      AND e.job_run_id IS NULL
    ORDER BY r.id ASC
    LIMIT :limit;
    """
    return pd.read_sql(text(q), eng, params={"limit": limit})


def avg_ci_for_interval(start: datetime, end: datetime) -> float:
    slots = load_forecast_slots(start, end)
    return weighted_average_ci(slots, start, end)


def estimate_emissions(job_id: str, runtime_seconds: int, avg_ci: float) -> tuple[float, float, float]:
    power_kw = float(estimate_power_kw(job_id))
    energy_kwh, co2_g = estimate_co2_g(avg_ci, runtime_seconds, power_kw)
    return power_kw, energy_kwh, co2_g


def process_new_runs():
    ensure_table()
    runs = get_unprocessed_success_runs(limit=200)
    if runs.empty:
        print("No new successful job_runs found to estimate emissions for.")
        return

    n = 0
    for _, r in runs.iterrows():
        start = pd.to_datetime(r["started_at"], utc=True).to_pydatetime()
        end = pd.to_datetime(r["ended_at"], utc=True).to_pydatetime()

        avg_ci = avg_ci_for_interval(start, end)
        power_kw, energy_kwh, co2_g = estimate_emissions(r["job_id"], int(r["runtime_seconds"]), avg_ci)

        insert_emission(
            {
                "job_run_id": int(r["job_run_id"]),
                "job_id": r["job_id"],
                "started_at": start,
                "ended_at": end,
                "runtime_seconds": int(r["runtime_seconds"]),
                "avg_ci": float(avg_ci),
                "power_kw": power_kw,
                "energy_kwh": energy_kwh,
                "co2_g": co2_g,
                "method": "slot_overlap_weighted_avg_forecast_ci",
            }
        )
        n += 1

    print(f"Inserted emissions for {n} job run(s).")


if __name__ == "__main__":
    process_new_runs()
