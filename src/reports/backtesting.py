from __future__ import annotations

from datetime import datetime, timedelta, timezone
from uuid import uuid4

import numpy as np
import pandas as pd
from sqlalchemy import text

from src.carbon.fetch_forecast import fetch_forecast_between, write_to_postgres
from src.carbon.metrics import ensure_utc_timestamp, estimate_co2_g, overlapping_slots, weighted_average_ci
from src.db.connection import get_engine
from src.scheduler.policies import PlanResult, PlannedJob, compare_policies
from src.scheduler.profiles import JOB_ORDER, SUPPORTED_POLICIES, canonical_job_order


CREATE_SQL = """
CREATE TABLE IF NOT EXISTS historical_backtest_results (
  id BIGSERIAL PRIMARY KEY,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  study_id TEXT NOT NULL,
  scenario_id TEXT NOT NULL,
  selected_jobs TEXT NOT NULL,
  scenario_start_utc TIMESTAMPTZ NOT NULL,
  scenario_end_utc TIMESTAMPTZ NOT NULL,
  window_hours INTEGER NOT NULL,
  workload_hours INTEGER NOT NULL,
  forecast_volatility NUMERIC,
  policy_name TEXT NOT NULL,
  baseline_policy TEXT NOT NULL,
  status TEXT NOT NULL,
  error_message TEXT,
  forecast_chain_start TIMESTAMPTZ,
  forecast_chain_end TIMESTAMPTZ,
  forecast_total_runtime_minutes INTEGER,
  forecast_avg_ci NUMERIC,
  forecast_total_co2_g NUMERIC,
  actual_avg_ci NUMERIC,
  actual_total_co2_g NUMERIC,
  actual_baseline_co2_g NUMERIC,
  actual_saved_vs_baseline_g NUMERIC,
  actual_saved_vs_baseline_percent NUMERIC,
  forecast_ci_error_gco2_per_kwh NUMERIC,
  forecast_ci_error_percent NUMERIC,
  forecast_error_g NUMERIC,
  forecast_error_percent NUMERIC,
  actual_regret_g NUMERIC,
  is_actual_winner BOOLEAN
);
"""

ALTERS = [
    "ALTER TABLE historical_backtest_results ADD COLUMN IF NOT EXISTS forecast_ci_error_gco2_per_kwh NUMERIC;",
    "ALTER TABLE historical_backtest_results ADD COLUMN IF NOT EXISTS forecast_ci_error_percent NUMERIC;",
]


def ensure_table() -> None:
    eng = get_engine()
    with eng.begin() as conn:
        conn.execute(text(CREATE_SQL))
        for stmt in ALTERS:
            conn.execute(text(stmt))


def _floor_half_hour(dt: datetime) -> datetime:
    ts = ensure_utc_timestamp(dt).to_pydatetime()
    minute = 30 if ts.minute >= 30 else 0
    return ts.replace(minute=minute, second=0, microsecond=0)


def _ceil_half_hour(dt: datetime) -> datetime:
    ts = ensure_utc_timestamp(dt).to_pydatetime()
    if ts.minute == 0 and ts.second == 0 and ts.microsecond == 0:
        return ts
    if ts.minute <= 30:
        return ts.replace(minute=30, second=0, microsecond=0)
    return (ts.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1))


def backfill_historical_carbon(start_utc: datetime, end_utc: datetime, chunk_hours: int = 24) -> dict:
    start = _floor_half_hour(start_utc)
    end = _ceil_half_hour(end_utc)
    cursor = start
    rows = 0
    chunks = 0

    while cursor < end:
        chunk_end = min(cursor + timedelta(hours=max(int(chunk_hours), 1)), end)
        df = fetch_forecast_between(cursor, chunk_end)
        rows += int(write_to_postgres(df))
        chunks += 1
        cursor = chunk_end

    return {
        "start_utc": start.isoformat(),
        "end_utc": end.isoformat(),
        "chunk_hours": max(int(chunk_hours), 1),
        "chunks": chunks,
        "rows_upserted": rows,
    }


def _historical_slots_df(start_utc: datetime, end_utc: datetime) -> pd.DataFrame:
    eng = get_engine()
    return pd.read_sql(
        text(
            """
            SELECT from_time, to_time, forecast_gco2_per_kwh, actual_gco2_per_kwh
            FROM carbon_forecast
            WHERE to_time > :start_utc
              AND from_time < :end_utc
            ORDER BY from_time
            """
        ),
        eng,
        params={"start_utc": start_utc, "end_utc": end_utc},
    )


def has_full_ci_coverage(
    slots: pd.DataFrame,
    start_utc: datetime,
    end_utc: datetime,
    ci_col: str,
) -> bool:
    cand = overlapping_slots(slots, start_utc, end_utc)
    if cand.empty or ci_col not in cand.columns:
        return False
    if cand[ci_col].isna().any():
        return False

    start_ts = ensure_utc_timestamp(start_utc)
    end_ts = ensure_utc_timestamp(end_utc)
    cursor = start_ts
    for _, row in cand.iterrows():
        row_start = max(start_ts, row["from_time"])
        row_end = min(end_ts, row["to_time"])
        if row_end <= row_start:
            continue
        if row_start > cursor:
            return False
        cursor = max(cursor, row_end)
        if cursor >= end_ts:
            return True
    return cursor >= end_ts


def actualize_plan_result(plan: PlanResult, slots: pd.DataFrame, ci_col: str = "actual_gco2_per_kwh") -> PlanResult:
    jobs: list[PlannedJob] = []
    total_energy_kwh = 0.0
    total_co2_g = 0.0

    for job in plan.jobs:
        avg_ci = weighted_average_ci(slots, job.planned_start, job.planned_end, ci_col=ci_col)
        energy_kwh, co2_g = estimate_co2_g(avg_ci, job.runtime_minutes * 60, job.assumed_power_kw)
        jobs.append(
            PlannedJob(
                job_id=job.job_id,
                planned_start=job.planned_start,
                planned_end=job.planned_end,
                runtime_minutes=job.runtime_minutes,
                avg_ci=float(avg_ci),
                assumed_power_kw=float(job.assumed_power_kw),
                estimated_energy_kwh=float(energy_kwh),
                estimated_co2_g=float(co2_g),
            )
        )
        total_energy_kwh += float(energy_kwh)
        total_co2_g += float(co2_g)

    return PlanResult(
        policy_name=plan.policy_name,
        workload_hours=int(plan.workload_hours),
        window_start_utc=plan.window_start_utc,
        window_end_utc=plan.window_end_utc,
        chain_start=plan.chain_start,
        chain_end=plan.chain_end,
        total_runtime_minutes=int(plan.total_runtime_minutes),
        total_energy_kwh=float(total_energy_kwh),
        total_co2_g=float(total_co2_g),
        avg_ci=float(total_co2_g / total_energy_kwh) if total_energy_kwh else 0.0,
        deadline_slack_minutes=float(plan.deadline_slack_minutes),
        freshness_delay_minutes=float(plan.freshness_delay_minutes),
        jobs=jobs,
    )


def _forecast_volatility(slots: pd.DataFrame, start_utc: datetime, end_utc: datetime) -> float:
    cand = overlapping_slots(slots, start_utc, end_utc)
    series = cand["forecast_gco2_per_kwh"].dropna().astype(float)
    if series.empty:
        return 0.0
    return float(series.std(ddof=0))


def _candidate_starts(history_start_utc: datetime, history_end_utc: datetime, stride_hours: int) -> list[datetime]:
    stride = max(int(stride_hours), 1)
    current = ensure_utc_timestamp(history_start_utc).to_pydatetime()
    end = ensure_utc_timestamp(history_end_utc).to_pydatetime()
    starts = []
    while current < end:
        starts.append(current)
        current += timedelta(hours=stride)
    return starts


def run_historical_backtest(
    history_start_utc: datetime,
    history_end_utc: datetime,
    workload_hours_options: list[int],
    window_hours_options: list[int],
    jobs: list[str] | None = None,
    policies: list[str] | None = None,
    max_scenarios: int = 36,
    stride_hours: int = 6,
    backfill_missing: bool = False,
    persist: bool = True,
) -> dict:
    ensure_table()

    history_start = ensure_utc_timestamp(history_start_utc).to_pydatetime()
    history_end = ensure_utc_timestamp(history_end_utc).to_pydatetime()
    if history_start >= history_end:
        raise RuntimeError("history_start_utc must be before history_end_utc")

    if backfill_missing:
        backfill_historical_carbon(history_start, history_end)

    slots = _historical_slots_df(history_start, history_end)
    if slots.empty:
        raise RuntimeError("No carbon history found for the requested backtest range.")
    slots["from_time"] = pd.to_datetime(slots["from_time"], utc=True)
    slots["to_time"] = pd.to_datetime(slots["to_time"], utc=True)

    selected_jobs = canonical_job_order(jobs or JOB_ORDER)
    if not selected_jobs:
        raise RuntimeError("No supported jobs selected for historical backtest.")

    selected_policies = list(dict.fromkeys((policies or list(SUPPORTED_POLICIES)) + ["latest_feasible"]))
    scenario_limit = max(int(max_scenarios), 1)
    study_id = str(uuid4())
    records: list[dict] = []
    scenario_count = 0

    for window_hours in [max(int(value), 1) for value in window_hours_options]:
        if scenario_count >= scenario_limit:
            break
        for workload_hours in [max(int(value), 1) for value in workload_hours_options]:
            if scenario_count >= scenario_limit:
                break
            for scenario_start in _candidate_starts(history_start, history_end, stride_hours=stride_hours):
                scenario_end = scenario_start + timedelta(hours=window_hours)
                if scenario_end > history_end:
                    break
                if not has_full_ci_coverage(slots, scenario_start, scenario_end, "forecast_gco2_per_kwh"):
                    continue
                if not has_full_ci_coverage(slots, scenario_start, scenario_end, "actual_gco2_per_kwh"):
                    continue

                comparisons = compare_policies(
                    slots=slots,
                    job_ids=selected_jobs,
                    window_start_utc=scenario_start,
                    window_end_utc=scenario_end,
                    workload_hours=workload_hours,
                    policies=selected_policies,
                )
                scenario_id = f"{study_id}:{scenario_count + 1}"
                volatility = _forecast_volatility(slots, scenario_start, scenario_end)

                actualized_results: dict[str, PlanResult] = {}
                baseline_actual: PlanResult | None = None
                for row in comparisons:
                    if row["status"] != "ok":
                        continue
                    actualized = actualize_plan_result(row["result"], slots, ci_col="actual_gco2_per_kwh")
                    actualized_results[row["policy_name"]] = actualized
                    if row["policy_name"] == "latest_feasible":
                        baseline_actual = actualized

                best_actual = min((result.total_co2_g for result in actualized_results.values()), default=None)

                for row in comparisons:
                    if row["status"] != "ok":
                        records.append(
                            {
                                "study_id": study_id,
                                "scenario_id": scenario_id,
                                "selected_jobs": ",".join(selected_jobs),
                                "scenario_start_utc": scenario_start,
                                "scenario_end_utc": scenario_end,
                                "window_hours": int(window_hours),
                                "workload_hours": int(workload_hours),
                                "forecast_volatility": float(volatility),
                                "policy_name": row["policy_name"],
                                "baseline_policy": "latest_feasible",
                                "status": row["status"],
                                "error_message": row["error_message"],
                                "forecast_chain_start": None,
                                "forecast_chain_end": None,
                                "forecast_total_runtime_minutes": None,
                                "forecast_avg_ci": None,
                                "forecast_total_co2_g": None,
                                "actual_avg_ci": None,
                                "actual_total_co2_g": None,
                                "actual_baseline_co2_g": None,
                                "actual_saved_vs_baseline_g": None,
                                "actual_saved_vs_baseline_percent": None,
                                "forecast_ci_error_gco2_per_kwh": None,
                                "forecast_ci_error_percent": None,
                                "forecast_error_g": None,
                                "forecast_error_percent": None,
                                "actual_regret_g": None,
                                "is_actual_winner": None,
                            }
                        )
                        continue

                    forecast_result = row["result"]
                    actual_result = actualized_results[row["policy_name"]]
                    baseline_actual_co2 = None if baseline_actual is None else float(baseline_actual.total_co2_g)
                    actual_saved_g = None if baseline_actual is None else float(baseline_actual.total_co2_g - actual_result.total_co2_g)
                    actual_saved_percent = None
                    if baseline_actual is not None and baseline_actual.total_co2_g:
                        actual_saved_percent = (actual_saved_g / baseline_actual.total_co2_g) * 100.0
                    forecast_ci_error_gco2_per_kwh = float(actual_result.avg_ci - forecast_result.avg_ci)
                    forecast_ci_error_percent = (
                        (forecast_ci_error_gco2_per_kwh / forecast_result.avg_ci) * 100.0
                        if forecast_result.avg_ci
                        else None
                    )
                    forecast_error_g = float(actual_result.total_co2_g - forecast_result.total_co2_g)
                    forecast_error_percent = (
                        (forecast_error_g / forecast_result.total_co2_g) * 100.0 if forecast_result.total_co2_g else None
                    )

                    records.append(
                        {
                            "study_id": study_id,
                            "scenario_id": scenario_id,
                            "selected_jobs": ",".join(selected_jobs),
                            "scenario_start_utc": scenario_start,
                            "scenario_end_utc": scenario_end,
                            "window_hours": int(window_hours),
                            "workload_hours": int(workload_hours),
                            "forecast_volatility": float(volatility),
                            "policy_name": row["policy_name"],
                            "baseline_policy": "latest_feasible",
                            "status": row["status"],
                            "error_message": None,
                            "forecast_chain_start": forecast_result.chain_start,
                            "forecast_chain_end": forecast_result.chain_end,
                            "forecast_total_runtime_minutes": int(forecast_result.total_runtime_minutes),
                            "forecast_avg_ci": float(forecast_result.avg_ci),
                            "forecast_total_co2_g": float(forecast_result.total_co2_g),
                            "actual_avg_ci": float(actual_result.avg_ci),
                            "actual_total_co2_g": float(actual_result.total_co2_g),
                            "actual_baseline_co2_g": baseline_actual_co2,
                            "actual_saved_vs_baseline_g": actual_saved_g,
                            "actual_saved_vs_baseline_percent": actual_saved_percent,
                            "forecast_ci_error_gco2_per_kwh": forecast_ci_error_gco2_per_kwh,
                            "forecast_ci_error_percent": forecast_ci_error_percent,
                            "forecast_error_g": forecast_error_g,
                            "forecast_error_percent": forecast_error_percent,
                            "actual_regret_g": None if best_actual is None else float(actual_result.total_co2_g - best_actual),
                            "is_actual_winner": None if best_actual is None else abs(actual_result.total_co2_g - best_actual) < 1e-9,
                        }
                    )

                scenario_count += 1
                if scenario_count >= scenario_limit:
                    break

    if not records:
        raise RuntimeError("No historical scenarios had complete forecast and actual coverage for the requested settings.")

    if persist:
        eng = get_engine()
        with eng.begin() as conn:
            conn.execute(
                text(
                    """
                    INSERT INTO historical_backtest_results (
                      study_id, scenario_id, selected_jobs,
                      scenario_start_utc, scenario_end_utc, window_hours, workload_hours,
                      forecast_volatility, policy_name, baseline_policy, status, error_message,
                      forecast_chain_start, forecast_chain_end, forecast_total_runtime_minutes,
                      forecast_avg_ci, forecast_total_co2_g, actual_avg_ci, actual_total_co2_g,
                      actual_baseline_co2_g, actual_saved_vs_baseline_g, actual_saved_vs_baseline_percent,
                      forecast_ci_error_gco2_per_kwh, forecast_ci_error_percent,
                      forecast_error_g, forecast_error_percent, actual_regret_g, is_actual_winner
                    )
                    VALUES (
                      :study_id, :scenario_id, :selected_jobs,
                      :scenario_start_utc, :scenario_end_utc, :window_hours, :workload_hours,
                      :forecast_volatility, :policy_name, :baseline_policy, :status, :error_message,
                      :forecast_chain_start, :forecast_chain_end, :forecast_total_runtime_minutes,
                      :forecast_avg_ci, :forecast_total_co2_g, :actual_avg_ci, :actual_total_co2_g,
                      :actual_baseline_co2_g, :actual_saved_vs_baseline_g, :actual_saved_vs_baseline_percent,
                      :forecast_ci_error_gco2_per_kwh, :forecast_ci_error_percent,
                      :forecast_error_g, :forecast_error_percent, :actual_regret_g, :is_actual_winner
                    )
                    """
                ),
                records,
            )

    payload_df = pd.DataFrame.from_records(records)
    payload_df["created_at"] = datetime.now(timezone.utc)
    return _payload_from_df(payload_df)


def latest_backtest_df(study_id: str | None = None) -> pd.DataFrame:
    ensure_table()
    eng = get_engine()
    if study_id is None:
        latest_df = pd.read_sql(
            text(
                """
                SELECT study_id
                FROM historical_backtest_results
                ORDER BY created_at DESC, id DESC
                LIMIT 1
                """
            ),
            eng,
        )
        if latest_df.empty:
            return latest_df
        study_id = str(latest_df.iloc[0]["study_id"])

    return pd.read_sql(
        text(
            """
            SELECT created_at, study_id, scenario_id, selected_jobs,
                   scenario_start_utc, scenario_end_utc, window_hours, workload_hours,
                   forecast_volatility, policy_name, baseline_policy, status, error_message,
                   forecast_chain_start, forecast_chain_end, forecast_total_runtime_minutes,
                   forecast_avg_ci, forecast_total_co2_g, actual_avg_ci, actual_total_co2_g,
                   actual_baseline_co2_g, actual_saved_vs_baseline_g, actual_saved_vs_baseline_percent,
                   forecast_ci_error_gco2_per_kwh, forecast_ci_error_percent,
                   forecast_error_g, forecast_error_percent, actual_regret_g, is_actual_winner
            FROM historical_backtest_results
            WHERE study_id = :study_id
            ORDER BY scenario_start_utc, workload_hours, window_hours, policy_name
            """
        ),
        eng,
        params={"study_id": study_id},
    )


def _volatility_band_map(df: pd.DataFrame) -> dict[str, str]:
    scenario_df = (
        df[["scenario_id", "forecast_volatility"]]
        .drop_duplicates(subset=["scenario_id"])
        .sort_values("scenario_id")
        .reset_index(drop=True)
    )
    if scenario_df.empty:
        return {}

    values = scenario_df["forecast_volatility"].astype(float)
    if values.nunique() <= 1:
        return {row["scenario_id"]: "flat" for _, row in scenario_df.iterrows()}

    q1, q2 = values.quantile([0.33, 0.66]).tolist()
    band_map = {}
    for _, row in scenario_df.iterrows():
        value = float(row["forecast_volatility"])
        if value <= q1:
            band = "low"
        elif value <= q2:
            band = "medium"
        else:
            band = "high"
        band_map[str(row["scenario_id"])] = band
    return band_map


def _summary_table(df: pd.DataFrame, group_col: str) -> list[dict]:
    winners = df[(df["status"] == "ok") & (df["is_actual_winner"] == True)].copy()
    if winners.empty:
        return []
    summary = (
        winners.groupby([group_col, "policy_name"], dropna=False)
        .agg(
            win_count=("policy_name", "size"),
            avg_saved_percent=("actual_saved_vs_baseline_percent", "mean"),
            avg_regret_g=("actual_regret_g", "mean"),
        )
        .reset_index()
        .sort_values([group_col, "win_count", "avg_saved_percent"], ascending=[True, False, False])
    )
    summary = summary.replace({np.nan: None})
    return summary.to_dict(orient="records")


def _payload_from_df(df: pd.DataFrame) -> dict | None:
    if df.empty or "study_id" not in df.columns:
        return None

    for col in (
        "created_at",
        "scenario_start_utc",
        "scenario_end_utc",
        "forecast_chain_start",
        "forecast_chain_end",
    ):
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], utc=True, errors="coerce")

    band_map = _volatility_band_map(df)
    df["volatility_band"] = df["scenario_id"].map(band_map)
    scenario_count = int(df["scenario_id"].nunique())
    ok_df = df[df["status"] == "ok"].copy()
    by_policy = []
    if not ok_df.empty:
        by_policy_df = (
            ok_df.groupby("policy_name")
            .agg(
                scenario_count=("scenario_id", "nunique"),
                actual_win_count=("is_actual_winner", lambda s: int(sum(bool(v) for v in s if pd.notna(v)))),
                avg_actual_saved_vs_baseline_percent=("actual_saved_vs_baseline_percent", "mean"),
                avg_forecast_ci_error_abs_percent=(
                    "forecast_ci_error_percent",
                    lambda s: float(np.mean(np.abs(pd.Series(s).dropna()))) if len(pd.Series(s).dropna()) else np.nan,
                ),
                avg_forecast_error_abs_percent=("forecast_error_percent", lambda s: float(np.mean(np.abs(pd.Series(s).dropna()))) if len(pd.Series(s).dropna()) else np.nan),
                avg_actual_regret_g=("actual_regret_g", "mean"),
                avg_actual_total_co2_g=("actual_total_co2_g", "mean"),
            )
            .reset_index()
            .sort_values(["actual_win_count", "avg_actual_saved_vs_baseline_percent"], ascending=[False, False])
        )
        by_policy_df = by_policy_df.replace({np.nan: None})
        by_policy = by_policy_df.to_dict(orient="records")

    summary = {
        "study_id": str(df.iloc[0]["study_id"]),
        "created_at": pd.to_datetime(df["created_at"].max(), utc=True).isoformat(),
        "scenario_count": scenario_count,
        "record_count": int(len(df)),
        "avg_forecast_volatility": None if ok_df.empty else float(ok_df["forecast_volatility"].astype(float).mean()),
        "avg_forecast_ci_error_abs_percent": None
        if ok_df.empty
        else float(np.mean(np.abs(ok_df["forecast_ci_error_percent"].dropna())))
        if len(ok_df["forecast_ci_error_percent"].dropna())
        else None,
        "avg_forecast_ci_error_abs_gco2_per_kwh": None
        if ok_df.empty
        else float(np.mean(np.abs(ok_df["forecast_ci_error_gco2_per_kwh"].dropna())))
        if len(ok_df["forecast_ci_error_gco2_per_kwh"].dropna())
        else None,
        "avg_forecast_error_abs_percent": None if ok_df.empty else float(np.mean(np.abs(ok_df["forecast_error_percent"].dropna()))) if len(ok_df["forecast_error_percent"].dropna()) else None,
        "avg_actual_saved_vs_baseline_percent": None if ok_df.empty else float(ok_df["actual_saved_vs_baseline_percent"].dropna().mean()) if len(ok_df["actual_saved_vs_baseline_percent"].dropna()) else None,
    }

    rows = df.replace({np.nan: None}).to_dict(orient="records")
    for row in rows:
        for key in (
            "created_at",
            "scenario_start_utc",
            "scenario_end_utc",
            "forecast_chain_start",
            "forecast_chain_end",
        ):
            value = row.get(key)
            row[key] = None if value is None else pd.to_datetime(value, utc=True).isoformat()

    return {
        "summary": summary,
        "by_policy": by_policy,
        "wins_by_workload": _summary_table(ok_df, "workload_hours"),
        "wins_by_window": _summary_table(ok_df, "window_hours"),
        "wins_by_volatility": _summary_table(ok_df, "volatility_band"),
        "records": rows,
    }


def latest_backtest_payload(study_id: str | None = None) -> dict | None:
    return _payload_from_df(latest_backtest_df(study_id=study_id))
