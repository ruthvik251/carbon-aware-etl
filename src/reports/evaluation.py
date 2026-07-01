from __future__ import annotations

from datetime import datetime

import pandas as pd
from sqlalchemy import text

from src.carbon.metrics import ensure_utc_timestamp, estimate_co2_g, weighted_average_ci
from src.carbon.store import load_forecast_slots
from src.db.connection import get_engine
from src.db.execution_plan import ensure_table as ensure_plan_table
from src.db.execution_plan import get_latest_plan_rows
from src.reports.evaluation_core import evaluate_policy_pair
from src.scheduler.policies import PlanResult, PlannedJob, compare_policies, plan_chain
from src.scheduler.profiles import (
    DEFAULT_POLICY,
    DEFAULT_ROBUST_PADDING,
    JOB_ORDER,
    SUPPORTED_POLICIES,
    estimate_power_kw,
)


CREATE_SQL = """
CREATE TABLE IF NOT EXISTS evaluation_results (
  id BIGSERIAL PRIMARY KEY,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  job_id TEXT NOT NULL,
  plan_date DATE NOT NULL,
  planning_policy TEXT,
  baseline_policy TEXT,
  workload_hours INTEGER,
  window_start_utc TIMESTAMPTZ,
  window_end_utc TIMESTAMPTZ,
  planned_start TIMESTAMPTZ NOT NULL,
  planned_end TIMESTAMPTZ NOT NULL,
  baseline_start TIMESTAMPTZ NOT NULL,
  baseline_end TIMESTAMPTZ NOT NULL,
  avg_ci_baseline NUMERIC NOT NULL,
  avg_ci_planned NUMERIC NOT NULL,
  ci_reduction_percent NUMERIC NOT NULL,
  runtime_seconds INTEGER,
  assumed_power_kw NUMERIC,
  total_energy_kwh NUMERIC,
  deadline_slack_minutes NUMERIC,
  freshness_delay_minutes NUMERIC,
  regret_vs_best_g NUMERIC,
  co2_planned_g NUMERIC,
  co2_baseline_g NUMERIC,
  co2_saved_g NUMERIC,
  co2_saved_percent NUMERIC,
  notes TEXT
);
"""

ALTERS = [
    "ALTER TABLE evaluation_results ADD COLUMN IF NOT EXISTS planning_policy TEXT;",
    "ALTER TABLE evaluation_results ADD COLUMN IF NOT EXISTS baseline_policy TEXT;",
    "ALTER TABLE evaluation_results ADD COLUMN IF NOT EXISTS workload_hours INTEGER;",
    "ALTER TABLE evaluation_results ADD COLUMN IF NOT EXISTS total_energy_kwh NUMERIC;",
    "ALTER TABLE evaluation_results ADD COLUMN IF NOT EXISTS deadline_slack_minutes NUMERIC;",
    "ALTER TABLE evaluation_results ADD COLUMN IF NOT EXISTS freshness_delay_minutes NUMERIC;",
    "ALTER TABLE evaluation_results ADD COLUMN IF NOT EXISTS regret_vs_best_g NUMERIC;",
]


def ensure_eval_table():
    eng = get_engine()
    with eng.begin() as conn:
        conn.execute(text(CREATE_SQL))
        for stmt in ALTERS:
            conn.execute(text(stmt))


def _latest_rows_for_jobs(job_ids: list[str]) -> pd.DataFrame:
    df = get_latest_plan_rows(job_ids)
    if df.empty:
        raise RuntimeError("No execution_plan rows found. Create a plan first.")

    df["created_at"] = pd.to_datetime(df["created_at"], utc=True)
    latest = df.sort_values("created_at", ascending=False).drop_duplicates(subset=["job_id"], keep="first")
    missing = [job_id for job_id in job_ids if job_id not in set(latest["job_id"])]
    if missing:
        raise RuntimeError(f"Latest execution_plan is missing rows for: {', '.join(missing)}")

    latest["planned_start"] = pd.to_datetime(latest["planned_start"], utc=True)
    latest["planned_end"] = pd.to_datetime(latest["planned_end"], utc=True)
    latest["window_start_utc"] = pd.to_datetime(latest["window_start_utc"], utc=True)
    latest["window_end_utc"] = pd.to_datetime(latest["window_end_utc"], utc=True)
    return latest.set_index("job_id").loc[job_ids].reset_index()


def _plan_context(rows: pd.DataFrame) -> tuple[str, int, datetime, datetime, datetime]:
    ref = rows.iloc[-1]
    planning_policy = ref.get("planning_policy") or DEFAULT_POLICY
    workload_hours = int(ref.get("workload_hours") or 1)

    planned_start_min = rows["planned_start"].min().to_pydatetime()
    planned_end_max = rows["planned_end"].max().to_pydatetime()
    window_start = (
        pd.to_datetime(ref["window_start_utc"], utc=True).to_pydatetime()
        if pd.notna(ref["window_start_utc"])
        else planned_start_min
    )
    window_end = (
        pd.to_datetime(ref["window_end_utc"], utc=True).to_pydatetime()
        if pd.notna(ref["window_end_utc"])
        else planned_end_max
    )
    plan_date = pd.to_datetime(ref["plan_date"]).to_pydatetime()
    return planning_policy, workload_hours, window_start, window_end, plan_date


def _padding_for_policy(policy_name: str) -> float:
    return DEFAULT_ROBUST_PADDING if policy_name == "robust_carbon_min" else 0.0


def _plan_result_from_rows(
    rows: pd.DataFrame,
    planning_policy: str,
    workload_hours: int,
    window_start_utc: datetime,
    window_end_utc: datetime,
    slots: pd.DataFrame,
) -> PlanResult:
    jobs: list[PlannedJob] = []
    total_energy_kwh = 0.0
    total_co2_g = 0.0

    for _, row in rows.iterrows():
        start = pd.to_datetime(row["planned_start"], utc=True).to_pydatetime()
        end = pd.to_datetime(row["planned_end"], utc=True).to_pydatetime()
        runtime_minutes = max(int(round((end - start).total_seconds() / 60.0)), 1)
        avg_ci = weighted_average_ci(slots, start, end)
        power_kw = float(estimate_power_kw(str(row["job_id"])))
        energy_kwh, co2_g = estimate_co2_g(avg_ci, runtime_minutes * 60, power_kw)

        jobs.append(
            PlannedJob(
                job_id=row["job_id"],
                planned_start=start,
                planned_end=end,
                runtime_minutes=runtime_minutes,
                avg_ci=float(avg_ci),
                assumed_power_kw=power_kw,
                estimated_energy_kwh=float(energy_kwh),
                estimated_co2_g=float(co2_g),
            )
        )
        total_energy_kwh += float(energy_kwh)
        total_co2_g += float(co2_g)

    chain_start = jobs[0].planned_start
    chain_end = jobs[-1].planned_end
    window_end_ts = ensure_utc_timestamp(window_end_utc)
    window_start_ts = ensure_utc_timestamp(window_start_utc)

    return PlanResult(
        policy_name=planning_policy,
        workload_hours=workload_hours,
        window_start_utc=window_start_ts.to_pydatetime(),
        window_end_utc=window_end_ts.to_pydatetime(),
        chain_start=chain_start,
        chain_end=chain_end,
        total_runtime_minutes=sum(job.runtime_minutes for job in jobs),
        total_energy_kwh=float(total_energy_kwh),
        total_co2_g=float(total_co2_g),
        avg_ci=float(total_co2_g / total_energy_kwh) if total_energy_kwh else 0.0,
        deadline_slack_minutes=max((window_end_ts - ensure_utc_timestamp(chain_end)).total_seconds() / 60.0, 0.0),
        freshness_delay_minutes=max((ensure_utc_timestamp(chain_start) - window_start_ts).total_seconds() / 60.0, 0.0),
        jobs=jobs,
    )


def main(job_id: str = "pipeline_chain", chain_mode: bool = True) -> dict:
    ensure_plan_table()
    ensure_eval_table()

    selected_jobs = JOB_ORDER if chain_mode else [job_id]
    rows = _latest_rows_for_jobs(selected_jobs)
    planning_policy, workload_hours, window_start, window_end, plan_date = _plan_context(rows)
    slots = load_forecast_slots(window_start, window_end)

    planned_result = _plan_result_from_rows(
        rows=rows,
        planning_policy=planning_policy,
        workload_hours=workload_hours,
        window_start_utc=window_start,
        window_end_utc=window_end,
        slots=slots,
    )

    runtime_padding_factor = _padding_for_policy(planning_policy)
    baseline_result = plan_chain(
        slots=slots,
        job_ids=selected_jobs,
        window_start_utc=window_start,
        window_end_utc=window_end,
        policy_name="latest_feasible",
        workload_hours=workload_hours,
        runtime_padding_factor=runtime_padding_factor,
    )

    comparisons = compare_policies(
        slots=slots,
        job_ids=selected_jobs,
        window_start_utc=window_start,
        window_end_utc=window_end,
        workload_hours=workload_hours,
        policies=list(SUPPORTED_POLICIES),
    )
    feasible = [row["result"] for row in comparisons if row["status"] == "ok"]
    best_result = min(feasible, key=lambda result: result.total_co2_g) if feasible else None

    summary = evaluate_policy_pair(planned_result, baseline_result, best_result)
    runtime_seconds = int(summary.total_runtime_minutes * 60)
    assumed_power_kw = (
        summary.total_energy_kwh / (summary.total_runtime_minutes / 60.0)
        if summary.total_runtime_minutes > 0
        else None
    )

    record = {
        "job_id": "pipeline_chain" if len(selected_jobs) > 1 else selected_jobs[0],
        "plan_date": plan_date.date(),
        "planning_policy": planning_policy,
        "baseline_policy": baseline_result.policy_name,
        "workload_hours": workload_hours,
        "window_start_utc": window_start,
        "window_end_utc": window_end,
        "planned_start": summary.planned_start,
        "planned_end": summary.planned_end,
        "baseline_start": summary.baseline_start,
        "baseline_end": summary.baseline_end,
        "avg_ci_baseline": summary.avg_ci_baseline,
        "avg_ci_planned": summary.avg_ci_planned,
        "ci_reduction_percent": summary.ci_reduction_percent,
        "runtime_seconds": runtime_seconds,
        "assumed_power_kw": assumed_power_kw,
        "total_energy_kwh": summary.total_energy_kwh,
        "deadline_slack_minutes": summary.deadline_slack_minutes,
        "freshness_delay_minutes": summary.freshness_delay_minutes,
        "regret_vs_best_g": summary.regret_vs_best_g,
        "co2_planned_g": summary.co2_planned_g,
        "co2_baseline_g": summary.co2_baseline_g,
        "co2_saved_g": summary.co2_saved_g,
        "co2_saved_percent": summary.co2_saved_percent,
        "notes": (
            f"planned_policy={planning_policy}; baseline_policy=latest_feasible; "
            f"workload_hours={workload_hours}; runtime_padding_factor={runtime_padding_factor}"
        ),
    }

    eng = get_engine()
    with eng.begin() as conn:
        conn.execute(
            text(
                """
                INSERT INTO evaluation_results (
                  job_id, plan_date, planning_policy, baseline_policy, workload_hours,
                  window_start_utc, window_end_utc,
                  planned_start, planned_end, baseline_start, baseline_end,
                  avg_ci_baseline, avg_ci_planned, ci_reduction_percent,
                  runtime_seconds, assumed_power_kw, total_energy_kwh,
                  deadline_slack_minutes, freshness_delay_minutes, regret_vs_best_g,
                  co2_planned_g, co2_baseline_g, co2_saved_g, co2_saved_percent, notes
                )
                VALUES (
                  :job_id, :plan_date, :planning_policy, :baseline_policy, :workload_hours,
                  :window_start_utc, :window_end_utc,
                  :planned_start, :planned_end, :baseline_start, :baseline_end,
                  :avg_ci_baseline, :avg_ci_planned, :ci_reduction_percent,
                  :runtime_seconds, :assumed_power_kw, :total_energy_kwh,
                  :deadline_slack_minutes, :freshness_delay_minutes, :regret_vs_best_g,
                  :co2_planned_g, :co2_baseline_g, :co2_saved_g, :co2_saved_percent, :notes
                )
                """
            ),
            record,
        )

    return record


if __name__ == "__main__":
    print(main())
