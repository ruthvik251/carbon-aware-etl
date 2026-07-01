from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime
from typing import Iterable

import pandas as pd

from src.carbon.metrics import ensure_utc_timestamp, estimate_co2_g, weighted_average_ci
from src.scheduler.profiles import (
    DEFAULT_POLICY,
    DEFAULT_ROBUST_PADDING,
    SUPPORTED_POLICIES,
    canonical_job_order,
    estimate_power_kw,
    runtime_minutes_map,
)


@dataclass
class PlannedJob:
    job_id: str
    planned_start: datetime
    planned_end: datetime
    runtime_minutes: int
    avg_ci: float
    assumed_power_kw: float
    estimated_energy_kwh: float
    estimated_co2_g: float


@dataclass
class PlanResult:
    policy_name: str
    workload_hours: int
    window_start_utc: datetime
    window_end_utc: datetime
    chain_start: datetime
    chain_end: datetime
    total_runtime_minutes: int
    total_energy_kwh: float
    total_co2_g: float
    avg_ci: float
    deadline_slack_minutes: float
    freshness_delay_minutes: float
    jobs: list[PlannedJob]

    def to_summary_dict(self) -> dict:
        data = asdict(self)
        data["jobs"] = [asdict(job) for job in self.jobs]
        return data


def _candidate_starts(
    slots: pd.DataFrame,
    window_start: pd.Timestamp,
    latest_start: pd.Timestamp,
) -> list[pd.Timestamp]:
    points = {window_start, latest_start}

    for col in ("from_time", "to_time"):
        for value in slots[col]:
            ts = ensure_utc_timestamp(value)
            if window_start <= ts <= latest_start:
                points.add(ts)

    return sorted(points)


def _build_schedule(
    slots: pd.DataFrame,
    start_ts: pd.Timestamp,
    window_start_ts: pd.Timestamp,
    window_end_ts: pd.Timestamp,
    job_ids: list[str],
    runtime_map: dict[str, int],
    workload_hours: int,
    policy_name: str,
) -> PlanResult:
    current = start_ts
    planned_jobs: list[PlannedJob] = []
    total_energy_kwh = 0.0
    total_co2_g = 0.0

    for job_id in job_ids:
        runtime_minutes = int(runtime_map[job_id])
        end_ts = current + pd.Timedelta(minutes=runtime_minutes)
        if end_ts > window_end_ts:
            raise RuntimeError("Candidate schedule exceeds the planning window.")

        avg_ci = weighted_average_ci(slots, current, end_ts)
        power_kw = float(estimate_power_kw(job_id))
        runtime_seconds = runtime_minutes * 60
        energy_kwh, co2_g = estimate_co2_g(avg_ci, runtime_seconds, power_kw)

        planned_jobs.append(
            PlannedJob(
                job_id=job_id,
                planned_start=current.to_pydatetime(),
                planned_end=end_ts.to_pydatetime(),
                runtime_minutes=runtime_minutes,
                avg_ci=float(avg_ci),
                assumed_power_kw=power_kw,
                estimated_energy_kwh=float(energy_kwh),
                estimated_co2_g=float(co2_g),
            )
        )
        total_energy_kwh += float(energy_kwh)
        total_co2_g += float(co2_g)
        current = end_ts

    chain_start = planned_jobs[0].planned_start
    chain_end = planned_jobs[-1].planned_end
    deadline_slack_minutes = max((window_end_ts - current).total_seconds() / 60.0, 0.0)
    freshness_delay_minutes = max((start_ts - window_start_ts).total_seconds() / 60.0, 0.0)
    avg_ci = (total_co2_g / total_energy_kwh) if total_energy_kwh > 0 else 0.0

    return PlanResult(
        policy_name=policy_name,
        workload_hours=max(int(workload_hours), 1),
        window_start_utc=window_start_ts.to_pydatetime(),
        window_end_utc=window_end_ts.to_pydatetime(),
        chain_start=chain_start,
        chain_end=chain_end,
        total_runtime_minutes=sum(runtime_map.values()),
        total_energy_kwh=float(total_energy_kwh),
        total_co2_g=float(total_co2_g),
        avg_ci=float(avg_ci),
        deadline_slack_minutes=float(deadline_slack_minutes),
        freshness_delay_minutes=float(freshness_delay_minutes),
        jobs=planned_jobs,
    )


def plan_chain(
    slots: pd.DataFrame,
    job_ids: Iterable[str],
    window_start_utc: datetime,
    window_end_utc: datetime,
    policy_name: str = DEFAULT_POLICY,
    workload_hours: int = 1,
    robust_padding: float = DEFAULT_ROBUST_PADDING,
    runtime_padding_factor: float | None = None,
) -> PlanResult:
    ordered_jobs = canonical_job_order(list(job_ids))
    if not ordered_jobs:
        raise RuntimeError("No supported jobs selected for planning.")
    if policy_name not in SUPPORTED_POLICIES:
        raise RuntimeError(f"Unsupported policy: {policy_name}")

    window_start_ts = ensure_utc_timestamp(window_start_utc)
    window_end_ts = ensure_utc_timestamp(window_end_utc)
    if window_start_ts >= window_end_ts:
        raise RuntimeError("window_start_utc must be before window_end_utc")

    if runtime_padding_factor is not None:
        padding_factor = max(float(runtime_padding_factor), 0.0)
    else:
        padding_factor = robust_padding if policy_name == "robust_carbon_min" else 0.0
    runtime_map = runtime_minutes_map(
        ordered_jobs,
        workload_hours=workload_hours,
        padding_factor=padding_factor,
    )
    total_runtime_minutes = sum(runtime_map.values())
    latest_start = window_end_ts - pd.Timedelta(minutes=total_runtime_minutes)
    if latest_start < window_start_ts:
        raise RuntimeError("Window too small for the selected jobs and workload.")

    normalized_slots = slots.copy()
    normalized_slots["from_time"] = pd.to_datetime(normalized_slots["from_time"], utc=True)
    normalized_slots["to_time"] = pd.to_datetime(normalized_slots["to_time"], utc=True)

    if policy_name == "earliest_feasible":
        return _build_schedule(
            normalized_slots,
            window_start_ts,
            window_start_ts,
            window_end_ts,
            ordered_jobs,
            runtime_map,
            workload_hours,
            policy_name,
        )

    if policy_name == "latest_feasible":
        return _build_schedule(
            normalized_slots,
            latest_start,
            window_start_ts,
            window_end_ts,
            ordered_jobs,
            runtime_map,
            workload_hours,
            policy_name,
        )

    best_result: PlanResult | None = None
    for candidate_start in _candidate_starts(normalized_slots, window_start_ts, latest_start):
        try:
            result = _build_schedule(
                normalized_slots,
                candidate_start,
                window_start_ts,
                window_end_ts,
                ordered_jobs,
                runtime_map,
                workload_hours,
                policy_name,
            )
        except RuntimeError:
            continue

        if best_result is None or result.total_co2_g < best_result.total_co2_g:
            best_result = result

    if best_result is None:
        raise RuntimeError("Could not find a feasible schedule inside the requested window.")
    return best_result


def compare_policies(
    slots: pd.DataFrame,
    job_ids: Iterable[str],
    window_start_utc: datetime,
    window_end_utc: datetime,
    workload_hours: int = 1,
    policies: Iterable[str] | None = None,
    robust_padding: float = DEFAULT_ROBUST_PADDING,
) -> list[dict]:
    selected_policies = list(policies or SUPPORTED_POLICIES)
    results: list[dict] = []

    for policy_name in selected_policies:
        try:
            result = plan_chain(
                slots=slots,
                job_ids=list(job_ids),
                window_start_utc=window_start_utc,
                window_end_utc=window_end_utc,
                policy_name=policy_name,
                workload_hours=workload_hours,
                robust_padding=robust_padding,
            )
            results.append(
                {
                    "policy_name": policy_name,
                    "status": "ok",
                    "result": result,
                    "error_message": None,
                }
            )
        except Exception as exc:
            results.append(
                {
                    "policy_name": policy_name,
                    "status": "error",
                    "result": None,
                    "error_message": str(exc),
                }
            )

    feasible = [row["result"] for row in results if row["status"] == "ok"]
    best_co2_g = min((row.total_co2_g for row in feasible), default=None)

    for row in results:
        if row["status"] == "ok" and best_co2_g is not None:
            result = row["result"]
            row["regret_g"] = float(result.total_co2_g - best_co2_g)
            row["relative_to_best_percent"] = (
                (row["regret_g"] / best_co2_g) * 100.0 if best_co2_g else 0.0
            )
        else:
            row["regret_g"] = None
            row["relative_to_best_percent"] = None

    return results
