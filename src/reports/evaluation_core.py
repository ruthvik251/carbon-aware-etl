from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime

from src.scheduler.policies import PlanResult


@dataclass
class EvaluationSummary:
    planned_policy: str
    baseline_policy: str
    workload_hours: int
    planned_start: datetime
    planned_end: datetime
    baseline_start: datetime
    baseline_end: datetime
    avg_ci_planned: float
    avg_ci_baseline: float
    ci_reduction_percent: float
    total_runtime_minutes: int
    total_energy_kwh: float
    co2_planned_g: float
    co2_baseline_g: float
    co2_saved_g: float
    co2_saved_percent: float
    deadline_slack_minutes: float
    freshness_delay_minutes: float
    regret_vs_best_g: float | None

    def to_dict(self) -> dict:
        return asdict(self)


def evaluate_policy_pair(
    planned: PlanResult,
    baseline: PlanResult,
    best: PlanResult | None = None,
) -> EvaluationSummary:
    avg_ci_baseline = float(baseline.avg_ci)
    avg_ci_planned = float(planned.avg_ci)
    co2_baseline_g = float(baseline.total_co2_g)
    co2_planned_g = float(planned.total_co2_g)
    co2_saved_g = co2_baseline_g - co2_planned_g

    ci_reduction_percent = 0.0
    if avg_ci_baseline:
        ci_reduction_percent = ((avg_ci_baseline - avg_ci_planned) / avg_ci_baseline) * 100.0

    co2_saved_percent = 0.0
    if co2_baseline_g:
        co2_saved_percent = (co2_saved_g / co2_baseline_g) * 100.0

    regret_vs_best_g = None if best is None else float(planned.total_co2_g - best.total_co2_g)

    return EvaluationSummary(
        planned_policy=planned.policy_name,
        baseline_policy=baseline.policy_name,
        workload_hours=int(planned.workload_hours),
        planned_start=planned.chain_start,
        planned_end=planned.chain_end,
        baseline_start=baseline.chain_start,
        baseline_end=baseline.chain_end,
        avg_ci_planned=avg_ci_planned,
        avg_ci_baseline=avg_ci_baseline,
        ci_reduction_percent=float(ci_reduction_percent),
        total_runtime_minutes=int(planned.total_runtime_minutes),
        total_energy_kwh=float(planned.total_energy_kwh),
        co2_planned_g=co2_planned_g,
        co2_baseline_g=co2_baseline_g,
        co2_saved_g=float(co2_saved_g),
        co2_saved_percent=float(co2_saved_percent),
        deadline_slack_minutes=float(planned.deadline_slack_minutes),
        freshness_delay_minutes=float(planned.freshness_delay_minutes),
        regret_vs_best_g=regret_vs_best_g,
    )
