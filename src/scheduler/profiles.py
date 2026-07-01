from __future__ import annotations

import math
from copy import deepcopy


JOB_ORDER = [
    "bronze_ingest_hourly",
    "silver_clean_hourly",
    "gold_daily_aggregate",
]

POWER_PROFILE_KW = {
    "bronze_ingest_hourly": 0.05,
    "silver_clean_hourly": 0.10,
    "gold_daily_aggregate": 0.25,
}

# One-hour defaults preserve the current MVP assumptions. Additional workload
# hours scale linearly so heavier experiments reserve more compute time.
BASE_RUNTIME_MINUTES = {
    "bronze_ingest_hourly": 5.0,
    "silver_clean_hourly": 10.0,
    "gold_daily_aggregate": 60.0,
}

RUNTIME_INCREMENT_PER_EXTRA_HOUR = {
    "bronze_ingest_hourly": 1.5,
    "silver_clean_hourly": 2.5,
    "gold_daily_aggregate": 6.0,
}

SUPPORTED_POLICIES = (
    "earliest_feasible",
    "latest_feasible",
    "carbon_min_ci",
    "robust_carbon_min",
)

DEFAULT_POLICY = "carbon_min_ci"
DEFAULT_ROBUST_PADDING = 0.25
_RUNTIME_MODEL_OVERRIDES: dict[str, dict] = {}
_POWER_MODEL_OVERRIDES: dict[str, dict] = {}


def canonical_job_order(job_ids: list[str]) -> list[str]:
    return [job_id for job_id in JOB_ORDER if job_id in job_ids]


def set_calibrated_models(runtime_models: dict[str, dict] | None = None, power_models: dict[str, dict] | None = None) -> None:
    global _RUNTIME_MODEL_OVERRIDES, _POWER_MODEL_OVERRIDES
    _RUNTIME_MODEL_OVERRIDES = dict(runtime_models or {})
    _POWER_MODEL_OVERRIDES = dict(power_models or {})


def clear_calibrated_models() -> None:
    set_calibrated_models({}, {})


def get_calibrated_models_snapshot() -> dict[str, dict[str, dict]]:
    return {
        "runtime_models": deepcopy(_RUNTIME_MODEL_OVERRIDES),
        "power_models": deepcopy(_POWER_MODEL_OVERRIDES),
    }


def active_runtime_model(job_id: str) -> dict:
    override = _RUNTIME_MODEL_OVERRIDES.get(job_id) or {}
    return {
        "base_minutes": float(override.get("base_minutes", BASE_RUNTIME_MINUTES.get(job_id, 30.0))),
        "increment_minutes_per_extra_hour": float(
            override.get("increment_minutes_per_extra_hour", RUNTIME_INCREMENT_PER_EXTRA_HOUR.get(job_id, 2.0))
        ),
        "source": override.get("source", "default_assumption"),
        "sample_count": override.get("sample_count"),
        "unique_workload_count": override.get("unique_workload_count"),
        "r2": override.get("r2"),
        "mae_minutes": override.get("mae_minutes"),
    }


def estimate_power_kw(job_id: str) -> float:
    override = _POWER_MODEL_OVERRIDES.get(job_id) or {}
    return float(override.get("power_kw", POWER_PROFILE_KW.get(job_id, 0.15)))


def estimate_runtime_minutes(
    job_id: str,
    workload_hours: int = 1,
    padding_factor: float = 0.0,
) -> int:
    hours = max(int(workload_hours), 1)
    model = active_runtime_model(job_id)
    base = float(model["base_minutes"])
    increment = float(model["increment_minutes_per_extra_hour"])
    runtime = base + max(hours - 1, 0) * increment
    runtime *= 1.0 + max(float(padding_factor), 0.0)
    return max(int(math.ceil(runtime)), 1)


def runtime_minutes_map(
    job_ids: list[str],
    workload_hours: int = 1,
    padding_factor: float = 0.0,
) -> dict[str, int]:
    return {
        job_id: estimate_runtime_minutes(
            job_id,
            workload_hours=workload_hours,
            padding_factor=padding_factor,
        )
        for job_id in job_ids
    }
