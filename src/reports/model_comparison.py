from __future__ import annotations

import json
from datetime import datetime, timezone
from uuid import uuid4

from sqlalchemy import text

from src.db.connection import get_engine
from src.reports.backtesting import backfill_historical_carbon, run_historical_backtest
from src.scheduler.calibration import (
    DEFAULT_BLENDED_CALIBRATED_WEIGHT,
    blend_runtime_models,
    calibrate_models,
)
from src.scheduler import profiles


CREATE_SQL = """
CREATE TABLE IF NOT EXISTS model_comparison_results (
  id BIGSERIAL PRIMARY KEY,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  comparison_id TEXT NOT NULL,
  result_json TEXT NOT NULL
);
"""

MODEL_SPECS = {
    "default_model": {
        "label": "Default model",
        "calibration_scope": "default_model",
    },
    "blended_cold_start_calibrated": {
        "label": "Blended cold-start calibrated",
        "calibration_scope": "blended_cold_start",
    },
    "all_runs_calibrated": {
        "label": "All-runs calibrated",
        "calibration_scope": "all_runs",
    },
    "cold_start_only_calibrated": {
        "label": "Cold-start-only calibrated",
        "calibration_scope": "cold_start_only",
    },
}


def ensure_table() -> None:
    eng = get_engine()
    with eng.begin() as conn:
        conn.execute(text(CREATE_SQL))


def _selected_model_keys(model_keys: list[str] | None = None) -> list[str]:
    requested = model_keys or [
        "default_model",
        "cold_start_only_calibrated",
        "blended_cold_start_calibrated",
    ]
    ordered = []
    for key in requested:
        if key not in MODEL_SPECS:
            raise RuntimeError(
                f"Unsupported model key: {key}. "
                f"Choose from {', '.join(MODEL_SPECS)}."
            )
        if key not in ordered:
            ordered.append(key)
    return ordered


def _default_model_payload() -> dict:
    profiles.clear_calibrated_models()
    return {
        "calibration_id": None,
        "calibrated_at": None,
        "applied": True,
        "persisted": False,
        "allow_power_from_emissions": False,
        "calibration_scope": "default_model",
        "calibration_scope_label": "default_model",
        "run_tag_filter": None,
        "runtime_models": {},
        "power_models": {},
    }


def _activate_model(model_key: str) -> dict:
    if model_key == "default_model":
        return _default_model_payload()

    if model_key == "blended_cold_start_calibrated":
        base_calibration = calibrate_models(
            apply=False,
            allow_power_from_emissions=False,
            scope="cold_start_only",
            persist=False,
        )
        blended_runtime_models = blend_runtime_models(
            base_calibration["runtime_models"],
            calibrated_weight=DEFAULT_BLENDED_CALIBRATED_WEIGHT,
        )
        profiles.set_calibrated_models(
            runtime_models=blended_runtime_models,
            power_models=base_calibration["power_models"],
        )
        return {
            **base_calibration,
            "calibration_id": None,
            "calibration_scope": "blended_cold_start",
            "calibration_scope_label": (
                f"blended_cold_start_default_{int(round((1.0 - DEFAULT_BLENDED_CALIBRATED_WEIGHT) * 100))}"
                f"_calibrated_{int(round(DEFAULT_BLENDED_CALIBRATED_WEIGHT * 100))}"
            ),
            "runtime_models": blended_runtime_models,
            "blend_calibrated_weight": DEFAULT_BLENDED_CALIBRATED_WEIGHT,
            "blend_default_weight": 1.0 - DEFAULT_BLENDED_CALIBRATED_WEIGHT,
            "blend_parent_scope": "cold_start_only",
        }

    calibration = calibrate_models(
        apply=False,
        allow_power_from_emissions=False,
        scope=MODEL_SPECS[model_key]["calibration_scope"],
        persist=False,
    )
    profiles.set_calibrated_models(
        runtime_models=calibration["runtime_models"],
        power_models=calibration["power_models"],
    )
    return calibration


def _runtime_sample_total(calibration: dict) -> int:
    return int(
        sum(
            int(model.get("sample_count") or 0)
            for model in (calibration.get("runtime_models") or {}).values()
        )
    )


def _runtime_unique_workloads(calibration: dict) -> int:
    return int(
        sum(
            int(model.get("unique_workload_count") or 0)
            for model in (calibration.get("runtime_models") or {}).values()
        )
    )


def _best_policy_row(backtest: dict) -> dict | None:
    rows = backtest.get("by_policy") or []
    if not rows:
        return None
    ranked = sorted(
        rows,
        key=lambda row: (
            -(row.get("actual_win_count") or 0),
            -(row.get("avg_actual_saved_vs_baseline_percent") or float("-inf")),
            row.get("avg_actual_regret_g") or float("inf"),
        ),
    )
    return ranked[0]


def _build_model_result(model_key: str, calibration: dict, backtest: dict) -> dict:
    summary = backtest.get("summary") or {}
    best_policy = _best_policy_row(backtest)
    return {
        "model_key": model_key,
        "label": MODEL_SPECS[model_key]["label"],
        "status": "ok",
        "error_message": None,
        "calibration_id": calibration.get("calibration_id"),
        "calibration_scope": calibration.get("calibration_scope"),
        "calibration_scope_label": calibration.get("calibration_scope_label"),
        "run_tag_filter": calibration.get("run_tag_filter"),
        "blend_calibrated_weight": calibration.get("blend_calibrated_weight"),
        "blend_default_weight": calibration.get("blend_default_weight"),
        "blend_parent_scope": calibration.get("blend_parent_scope"),
        "runtime_sample_total": _runtime_sample_total(calibration),
        "runtime_unique_workload_total": _runtime_unique_workloads(calibration),
        "scenario_count": summary.get("scenario_count"),
        "study_id": summary.get("study_id"),
        "avg_forecast_ci_error_abs_percent": summary.get("avg_forecast_ci_error_abs_percent"),
        "avg_forecast_ci_error_abs_gco2_per_kwh": summary.get("avg_forecast_ci_error_abs_gco2_per_kwh"),
        "avg_planned_co2_error_abs_percent": summary.get("avg_forecast_error_abs_percent"),
        "avg_saved_vs_baseline_percent": summary.get("avg_actual_saved_vs_baseline_percent"),
        "best_policy_by_wins": None if best_policy is None else best_policy.get("policy_name"),
        "best_policy_win_count": None if best_policy is None else best_policy.get("actual_win_count"),
        "policy_rows": backtest.get("by_policy") or [],
        "backtest_summary": summary,
    }


def _build_error_result(model_key: str, error_message: str) -> dict:
    return {
        "model_key": model_key,
        "label": MODEL_SPECS[model_key]["label"],
        "status": "error",
        "error_message": error_message,
        "calibration_id": None,
        "calibration_scope": MODEL_SPECS[model_key]["calibration_scope"],
        "calibration_scope_label": MODEL_SPECS[model_key]["calibration_scope"],
        "run_tag_filter": None,
        "blend_calibrated_weight": None,
        "blend_default_weight": None,
        "blend_parent_scope": None,
        "runtime_sample_total": 0,
        "runtime_unique_workload_total": 0,
        "scenario_count": None,
        "study_id": None,
        "avg_forecast_ci_error_abs_percent": None,
        "avg_forecast_ci_error_abs_gco2_per_kwh": None,
        "avg_planned_co2_error_abs_percent": None,
        "avg_saved_vs_baseline_percent": None,
        "best_policy_by_wins": None,
        "best_policy_win_count": None,
        "policy_rows": [],
        "backtest_summary": None,
    }


def _headline(summary_rows: list[dict]) -> dict:
    ok_rows = [row for row in summary_rows if row.get("status") == "ok"]
    if not ok_rows:
        return {
            "lowest_ci_error_model": None,
            "lowest_co2_error_model": None,
            "highest_savings_model": None,
        }

    ci_winner = min(
        ok_rows,
        key=lambda row: float("inf") if row.get("avg_forecast_ci_error_abs_percent") is None else row["avg_forecast_ci_error_abs_percent"],
    )
    co2_winner = min(
        ok_rows,
        key=lambda row: float("inf") if row.get("avg_planned_co2_error_abs_percent") is None else row["avg_planned_co2_error_abs_percent"],
    )
    savings_winner = max(
        ok_rows,
        key=lambda row: float("-inf") if row.get("avg_saved_vs_baseline_percent") is None else row["avg_saved_vs_baseline_percent"],
    )
    return {
        "lowest_ci_error_model": ci_winner.get("label"),
        "lowest_co2_error_model": co2_winner.get("label"),
        "highest_savings_model": savings_winner.get("label"),
    }


def run_model_comparison(
    history_start_utc: datetime,
    history_end_utc: datetime,
    workload_hours_options: list[int],
    window_hours_options: list[int],
    jobs: list[str] | None = None,
    policies: list[str] | None = None,
    max_scenarios: int = 36,
    stride_hours: int = 6,
    backfill_missing: bool = False,
    model_keys: list[str] | None = None,
) -> dict:
    ensure_table()

    selected_models = _selected_model_keys(model_keys)
    comparison_id = str(uuid4())
    created_at = datetime.now(timezone.utc).isoformat()

    if backfill_missing:
        backfill_historical_carbon(history_start_utc, history_end_utc)

    snapshot = profiles.get_calibrated_models_snapshot()
    model_results: list[dict] = []

    try:
        for model_key in selected_models:
            try:
                calibration = _activate_model(model_key)
                backtest = run_historical_backtest(
                    history_start_utc=history_start_utc,
                    history_end_utc=history_end_utc,
                    workload_hours_options=workload_hours_options,
                    window_hours_options=window_hours_options,
                    jobs=jobs,
                    policies=policies,
                    max_scenarios=max_scenarios,
                    stride_hours=stride_hours,
                    backfill_missing=False,
                    persist=False,
                )
                model_results.append(_build_model_result(model_key, calibration, backtest))
            except Exception as exc:
                model_results.append(_build_error_result(model_key, str(exc)))
    finally:
        profiles.set_calibrated_models(
            runtime_models=snapshot.get("runtime_models"),
            power_models=snapshot.get("power_models"),
        )

    payload = {
        "comparison_id": comparison_id,
        "created_at": created_at,
        "history_start_utc": history_start_utc.isoformat(),
        "history_end_utc": history_end_utc.isoformat(),
        "config": {
            "workload_hours_options": [int(value) for value in workload_hours_options],
            "window_hours_options": [int(value) for value in window_hours_options],
            "max_scenarios": int(max_scenarios),
            "stride_hours": int(stride_hours),
            "jobs": jobs,
            "policies": policies,
            "backfill_missing": bool(backfill_missing),
            "blend_calibrated_weight": DEFAULT_BLENDED_CALIBRATED_WEIGHT,
        },
        "models": model_results,
        "headline": _headline(model_results),
    }

    eng = get_engine()
    with eng.begin() as conn:
        conn.execute(
            text(
                """
                INSERT INTO model_comparison_results (
                  comparison_id, result_json
                )
                VALUES (
                  :comparison_id, :result_json
                )
                """
            ),
            {
                "comparison_id": comparison_id,
                "result_json": json.dumps(payload),
            },
        )

    return payload


def latest_model_comparison_payload(comparison_id: str | None = None) -> dict | None:
    ensure_table()
    eng = get_engine()
    params: dict[str, object] = {}
    where = ""
    if comparison_id:
        where = "WHERE comparison_id = :comparison_id"
        params["comparison_id"] = comparison_id
    df = None
    import pandas as pd

    df = pd.read_sql(
        text(
            f"""
            SELECT comparison_id, result_json
            FROM model_comparison_results
            {where}
            ORDER BY created_at DESC, id DESC
            LIMIT 1
            """
        ),
        eng,
        params=params,
    )
    if df.empty:
        return None
    return json.loads(str(df.iloc[0]["result_json"]))
