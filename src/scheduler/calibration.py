from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from uuid import uuid4

import numpy as np
import pandas as pd
from sqlalchemy import text

from src.db.connection import get_engine
from src.scheduler import profiles


CREATE_SQL = """
CREATE TABLE IF NOT EXISTS model_calibrations (
  id BIGSERIAL PRIMARY KEY,
  calibration_id TEXT NOT NULL,
  calibrated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  calibration_scope TEXT NOT NULL DEFAULT 'all_runs',
  run_tag_filter TEXT,
  job_id TEXT NOT NULL,
  runtime_sample_count INTEGER NOT NULL,
  runtime_unique_workload_count INTEGER NOT NULL,
  runtime_base_minutes NUMERIC NOT NULL,
  runtime_increment_minutes_per_extra_hour NUMERIC NOT NULL,
  runtime_r2 NUMERIC,
  runtime_mae_minutes NUMERIC,
  runtime_source TEXT NOT NULL,
  power_kw NUMERIC NOT NULL,
  power_sample_count INTEGER NOT NULL,
  power_source TEXT NOT NULL,
  notes TEXT
);
"""

ALTERS = [
    "ALTER TABLE model_calibrations ADD COLUMN IF NOT EXISTS calibration_scope TEXT NOT NULL DEFAULT 'all_runs';",
    "ALTER TABLE model_calibrations ADD COLUMN IF NOT EXISTS run_tag_filter TEXT;",
]

DEFAULT_COLD_START_RUN_TAGS = ("calibration",)
DEFAULT_BLENDED_CALIBRATED_WEIGHT = 0.35


@dataclass
class RuntimeCalibration:
    job_id: str
    sample_count: int
    unique_workload_count: int
    base_minutes: float
    increment_minutes_per_extra_hour: float
    r2: float | None
    mae_minutes: float | None
    source: str
    notes: str


@dataclass
class PowerCalibration:
    job_id: str
    power_kw: float
    sample_count: int
    source: str
    notes: str


def ensure_table() -> None:
    eng = get_engine()
    with eng.begin() as conn:
        conn.execute(text(CREATE_SQL))
        for stmt in ALTERS:
            conn.execute(text(stmt))


def normalize_run_tags(run_tags: list[str] | tuple[str, ...] | None) -> list[str] | None:
    if not run_tags:
        return None
    normalized = sorted({str(tag).strip() for tag in run_tags if str(tag).strip()})
    return normalized or None


def resolve_calibration_scope(scope: str | None = None, run_tags: list[str] | tuple[str, ...] | None = None) -> tuple[str, list[str] | None]:
    scope_value = (scope or "").strip().lower()
    normalized_tags = normalize_run_tags(run_tags)

    if scope_value == "" and normalized_tags:
        return "custom_tags", normalized_tags
    if scope_value in {"", "all_runs"}:
        return "all_runs", None
    if scope_value == "cold_start_only":
        return "cold_start_only", list(DEFAULT_COLD_START_RUN_TAGS)
    if scope_value == "custom_tags":
        if not normalized_tags:
            raise ValueError("custom_tags calibration scope requires at least one run tag.")
        return "custom_tags", normalized_tags
    if normalized_tags:
        return "custom_tags", normalized_tags
    raise ValueError("Unsupported calibration scope. Use all_runs, cold_start_only, or custom_tags.")


def _run_tag_filter_text(run_tags: list[str] | None) -> str | None:
    if not run_tags:
        return None
    return ",".join(run_tags)


def _successful_runs_df(run_tags: list[str] | None = None) -> pd.DataFrame:
    eng = get_engine()
    sql = """
        SELECT job_id, workload_hours, runtime_seconds, run_tag
        FROM job_runs
        WHERE status = 'success'
          AND workload_hours IS NOT NULL
          AND runtime_seconds IS NOT NULL
          AND runtime_seconds > 0
    """
    params = {}
    if run_tags:
        sql += " AND run_tag = ANY(:run_tags)"
        params["run_tags"] = run_tags
    sql += " ORDER BY id"
    return pd.read_sql(text(sql), eng, params=params)


def _effective_power_df(run_tags: list[str] | None = None) -> pd.DataFrame:
    eng = get_engine()
    sql = """
        SELECT e.job_id, e.runtime_seconds, e.energy_kwh, r.run_tag
        FROM job_emissions e
        JOIN job_runs r ON r.id = e.job_run_id
        WHERE e.runtime_seconds IS NOT NULL
          AND e.runtime_seconds > 0
          AND e.energy_kwh IS NOT NULL
          AND e.energy_kwh > 0
    """
    params = {}
    if run_tags:
        sql += " AND r.run_tag = ANY(:run_tags)"
        params["run_tags"] = run_tags
    sql += " ORDER BY e.id"
    return pd.read_sql(text(sql), eng, params=params)


def _safe_r2(y_true: np.ndarray, y_pred: np.ndarray) -> float | None:
    if len(y_true) < 2:
        return None
    ss_res = float(np.sum((y_true - y_pred) ** 2))
    ss_tot = float(np.sum((y_true - np.mean(y_true)) ** 2))
    if ss_tot <= 0:
        return None
    return 1.0 - (ss_res / ss_tot)


def fit_runtime_calibration(job_id: str, samples: pd.DataFrame) -> RuntimeCalibration:
    default_base = float(profiles.BASE_RUNTIME_MINUTES.get(job_id, 30.0))
    default_increment = float(profiles.RUNTIME_INCREMENT_PER_EXTRA_HOUR.get(job_id, 2.0))

    if samples.empty:
        return RuntimeCalibration(
            job_id=job_id,
            sample_count=0,
            unique_workload_count=0,
            base_minutes=default_base,
            increment_minutes_per_extra_hour=default_increment,
            r2=None,
            mae_minutes=None,
            source="default_no_runtime_samples",
            notes="No successful job_runs with workload_hours/runtime_seconds were available.",
        )

    df = samples.copy()
    df["workload_hours"] = df["workload_hours"].astype(int)
    df["runtime_minutes"] = df["runtime_seconds"].astype(float) / 60.0
    sample_count = int(len(df))
    unique_workloads = int(df["workload_hours"].nunique())
    x_hours = df["workload_hours"].astype(float).to_numpy()
    y_minutes = df["runtime_minutes"].to_numpy()

    if unique_workloads >= 2:
        slope, intercept = np.polyfit(x_hours, y_minutes, 1)
        increment = max(float(slope), 0.0)
        base_minutes = max(float(intercept + slope), 1.0)
        predictions = (intercept + slope * x_hours).astype(float)
        source = "fitted_linear_runtime_model"
        notes = "Runtime model fitted from observed job_runs using linear regression on workload_hours."
    else:
        mean_runtime = float(df["runtime_minutes"].mean())
        observed_hours = max(int(df["workload_hours"].iloc[0]), 1)
        increment = default_increment
        base_minutes = max(mean_runtime - max(observed_hours - 1, 0) * increment, 1.0)
        predictions = np.full_like(y_minutes, fill_value=(base_minutes + max(observed_hours - 1, 0) * increment), dtype=float)
        source = "anchored_default_slope"
        notes = (
            "Only one workload size was observed, so the default slope was preserved and the base runtime was "
            "anchored to the observed mean."
        )

    mae = float(np.mean(np.abs(y_minutes - predictions))) if len(predictions) else None
    return RuntimeCalibration(
        job_id=job_id,
        sample_count=sample_count,
        unique_workload_count=unique_workloads,
        base_minutes=float(base_minutes),
        increment_minutes_per_extra_hour=float(increment),
        r2=_safe_r2(y_minutes, predictions),
        mae_minutes=mae,
        source=source,
        notes=notes,
    )


def fit_power_calibration(job_id: str, samples: pd.DataFrame, allow_power_from_emissions: bool = False) -> PowerCalibration:
    default_power = float(profiles.POWER_PROFILE_KW.get(job_id, 0.15))

    if not allow_power_from_emissions or samples.empty:
        source = "default_assumption" if not allow_power_from_emissions else "default_no_power_samples"
        notes = (
            "Power remains a fixed engineering assumption because the project does not capture direct energy telemetry."
            if not allow_power_from_emissions
            else "No job_emissions rows were available, so the default assumed power profile was retained."
        )
        return PowerCalibration(
            job_id=job_id,
            power_kw=default_power,
            sample_count=0 if samples.empty else int(len(samples)),
            source=source,
            notes=notes,
        )

    df = samples.copy()
    runtime_hours = df["runtime_seconds"].astype(float) / 3600.0
    effective_power = df["energy_kwh"].astype(float) / runtime_hours
    return PowerCalibration(
        job_id=job_id,
        power_kw=float(effective_power.mean()),
        sample_count=int(len(df)),
        source="estimated_from_job_emissions",
        notes="Effective power estimated from job_emissions. Use cautiously because emissions are model-derived rather than metered.",
    )


def calibration_scope_label(calibration_scope: str, run_tags: list[str] | None) -> str:
    if calibration_scope == "all_runs":
        return "all_runs"
    if calibration_scope == "cold_start_only":
        return "cold_start_only"
    if calibration_scope == "custom_tags":
        return f"custom_tags:{_run_tag_filter_text(run_tags) or '-'}"
    return calibration_scope


def default_runtime_models_payload() -> dict[str, dict]:
    payload: dict[str, dict] = {}
    for job_id in profiles.JOB_ORDER:
        payload[job_id] = {
            "base_minutes": float(profiles.BASE_RUNTIME_MINUTES.get(job_id, 30.0)),
            "increment_minutes_per_extra_hour": float(
                profiles.RUNTIME_INCREMENT_PER_EXTRA_HOUR.get(job_id, 2.0)
            ),
            "sample_count": 0,
            "unique_workload_count": 0,
            "source": "default_assumption",
            "r2": None,
            "mae_minutes": None,
        }
    return payload


def blend_runtime_models(
    calibrated_runtime_models: dict[str, dict],
    calibrated_weight: float = DEFAULT_BLENDED_CALIBRATED_WEIGHT,
) -> dict[str, dict]:
    alpha = min(max(float(calibrated_weight), 0.0), 1.0)
    default_models = default_runtime_models_payload()
    blended: dict[str, dict] = {}

    for job_id in profiles.JOB_ORDER:
        default_model = default_models[job_id]
        calibrated_model = dict(calibrated_runtime_models.get(job_id) or {})
        default_base = float(default_model["base_minutes"])
        default_increment = float(default_model["increment_minutes_per_extra_hour"])
        calibrated_base = float(calibrated_model.get("base_minutes", default_base))
        calibrated_increment = float(calibrated_model.get("increment_minutes_per_extra_hour", default_increment))

        blended[job_id] = {
            "base_minutes": ((1.0 - alpha) * default_base) + (alpha * calibrated_base),
            "increment_minutes_per_extra_hour": ((1.0 - alpha) * default_increment) + (alpha * calibrated_increment),
            "sample_count": calibrated_model.get("sample_count", 0),
            "unique_workload_count": calibrated_model.get("unique_workload_count", 0),
            "source": f"blended_default_{int(round((1.0 - alpha) * 100))}_calibrated_{int(round(alpha * 100))}",
            "r2": calibrated_model.get("r2"),
            "mae_minutes": calibrated_model.get("mae_minutes"),
            "blend_calibrated_weight": alpha,
        }

    return blended


def calibrate_models(
    apply: bool = True,
    allow_power_from_emissions: bool = False,
    scope: str | None = None,
    run_tags: list[str] | tuple[str, ...] | None = None,
    persist: bool = True,
) -> dict:
    ensure_table()

    calibration_scope, normalized_tags = resolve_calibration_scope(scope=scope, run_tags=run_tags)
    runs_df = _successful_runs_df(run_tags=normalized_tags)
    power_df = (
        _effective_power_df(run_tags=normalized_tags)
        if allow_power_from_emissions
        else pd.DataFrame(columns=["job_id", "runtime_seconds", "energy_kwh", "run_tag"])
    )
    calibration_id = str(uuid4())
    calibrated_at = datetime.now(timezone.utc)

    runtime_models: dict[str, dict] = {}
    power_models: dict[str, dict] = {}
    records: list[dict] = []

    for job_id in profiles.JOB_ORDER:
        runtime_cal = fit_runtime_calibration(job_id, runs_df[runs_df["job_id"] == job_id].copy())
        power_cal = fit_power_calibration(
            job_id,
            power_df[power_df["job_id"] == job_id].copy(),
            allow_power_from_emissions=allow_power_from_emissions,
        )

        runtime_models[job_id] = {
            "base_minutes": runtime_cal.base_minutes,
            "increment_minutes_per_extra_hour": runtime_cal.increment_minutes_per_extra_hour,
            "sample_count": runtime_cal.sample_count,
            "unique_workload_count": runtime_cal.unique_workload_count,
            "source": runtime_cal.source,
            "r2": runtime_cal.r2,
            "mae_minutes": runtime_cal.mae_minutes,
        }
        if power_cal.source != "default_assumption":
            power_models[job_id] = {
                "power_kw": power_cal.power_kw,
                "sample_count": power_cal.sample_count,
                "source": power_cal.source,
            }

        records.append(
            {
                "calibration_id": calibration_id,
                "calibrated_at": calibrated_at,
                "calibration_scope": calibration_scope,
                "run_tag_filter": _run_tag_filter_text(normalized_tags),
                "job_id": job_id,
                "runtime_sample_count": runtime_cal.sample_count,
                "runtime_unique_workload_count": runtime_cal.unique_workload_count,
                "runtime_base_minutes": runtime_cal.base_minutes,
                "runtime_increment_minutes_per_extra_hour": runtime_cal.increment_minutes_per_extra_hour,
                "runtime_r2": runtime_cal.r2,
                "runtime_mae_minutes": runtime_cal.mae_minutes,
                "runtime_source": runtime_cal.source,
                "power_kw": power_cal.power_kw,
                "power_sample_count": power_cal.sample_count,
                "power_source": power_cal.source,
                "notes": f"{runtime_cal.notes} | {power_cal.notes}",
            }
        )

    if persist:
        eng = get_engine()
        with eng.begin() as conn:
            conn.execute(
                text(
                    """
                    INSERT INTO model_calibrations (
                      calibration_id, calibrated_at, calibration_scope, run_tag_filter, job_id,
                      runtime_sample_count, runtime_unique_workload_count,
                      runtime_base_minutes, runtime_increment_minutes_per_extra_hour,
                      runtime_r2, runtime_mae_minutes, runtime_source,
                      power_kw, power_sample_count, power_source, notes
                    )
                    VALUES (
                      :calibration_id, :calibrated_at, :calibration_scope, :run_tag_filter, :job_id,
                      :runtime_sample_count, :runtime_unique_workload_count,
                      :runtime_base_minutes, :runtime_increment_minutes_per_extra_hour,
                      :runtime_r2, :runtime_mae_minutes, :runtime_source,
                      :power_kw, :power_sample_count, :power_source, :notes
                    )
                    """
                ),
                records,
            )

    if apply:
        profiles.set_calibrated_models(runtime_models=runtime_models, power_models=power_models)

    return {
        "calibration_id": calibration_id,
        "calibrated_at": calibrated_at.isoformat(),
        "applied": apply,
        "persisted": persist,
        "allow_power_from_emissions": allow_power_from_emissions,
        "calibration_scope": calibration_scope,
        "calibration_scope_label": calibration_scope_label(calibration_scope, normalized_tags),
        "run_tag_filter": normalized_tags,
        "runtime_models": runtime_models,
        "power_models": power_models,
    }


def latest_calibration_rows(calibration_scope: str | None = None) -> pd.DataFrame:
    ensure_table()
    eng = get_engine()
    scope_filter = ""
    params: dict[str, object] = {}
    if calibration_scope:
        scope_filter = "WHERE calibration_scope = :calibration_scope"
        params["calibration_scope"] = calibration_scope
    latest_df = pd.read_sql(
        text(
            f"""
            SELECT calibration_id
            FROM model_calibrations
            {scope_filter}
            ORDER BY calibrated_at DESC, id DESC
            LIMIT 1
            """
        ),
        eng,
        params=params,
    )
    if latest_df.empty:
        return latest_df

    calibration_id = str(latest_df.iloc[0]["calibration_id"])
    return pd.read_sql(
        text(
            """
            SELECT calibration_id, calibrated_at, calibration_scope, run_tag_filter, job_id,
                   runtime_sample_count, runtime_unique_workload_count,
                   runtime_base_minutes, runtime_increment_minutes_per_extra_hour,
                   runtime_r2, runtime_mae_minutes, runtime_source,
                   power_kw, power_sample_count, power_source, notes
            FROM model_calibrations
            WHERE calibration_id = :calibration_id
            ORDER BY job_id
            """
        ),
        eng,
        params={"calibration_id": calibration_id},
    )


def apply_latest_calibration(calibration_scope: str | None = None) -> dict | None:
    df = latest_calibration_rows(calibration_scope=calibration_scope)
    if df.empty:
        profiles.clear_calibrated_models()
        return None

    runtime_models: dict[str, dict] = {}
    power_models: dict[str, dict] = {}
    for _, row in df.iterrows():
        job_id = str(row["job_id"])
        runtime_models[job_id] = {
            "base_minutes": float(row["runtime_base_minutes"]),
            "increment_minutes_per_extra_hour": float(row["runtime_increment_minutes_per_extra_hour"]),
            "sample_count": int(row["runtime_sample_count"]),
            "unique_workload_count": int(row["runtime_unique_workload_count"]),
            "source": str(row["runtime_source"]),
            "r2": None if pd.isna(row["runtime_r2"]) else float(row["runtime_r2"]),
            "mae_minutes": None if pd.isna(row["runtime_mae_minutes"]) else float(row["runtime_mae_minutes"]),
        }
        if str(row["power_source"]) != "default_assumption":
            power_models[job_id] = {
                "power_kw": float(row["power_kw"]),
                "sample_count": int(row["power_sample_count"]),
                "source": str(row["power_source"]),
            }

    profiles.set_calibrated_models(runtime_models=runtime_models, power_models=power_models)
    records = df.to_dict(orient="records")
    for row in records:
        row["calibrated_at"] = pd.to_datetime(row["calibrated_at"], utc=True).isoformat()
    return {
        "calibration_id": str(df.iloc[0]["calibration_id"]),
        "calibrated_at": pd.to_datetime(df["calibrated_at"].max(), utc=True).isoformat(),
        "calibration_scope": str(df.iloc[0]["calibration_scope"]),
        "run_tag_filter": None if pd.isna(df.iloc[0]["run_tag_filter"]) else str(df.iloc[0]["run_tag_filter"]).split(","),
        "calibration_scope_label": calibration_scope_label(
            str(df.iloc[0]["calibration_scope"]),
            None if pd.isna(df.iloc[0]["run_tag_filter"]) else str(df.iloc[0]["run_tag_filter"]).split(","),
        ),
        "records": records,
    }


def latest_calibration_payload(calibration_scope: str | None = None) -> dict | None:
    df = latest_calibration_rows(calibration_scope=calibration_scope)
    if df.empty:
        return None
    records = []
    for _, row in df.iterrows():
        record = row.to_dict()
        record["calibrated_at"] = pd.to_datetime(record["calibrated_at"], utc=True).isoformat()
        record["run_tag_filter"] = None if pd.isna(record["run_tag_filter"]) else str(record["run_tag_filter"]).split(",")
        for key in (
            "runtime_base_minutes",
            "runtime_increment_minutes_per_extra_hour",
            "runtime_r2",
            "runtime_mae_minutes",
            "power_kw",
        ):
            if pd.isna(record[key]):
                record[key] = None
            elif key not in {"runtime_sample_count", "runtime_unique_workload_count", "power_sample_count"}:
                record[key] = float(record[key])
        for key in ("runtime_sample_count", "runtime_unique_workload_count", "power_sample_count"):
            record[key] = int(record[key])
        records.append(record)
    return {
        "calibration_id": str(df.iloc[0]["calibration_id"]),
        "calibrated_at": pd.to_datetime(df["calibrated_at"].max(), utc=True).isoformat(),
        "calibration_scope": str(df.iloc[0]["calibration_scope"]),
        "run_tag_filter": None if pd.isna(df.iloc[0]["run_tag_filter"]) else str(df.iloc[0]["run_tag_filter"]).split(","),
        "calibration_scope_label": calibration_scope_label(
            str(df.iloc[0]["calibration_scope"]),
            None if pd.isna(df.iloc[0]["run_tag_filter"]) else str(df.iloc[0]["run_tag_filter"]).split(","),
        ),
        "jobs": records,
    }
