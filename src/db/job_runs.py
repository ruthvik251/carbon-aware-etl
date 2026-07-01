import json
from datetime import datetime
from typing import Optional

from sqlalchemy import text

from src.db.connection import get_engine


CREATE_SQL = """
CREATE TABLE IF NOT EXISTS job_runs (
  id BIGSERIAL PRIMARY KEY,
  job_id TEXT NOT NULL,
  status TEXT NOT NULL,
  run_tag TEXT,
  started_at TIMESTAMPTZ NOT NULL,
  ended_at TIMESTAMPTZ,
  runtime_seconds INTEGER,
  workload_hours INTEGER,
  notes TEXT,
  result_json TEXT
);
"""

INSERT_SQL = """
INSERT INTO job_runs (job_id, status, run_tag, started_at, ended_at, runtime_seconds, workload_hours, notes, result_json)
VALUES (:job_id, :status, :run_tag, :started_at, :ended_at, :runtime_seconds, :workload_hours, :notes, :result_json);
"""


def ensure_table():
    eng = get_engine()
    with eng.begin() as conn:
        conn.execute(text(CREATE_SQL))
        conn.execute(text("ALTER TABLE job_runs ADD COLUMN IF NOT EXISTS workload_hours INTEGER;"))
        conn.execute(text("ALTER TABLE job_runs ADD COLUMN IF NOT EXISTS result_json TEXT;"))


def log_run(
    job_id: str,
    status: str,
    started_at: datetime,
    ended_at: Optional[datetime],
    notes: str = "",
    run_tag: Optional[str] = None,
    workload_hours: Optional[int] = None,
    result_payload: Optional[object] = None,
):
    ensure_table()
    runtime = None
    if ended_at is not None:
        runtime = int((ended_at - started_at).total_seconds())
        if runtime < 1:
            runtime = 1

    result_json = None if result_payload is None else json.dumps(result_payload, default=str)

    eng = get_engine()
    with eng.begin() as conn:
        conn.execute(
            text(INSERT_SQL),
            {
                "job_id": job_id,
                "status": status,
                "run_tag": run_tag,
                "started_at": started_at,
                "ended_at": ended_at,
                "runtime_seconds": runtime,
                "workload_hours": workload_hours,
                "notes": notes,
                "result_json": result_json,
            },
        )
