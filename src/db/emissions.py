from sqlalchemy import text
from src.db.connection import get_engine

CREATE_SQL = """
CREATE TABLE IF NOT EXISTS job_emissions (
  id BIGSERIAL PRIMARY KEY,
  job_run_id BIGINT NOT NULL,
  job_id TEXT NOT NULL,
  started_at TIMESTAMPTZ NOT NULL,
  ended_at TIMESTAMPTZ NOT NULL,
  runtime_seconds INTEGER NOT NULL,
  avg_carbon_gco2_per_kwh NUMERIC NOT NULL,
  assumed_power_kw NUMERIC NOT NULL,
  energy_kwh NUMERIC NOT NULL,
  co2_g NUMERIC NOT NULL,
  method TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  UNIQUE(job_run_id)
);
"""

INSERT_SQL = """
INSERT INTO job_emissions
(job_run_id, job_id, started_at, ended_at, runtime_seconds,
 avg_carbon_gco2_per_kwh, assumed_power_kw, energy_kwh, co2_g, method)
VALUES
(:job_run_id, :job_id, :started_at, :ended_at, :runtime_seconds,
 :avg_ci, :power_kw, :energy_kwh, :co2_g, :method)
ON CONFLICT (job_run_id) DO NOTHING;
"""

def ensure_table():
    eng = get_engine()
    with eng.begin() as conn:
        conn.execute(text(CREATE_SQL))

def insert_emission(row: dict):
    ensure_table()
    eng = get_engine()
    with eng.begin() as conn:
        conn.execute(text(INSERT_SQL), row)
