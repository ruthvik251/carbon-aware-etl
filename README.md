# Carbon-Aware ETL Scheduling System

[![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-blue.svg)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.100%2B-009688.svg)](https://fastapi.tiangolo.com/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-336791.svg)](https://www.postgresql.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

A data engineering system that schedules ETL jobs around **low-carbon electricity windows** instead of fixed clock times. It pulls 48-hour carbon intensity forecasts from the [GB Carbon Intensity API](https://carbonintensity.org.uk/), plans a Bronze → Silver → Gold Wikimedia pageviews pipeline into the cheapest available slot, runs the pipeline, estimates CO₂ emissions, and compares the carbon-aware schedule against a naive deadline-based baseline — all from a browser-based control plane.

---

## Why Carbon-Aware Scheduling?

Traditional ETL jobs run at fixed times, ignoring the fact that grid carbon intensity fluctuates significantly across the day. A job running at 03:00 may emit 40% less CO₂ than the same job at 18:00. This system demonstrates that a forecast-driven scheduler can reliably find those cleaner windows while preserving pipeline correctness and meeting deadlines.

> **Research question:** *Can forecast-driven, carbon-aware scheduling reduce estimated ETL emissions compared with a naive deadline-based execution policy, while preserving pipeline correctness and operability?*

---

## Architecture

```
GB Carbon Intensity API
        │
        ▼
┌───────────────────┐       ┌──────────────────────────────────┐
│  Carbon Forecast  │──────▶│          Scheduler               │
│  (48-hour slots)  │       │  earliest_feasible               │
└───────────────────┘       │  latest_feasible                 │
                            │  carbon_min_ci                   │
                            │  robust_carbon_min               │
                            └────────────┬─────────────────────┘
                                         │  execution_plan
                                         ▼
                            ┌──────────────────────────────────┐
                            │          ETL Pipeline            │
                            │  Bronze  →  Silver  →  Gold      │
                            │  (Wikimedia hourly pageviews)    │
                            └────────────┬─────────────────────┘
                                         │
                            ┌────────────▼─────────────────────┐
                            │       Observability (Postgres)    │
                            │  job_runs  │  job_emissions       │
                            │  evaluation_results              │
                            └──────────────────────────────────┘
                                         │
                            ┌────────────▼─────────────────────┐
                            │   Control Plane (FastAPI + UI)   │
                            │   Dashboard │ Data Explorer      │
                            └──────────────────────────────────┘
```

### Storage Layers

| Layer  | Format  | Location |
|--------|---------|----------|
| Bronze | `.gz` raw files | `data/bronze/wiki_pageviews/` |
| Silver | Parquet, partitioned by date/hour | `data/silver/wiki_pageviews/` |
| Gold   | Parquet aggregates | `data/gold/wiki_pageviews_daily/` |

### Observability Tables (Postgres)

| Table | Description |
|-------|-------------|
| `carbon_forecast` | 48-hour forecast slots from the API |
| `execution_plan` | Planned start/end times per job and policy |
| `experiment_results` | Policy comparison outputs |
| `job_runs` | Execution history with runtimes |
| `job_emissions` | Estimated energy and CO₂ per run |
| `evaluation_results` | Planned vs baseline comparisons |

---

## Tech Stack

- **Backend:** Python 3.10+, FastAPI, SQLAlchemy, Pandas, PyArrow
- **Frontend:** Vanilla HTML/CSS/JS, Chart.js
- **Database:** PostgreSQL 16
- **Data source:** [GB Carbon Intensity API](https://carbonintensity.org.uk/) + Wikimedia pageview dumps
- **Infrastructure:** Docker Compose (Postgres + pgAdmin)

---

## Repository Structure

```
carbon-aware-etl/
├── api/
│   └── main.py                  # FastAPI app — all endpoints
├── config/
│   └── jobs.yaml                # Job definitions and scheduling config
├── docker/
│   └── docker-compose.yml       # Postgres + pgAdmin stack
├── src/
│   ├── carbon/
│   │   ├── emissions_calc.py    # CO₂ estimation from runtime × CI
│   │   ├── fetch_forecast.py    # Pull forecasts from Carbon Intensity API
│   │   ├── forecast_admin.py    # Forecast management utilities
│   │   ├── metrics.py           # Carbon metric helpers
│   │   └── store.py             # Forecast persistence
│   ├── db/
│   │   ├── connection.py        # SQLAlchemy engine factory
│   │   ├── emissions.py         # Emissions table queries
│   │   ├── execution_plan.py    # Plan table queries
│   │   └── job_runs.py          # Run logging
│   ├── etl/
│   │   ├── wiki_bronze.py       # Download Wikimedia .gz files
│   │   ├── wiki_silver.py       # Parse → partitioned Parquet
│   │   ├── wiki_gold.py         # Aggregate → top-pages Parquet
│   │   └── verify.py            # Dependency checks
│   ├── orchestration/
│   │   ├── run_job.py           # Single-job runner with logging
│   │   ├── run_pipeline_once.py # Full Bronze→Silver→Gold run
│   │   ├── run_carbon_aware_once.py
│   │   └── run_baseline_once.py
│   ├── reports/
│   │   ├── evaluation.py        # Planned vs baseline evaluation
│   │   ├── evaluation_core.py   # Core evaluation logic
│   │   ├── experiments.py       # Multi-policy experiment runner
│   │   ├── backtesting.py       # Historical backtesting
│   │   ├── model_comparison.py  # Scheduler model comparisons
│   │   └── realized.py          # Realized emissions analysis
│   └── scheduler/
│       ├── plan.py              # Core planning algorithm
│       ├── policies.py          # Scheduling policies
│       ├── calibration.py       # Runtime calibration
│       ├── profiles.py          # Job power/runtime profiles
│       └── get_plan.py          # Plan retrieval
├── tests/
│   ├── test_carbon_metrics.py
│   ├── test_evaluation_core.py
│   ├── test_experiment_serialization.py
│   ├── test_gold_workload.py
│   ├── test_historical_backtesting.py
│   ├── test_model_comparison.py
│   ├── test_realized_batches.py
│   ├── test_runtime_calibration.py
│   ├── test_scheduler_policies.py
│   └── test_silver_validation.py
├── web/
│   ├── static/
│   │   ├── app.js               # Dashboard JS
│   │   ├── data_explorer.js     # Data Explorer JS
│   │   ├── results.js           # Results page JS
│   │   └── styles.css
│   └── templates/
│       ├── index.html           # Main dashboard
│       ├── data_explorer.html   # Bronze/Silver/Gold viewer
│       └── results.html         # Evaluation results
├── cae_db.sql                   # Sample Postgres dump (schema + demo data)
├── .env.example                 # Environment variable template
├── requirements.txt
└── README.md
```

---

## Quick Start

### Prerequisites

- Python 3.10+
- Docker Desktop
- Git

### 1. Clone and set up

```bash
git clone https://github.com/YOUR_USERNAME/carbon-aware-etl.git
cd carbon-aware-etl
```

### 2. Start Postgres + pgAdmin

```powershell
docker compose -f docker\docker-compose.yml up -d
```

- **Postgres** → `localhost:5432`
- **pgAdmin** → `localhost:5050` (login: `admin@local.dev` / `admin`)

### 3. Create a virtual environment

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install --upgrade pip
pip install -r requirements.txt
```

### 4. Configure environment variables

```powershell
copy .env.example .env
```

The defaults match the Docker Compose setup, so no edits are needed for local development.

### 5. (Optional) Load sample data

```powershell
psql -h localhost -U cae_user -d cae_db -f cae_db.sql
```

This seeds the database with a demo run including forecast data, execution plans, and evaluation results.

### 6. Start the API

```powershell
uvicorn api.main:app --reload
```

Open:

- **Dashboard:** http://127.0.0.1:8000/
- **Data Explorer:** http://127.0.0.1:8000/data-explorer
- **Results:** http://127.0.0.1:8000/results
- **API docs:** http://127.0.0.1:8000/docs

---

## Demo Flow

The cleanest demo path, from a fresh database:

1. Click **Reset Execution DB** and **Reset Data Folders**
2. Click **Refresh Forecast** — pulls the latest 48-hour carbon intensity data
3. Set a planning window (e.g. `00:00 → 09:00 UTC`) and click **Create Plan**
4. Click **Compare Policies** to see `earliest_feasible`, `latest_feasible`, `carbon_min_ci`, and `robust_carbon_min` side by side
5. Click **Run Full Chain** — executes Bronze → Silver → Gold
6. Click **Recompute Emissions** — estimates CO₂ for each job run
7. Click **Run Evaluation** — compares the planned schedule against the naive baseline
8. Open **Data Explorer** to inspect Bronze, Silver, and Gold outputs

---

## Scheduling Policies

| Policy | Description |
|--------|-------------|
| `carbon_min_ci` | Picks the chain start that minimises total estimated CO₂ within the window |
| `earliest_feasible` | Starts as early as possible inside the window |
| `latest_feasible` | Starts as late as possible inside the window |
| `robust_carbon_min` | Like `carbon_min_ci` but with padded runtimes for uncertainty |

The CO₂ score for a job is:

```
CO₂ (g) = power_kW × runtime_hours × avg_CI(gCO₂/kWh)
```

Policy comparison lets you report regret (difference from the optimal feasible policy), deadline slack, and freshness delay — the key metrics for a quantitative evaluation.

---

## API Reference

<details>
<summary>Forecast</summary>

| Method | Endpoint | Description |
|--------|----------|-------------|
| `POST` | `/api/forecast/refresh` | Pull latest 48-hour forecast from Carbon Intensity API |
| `GET`  | `/api/forecast` | List all stored forecast slots |
| `GET`  | `/api/forecast/current` | Get the current carbon intensity slot |

</details>

<details>
<summary>Planning</summary>

| Method | Endpoint | Description |
|--------|----------|-------------|
| `POST` | `/api/plan/create_default` | Plan using the default 24-hour window |
| `POST` | `/api/plan/create_custom` | Plan with a user-defined window and policy |
| `GET`  | `/api/plan/recent` | List recently created plans |

</details>

<details>
<summary>Experiments</summary>

| Method | Endpoint | Description |
|--------|----------|-------------|
| `POST` | `/api/experiments/run` | Run all policies over the same window |
| `GET`  | `/api/experiments/latest` | Get the most recent policy comparison |

</details>

<details>
<summary>ETL Execution</summary>

| Method | Endpoint | Description |
|--------|----------|-------------|
| `POST` | `/api/etl/run?job=bronze` | Run only the Bronze stage |
| `POST` | `/api/etl/run?job=silver` | Run only the Silver stage |
| `POST` | `/api/etl/run?job=gold` | Run only the Gold stage |
| `POST` | `/api/etl/run?job=pipeline` | Run the full Bronze → Silver → Gold chain |
| `POST` | `/api/etl/run_planned` | Replay the latest stored execution plan |
| `POST` | `/api/etl/run_selected` | Run jobs selected in the dashboard |

</details>

<details>
<summary>Observability & Evaluation</summary>

| Method | Endpoint | Description |
|--------|----------|-------------|
| `GET`  | `/api/runs` | List all job runs |
| `POST` | `/api/emissions/recompute` | Recalculate CO₂ estimates for all runs |
| `GET`  | `/api/emissions` | List emissions per run |
| `POST` | `/api/evaluation/run` | Compare planned vs baseline schedule |
| `GET`  | `/api/evaluation/latest` | Get the most recent evaluation result |

</details>

<details>
<summary>Admin</summary>

| Method | Endpoint | Description |
|--------|----------|-------------|
| `POST` | `/api/admin/reset_execution_db` | Drop and recreate all observability tables |
| `POST` | `/api/admin/reset_data_folders` | Delete Bronze/Silver/Gold data directories |
| `GET`  | `/api/data/bronze/sample` | Sample Bronze file listing |
| `GET`  | `/api/data/silver/sample` | Sample Silver parquet rows |
| `GET`  | `/api/data/gold/sample` | Sample Gold parquet rows |

</details>

---

## Running Tests

```powershell
python -m pytest tests/ -v
```

---

## Known Limitations

- ETL execution is synchronous (long jobs block the API)
- Power and runtime assumptions are modelled, not hardware-measured
- Dependency validation uses file presence, not artifact hashes
- Docker Compose starts the database stack only; the API runs directly on the host
- Test suite is unit-focused; end-to-end API/DB integration tests are a next step

---

## License

[MIT](LICENSE)
