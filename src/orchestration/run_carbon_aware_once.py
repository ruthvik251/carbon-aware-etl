from datetime import datetime, timezone

from src.etl.wiki_gold import run_gold
from src.orchestration.run_job import run_with_logging
from src.scheduler.get_plan import get_latest_plan


def main():
    plan = get_latest_plan("gold_daily_aggregate")
    planned_start = plan["planned_start"]
    ci = plan["slot_forecast_gco2_per_kwh"]
    workload_hours = int(plan.get("workload_hours") or 1)

    now = datetime.now(timezone.utc)
    print("Now:", now.isoformat())
    print("Planned start:", planned_start.isoformat(), "CI:", ci, "workload_hours:", workload_hours)

    gold_summary = run_with_logging(
        "gold_daily_aggregate",
        lambda: run_gold(hours=workload_hours),
        notes=(
            f"carbon-aware run | planned_start={planned_start.isoformat()} | "
            f"planned_ci={ci} | workload_hours={workload_hours}"
        ),
        run_tag="carbon_aware",
        workload_hours=workload_hours,
    )
    print("Gold OK:", gold_summary)


if __name__ == "__main__":
    main()
