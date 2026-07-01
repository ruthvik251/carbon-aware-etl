from src.etl.wiki_bronze import run_bronze
from src.etl.wiki_gold import run_gold
from src.etl.wiki_silver import run_silver
from src.orchestration.run_job import run_with_logging


def main(hours: int = 1):
    bronze_summary = run_with_logging(
        "bronze_ingest_hourly",
        lambda: run_bronze(hours=hours),
        notes=f"baseline run | workload_hours={hours}",
        run_tag="baseline_fixed",
        workload_hours=hours,
    )
    print("Bronze OK:", bronze_summary)

    silver_summary = run_with_logging(
        "silver_clean_hourly",
        lambda: run_silver(hours=hours),
        notes=f"baseline run | workload_hours={hours}",
        run_tag="baseline_fixed",
        workload_hours=hours,
    )
    print("Silver OK:", silver_summary)

    gold_summary = run_with_logging(
        "gold_daily_aggregate",
        lambda: run_gold(hours=hours),
        notes=f"baseline run | workload_hours={hours}",
        run_tag="baseline_fixed",
        workload_hours=hours,
    )
    print("Gold OK:", gold_summary)


if __name__ == "__main__":
    main()
