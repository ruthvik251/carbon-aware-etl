import traceback
from datetime import datetime, timezone
from typing import Optional
from src.db.job_runs import log_run

def run_with_logging(
    job_id: str,
    fn,
    notes: str = "",
    run_tag: Optional[str] = None,
    workload_hours: Optional[int] = None,
):
    start = datetime.now(timezone.utc)
    try:
        result = fn()
        end = datetime.now(timezone.utc)
        log_run(
            job_id,
            "success",
            start,
            end,
            notes=notes,
            run_tag=run_tag,
            workload_hours=workload_hours,
            result_payload=result,
        )
        return result
    except Exception as e:
        end = datetime.now(timezone.utc)
        err = "".join(traceback.format_exception_only(type(e), e)).strip()
        log_run(
            job_id,
            "failed",
            start,
            end,
            notes=f"{notes} | error={err}",
            run_tag=run_tag,
            workload_hours=workload_hours,
        )
        raise
