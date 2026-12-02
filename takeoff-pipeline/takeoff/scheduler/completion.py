"""Completion.

The job row is the source of truth for the dashboard. A job settles when
its counters say every page is accounted for; if that does not happen
within the completion timeout the job is marked stuck for the on-call to
look at.
"""

import time

from ..services import metrics
from ..storage import repo_jobs
from ..util.logging import get_logger

log = get_logger("completion")


def is_settled(row):
    return (row["pages_done"] + row["pages_failed"]) >= row["total_pages"]


def wait_for_settle(db, job_id, timeout_s, poll_s):
    deadline = time.monotonic() + float(timeout_s)
    while time.monotonic() < deadline:
        row = repo_jobs.get(db, job_id)
        if is_settled(row):
            repo_jobs.set_status(db, job_id, "complete")
            metrics.incr("job.complete")
            return repo_jobs.get(db, job_id)
        time.sleep(float(poll_s))
    repo_jobs.set_status(db, job_id, "stuck")
    metrics.incr("job.stuck")
    row = repo_jobs.get(db, job_id)
    log.warning(
        "job %s stuck after %ss: done=%s failed=%s total=%s",
        job_id, timeout_s, row["pages_done"], row["pages_failed"], row["total_pages"],
    )
    return row
