"""Completion.

The job row is the source of truth for the dashboard. A job settles when
its counters say every page is accounted for; if that does not happen
within the completion timeout the job is marked stuck for the on-call to
look at.
"""

import time

from ..core import clock
from ..core.errors import StorageBusy
from ..services import metrics
from ..storage import repo_jobs
from ..util.logging import get_logger

log = get_logger("completion")


def is_settled(row):
    return (row["pages_done"] + row["pages_failed"]) >= row["total_pages"]


def _mark_complete_once(db, job_id):
    """Transition job to complete if not already complete. Returns True if
    this call performed the transition."""
    now = clock.stamp()
    with db.tx() as cur:
        cur.execute(
            "UPDATE jobs SET status = 'complete', updated_at = ? "
            "WHERE job_id = ? AND status != 'complete'",
            (now, job_id),
        )
        return cur.rowcount == 1


def wait_for_settle(db, job_id, timeout_s, poll_s):
    deadline = time.monotonic() + float(timeout_s)
    while time.monotonic() < deadline:
        try:
            row = repo_jobs.get(db, job_id)
            if is_settled(row):
                if _mark_complete_once(db, job_id):
                    metrics.incr("job.complete")
                return repo_jobs.get(db, job_id)
        except StorageBusy as exc:
            log.debug("storage busy while polling job %s: %s", job_id, exc)
        time.sleep(float(poll_s))
    # Final atomic check at the deadline so a job that settled right as the
    # timeout expired is marked complete rather than overwritten to stuck.
    now = clock.stamp()
    settled_at_deadline = False
    transitioned_complete = False
    with db.tx() as cur:
        row_vals = cur.execute(
            "SELECT total_pages, pages_done, pages_failed, status FROM jobs WHERE job_id = ?",
            (job_id,),
        ).fetchone()
        if row_vals is not None and (row_vals[1] + row_vals[2]) >= row_vals[0]:
            settled_at_deadline = True
            if row_vals[3] != "complete":
                cur.execute(
                    "UPDATE jobs SET status = 'complete', updated_at = ? WHERE job_id = ?",
                    (now, job_id),
                )
                transitioned_complete = True
        else:
            cur.execute(
                "UPDATE jobs SET status = 'stuck', updated_at = ? WHERE job_id = ?",
                (now, job_id),
            )
    if settled_at_deadline:
        if transitioned_complete:
            metrics.incr("job.complete")
        return repo_jobs.get(db, job_id)
    metrics.incr("job.stuck")
    row = repo_jobs.get(db, job_id)
    log.warning(
        "job %s stuck after %ss: done=%s failed=%s total=%s",
        job_id, timeout_s, row["pages_done"], row["pages_failed"], row["total_pages"],
    )
    return row
