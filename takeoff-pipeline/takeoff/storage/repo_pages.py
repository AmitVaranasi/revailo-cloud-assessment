from ..core import clock
from ..services import metrics
from ..util.logging import get_logger

log = get_logger("pages")


def _recover_stuck_if_settled(cur, job_id, now):
    """If the completion timeout already marked this job stuck while workers
    were still in flight, promote it to complete once all pages settle."""
    cur.execute(
        "UPDATE jobs SET status = 'complete', updated_at = ? "
        "WHERE job_id = ? AND status = 'stuck' "
        "AND (pages_done + pages_failed) >= total_pages",
        (now, job_id),
    )
    return cur.rowcount == 1


def bump_attempts(db, job_id, page_no):
    db.execute(
        "UPDATE pages SET attempts = attempts + 1 WHERE job_id = ? AND page_no = ?",
        (job_id, page_no),
    )


def set_status(db, job_id, page_no, status):
    db.execute(
        "UPDATE pages SET status = ? WHERE job_id = ? AND page_no = ?",
        (status, job_id, page_no),
    )


def mark_done(db, job_id, page_no):
    """Atomically transition a page to done and increment jobs.pages_done once.

    Returns the job's pages_done after this transition, or None if the page
    was already in a terminal state (no counter change)."""
    now = clock.stamp()
    recovered = False
    with db.tx() as cur:
        cur.execute(
            "UPDATE pages SET status = 'done' "
            "WHERE job_id = ? AND page_no = ? AND status NOT IN ('done', 'failed')",
            (job_id, page_no),
        )
        if cur.rowcount != 1:
            return None
        cur.execute(
            "UPDATE jobs SET pages_done = pages_done + 1, updated_at = ? WHERE job_id = ?",
            (now, job_id),
        )
        recovered = _recover_stuck_if_settled(cur, job_id, now)
        (pages_done,) = cur.execute(
            "SELECT pages_done FROM jobs WHERE job_id = ?", (job_id,)
        ).fetchone()
    if recovered:
        metrics.incr("job.recovered")
        log.info("stuck job %s settled to complete", job_id)
    return pages_done


def mark_failed(db, job_id, page_no):
    """Atomically transition a page to failed and increment jobs.pages_failed once."""
    now = clock.stamp()
    recovered = False
    with db.tx() as cur:
        cur.execute(
            "UPDATE pages SET status = 'failed' "
            "WHERE job_id = ? AND page_no = ? AND status NOT IN ('done', 'failed')",
            (job_id, page_no),
        )
        if cur.rowcount != 1:
            return False
        cur.execute(
            "UPDATE jobs SET pages_failed = pages_failed + 1, updated_at = ? WHERE job_id = ?",
            (now, job_id),
        )
        recovered = _recover_stuck_if_settled(cur, job_id, now)
    if recovered:
        metrics.incr("job.recovered")
        log.info("stuck job %s settled to complete", job_id)
    return True


def get(db, job_id, page_no):
    row = db.query_one(
        "SELECT page_no, status, attempts FROM pages WHERE job_id = ? AND page_no = ?",
        (job_id, page_no),
    )
    if row is None:
        return None
    return {"page_no": row[0], "status": row[1], "attempts": row[2]}


def count_by_status(db, job_id):
    rows = db.query(
        "SELECT status, COUNT(*) FROM pages WHERE job_id = ? GROUP BY status", (job_id,)
    )
    return {status: n for status, n in rows}
