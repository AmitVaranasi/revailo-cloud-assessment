from ..core import clock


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
            (clock.stamp(), job_id),
        )
        (pages_done,) = cur.execute(
            "SELECT pages_done FROM jobs WHERE job_id = ?", (job_id,)
        ).fetchone()
        return pages_done


def mark_failed(db, job_id, page_no):
    """Atomically transition a page to failed and increment jobs.pages_failed once."""
    with db.tx() as cur:
        cur.execute(
            "UPDATE pages SET status = 'failed' "
            "WHERE job_id = ? AND page_no = ? AND status NOT IN ('done', 'failed')",
            (job_id, page_no),
        )
        if cur.rowcount == 1:
            cur.execute(
                "UPDATE jobs SET pages_failed = pages_failed + 1, updated_at = ? WHERE job_id = ?",
                (clock.stamp(), job_id),
            )
            return True
        return False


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
