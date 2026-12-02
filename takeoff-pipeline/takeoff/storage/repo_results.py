import sqlite3


def record(db, receipt, job_id, page_no, area_sqft, source="vision"):
    """Store a page result. Returns True if this call stored a new row,
    False if the receipt had already been recorded."""
    try:
        db.execute(
            "INSERT INTO results (receipt, job_id, page_no, area_sqft, source) "
            "VALUES (?, ?, ?, ?, ?)",
            (receipt, job_id, page_no, area_sqft, source),
        )
        return True
    except sqlite3.IntegrityError:
        return False


def record_and_count(db, receipt, job_id, page_no, area_sqft, source="vision"):
    """Store a page result and return (stored, committed_count) atomically
    under the database lock so progress events report the exact count."""
    with db.tx() as cur:
        try:
            cur.execute(
                "INSERT INTO results (receipt, job_id, page_no, area_sqft, source) "
                "VALUES (?, ?, ?, ?, ?)",
                (receipt, job_id, page_no, area_sqft, source),
            )
            stored = True
        except sqlite3.IntegrityError:
            stored = False
        (committed,) = cur.execute(
            "SELECT COUNT(*) FROM results WHERE job_id = ?", (job_id,)
        ).fetchone()
    return stored, committed


def rows(db, job_id):
    return db.query(
        "SELECT page_no, area_sqft FROM results WHERE job_id = ? ORDER BY page_no", (job_id,)
    )


def count(db, job_id):
    return db.query_one("SELECT COUNT(*) FROM results WHERE job_id = ?", (job_id,))[0]


def sum_area(db, job_id):
    return db.query_one(
        "SELECT COALESCE(SUM(area_sqft), 0) FROM results WHERE job_id = ?", (job_id,)
    )[0]


def get(db, job_id, page_no):
    """The committed measurement for one page, or None."""
    from ..core.models import Measurement

    row = db.query_one(
        "SELECT area_sqft, source FROM results WHERE job_id = ? AND page_no = ?", (job_id, page_no)
    )
    if row is None:
        return None
    return Measurement(area_sqft=float(row[0]), source=row[1])


def has_page(db, job_id, page_no):
    return (
        db.query_one(
            "SELECT 1 FROM results WHERE job_id = ? AND page_no = ?", (job_id, page_no)
        )
        is not None
    )
