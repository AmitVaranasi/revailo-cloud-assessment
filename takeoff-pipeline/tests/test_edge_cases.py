"""Edge-case hardening tests from the final adversarial audit."""

import sqlite3
from unittest.mock import patch

import pytest

from takeoff.api import app, schemas
from takeoff.core.errors import NotFound, StorageBusy
from takeoff.core.models import Measurement, PageContext
from takeoff.scheduler import completion
from takeoff.services import limiter, metrics
from takeoff.storage import repo_jobs
from takeoff.storage.db import Database
from takeoff.workers import page_worker, render


def test_status_cache_does_not_leak_across_reused_database_memory_addresses():
    """Closing and freeing a Database must not let a newly allocated Database
    at the same memory address read stale entries from api.app._status_cache."""
    db1 = Database()
    with patch("takeoff.workers.page_worker.vision_client.analyze", return_value=Measurement(10.0)), patch(
        "takeoff.workers.page_worker.progress.publish"
    ):
        app.submit_job(db1, {"job_id": "gc-reuse", "total_pages": 1})
        app.wait(db1, "gc-reuse")
        assert app.get_job(db1, "gc-reuse")["status"] == "complete"
    db1.close()
    del db1

    db2 = Database()
    try:
        with pytest.raises(NotFound):
            app.get_job(db2, "gc-reuse")
    finally:
        db2.close()


def test_non_ascii_sheet_size_does_not_crash_fingerprint_or_render():
    """With strict_schema=false, non-ASCII sheet_size values must hash and
    render cleanly via UTF-8 rather than crashing with UnicodeEncodeError."""
    job = schemas.build_job("utf8-1", 3, scale=48, sheet_size="ARCH\u2013D")
    assert len(job.fingerprint) == 16
    page = render.render_page(job, 1)
    assert isinstance(page.data, bytes)


def test_default_page_context_with_none_gate_uses_shared_vision_gate(db):
    """PageContext.gate defaults to None; process_page / vision_client.analyze
    must fall back to limiter.vision_gate() instead of raising TypeError."""
    job = schemas.build_job("none-gate", 2)
    repo_jobs.create(db, job)
    ctx = PageContext(job=job, page_no=1, attempt=1, invocation_id="rid-none")
    with patch("takeoff.workers.page_worker.progress.publish"):
        m = page_worker.process_page(db, ctx)
    assert m.area_sqft > 0


def test_crashed_api_job_thread_marks_job_stuck_and_wait_surfaces_it(db):
    """If _run crashes unexpectedly inside submit_job's background thread,
    status must not stay 'running' forever and wait() must return it."""
    with patch("takeoff.api.app._run", side_effect=RuntimeError("orchestrator crash")):
        app.submit_job(db, {"job_id": "crash-1", "total_pages": 2})
        final = app.wait(db, "crash-1")
    assert final["status"] == "stuck"


def test_wait_for_settle_does_not_double_count_job_complete_metric(db):
    job = schemas.build_job("settle-twice", 1)
    repo_jobs.create(db, job)
    repo_jobs.increment_done(db, "settle-twice")

    r1 = completion.wait_for_settle(db, "settle-twice", timeout_s=0.2, poll_s=0.01)
    r2 = completion.wait_for_settle(db, "settle-twice", timeout_s=0.2, poll_s=0.01)
    assert r1["status"] == "complete"
    assert r2["status"] == "complete"
    assert metrics.counter("job.complete") == 1


def test_gate_extra_release_does_not_corrupt_in_use_counter():
    gate = limiter.local(2)
    with pytest.raises(ValueError):
        gate.release()
    assert gate._in_use == 0
    with gate:
        assert gate._in_use == 1
    assert gate._in_use == 0


def test_db_query_and_executemany_translate_operational_error_to_storage_busy(db):
    class _BrokenConn(object):
        def execute(self, *args, **kwargs):
            raise sqlite3.OperationalError("database is locked")

        def executemany(self, *args, **kwargs):
            raise sqlite3.OperationalError("database is locked")

    orig = db._conn
    db._conn = _BrokenConn()
    try:
        with pytest.raises(StorageBusy):
            db.query("SELECT 1")
        with pytest.raises(StorageBusy):
            db.executemany("INSERT INTO pages (job_id, page_no) VALUES (?, ?)", [("x", 1)])
    finally:
        db._conn = orig
