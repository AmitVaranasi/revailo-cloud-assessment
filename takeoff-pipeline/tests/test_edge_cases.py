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
            raise sqlite3.OperationalError("database is busy")

    orig = db._conn
    db._conn = _BrokenConn()
    try:
        with pytest.raises(StorageBusy):
            db.query("SELECT 1")
        with pytest.raises(StorageBusy):
            db.executemany("INSERT INTO pages (job_id, page_no) VALUES (?, ?)", [("x", 1)])
    finally:
        db._conn = orig


def test_db_does_not_mask_sql_syntax_or_schema_bugs_as_storage_busy(db):
    """Non-lock OperationalErrors (such as 'no such column') must propagate
    as sqlite3.OperationalError rather than being retried as StorageBusy."""
    with pytest.raises(sqlite3.OperationalError):
        db.query("SELECT no_such_col FROM jobs")
    with pytest.raises(sqlite3.OperationalError):
        db.execute("SELECT no_such_col FROM jobs")
    with pytest.raises(sqlite3.OperationalError):
        with db.tx() as cur:
            cur.execute("SELECT no_such_col FROM jobs")


def test_wait_for_settle_survives_transient_storage_busy_during_polling(db):
    """A transient StorageBusy during polling must not crash wait_for_settle
    or leave the job permanently stuck in 'running'."""
    job = schemas.build_job("poll-busy", 1)
    repo_jobs.create(db, job)
    real_get = repo_jobs.get
    calls = {"n": 0}

    def flaky_get(database, job_id):
        calls["n"] += 1
        if calls["n"] == 2:
            raise StorageBusy("database is locked")
        if calls["n"] == 3:
            repo_jobs.increment_done(database, job_id)
        return real_get(database, job_id)

    with patch("takeoff.scheduler.completion.repo_jobs.get", side_effect=flaky_get):
        row = completion.wait_for_settle(db, "poll-busy", timeout_s=0.5, poll_s=0.01)

    assert row["status"] == "complete"
    assert calls["n"] >= 3


def test_settle_after_retries_handles_storage_busy_and_unexpected_errors(db, caplog):
    """settle_after_retries must retry transient StorageBusy so the page still
    reaches failed, and log rather than silently swallow unexpected exceptions."""
    import logging
    from takeoff.core.errors import RenderError
    from takeoff.scheduler import dispatcher
    from takeoff.storage import repo_pages

    job = schemas.build_job("settle-busy", 2)
    repo_jobs.create(db, job)
    real_mark_failed = repo_pages.mark_failed
    attempts = {"n": 0}

    def flaky_mark_failed(database, job_id, page_no):
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise StorageBusy("database is locked")
        return real_mark_failed(database, job_id, page_no)

    with patch("takeoff.scheduler.dispatcher.repo_pages.mark_failed", side_effect=flaky_mark_failed):
        dispatcher.settle_after_retries(db, job, 1, RenderError("corrupt"))

    assert attempts["n"] == 2
    assert repo_jobs.get(db, "settle-busy")["pages_failed"] == 1
    assert metrics.counter("page.failed") == 1

    with caplog.at_level(logging.ERROR, logger="takeoff"), patch(
        "takeoff.scheduler.dispatcher.repo_pages.mark_failed", side_effect=RuntimeError("db explode")
    ):
        assert dispatcher.settle_after_retries(db, job, 2, RenderError("corrupt")) is False
    assert "db explode" in caplog.text


def test_stuck_recovery_emits_job_recovered_without_double_counting_job_complete(db):
    """A job that times out (job.stuck=1) and later finishes all remaining pages
    must emit job.recovered=1 instead of double-counting into job.complete."""
    from takeoff.storage import repo_pages

    job = schemas.build_job("recover-metric", 2)
    repo_jobs.create(db, job)
    repo_pages.mark_done(db, "recover-metric", 1)

    row = completion.wait_for_settle(db, "recover-metric", timeout_s=0.02, poll_s=0.01)
    assert row["status"] == "stuck"
    assert metrics.counter("job.stuck") == 1
    assert metrics.counter("job.complete") == 0
    assert metrics.counter("job.recovered") == 0

    repo_pages.mark_done(db, "recover-metric", 2)
    final = repo_jobs.get(db, "recover-metric")
    assert final["status"] == "complete"
    assert metrics.counter("job.stuck") == 1
    assert metrics.counter("job.complete") == 0
    assert metrics.counter("job.recovered") == 1
