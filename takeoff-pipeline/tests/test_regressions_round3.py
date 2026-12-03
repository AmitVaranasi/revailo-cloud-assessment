"""Third-pass reproduction tests (round 3 of the investigation).

Each test fails against commit 669d9b1 and passes after the round-3 fixes.
"""

import logging
import threading
import time
from unittest.mock import patch

import pytest

from takeoff.api import app, schemas
from takeoff.cache.ttl import TTLCache
from takeoff.core.models import Measurement
from takeoff.reporting import totals
from takeoff.scheduler import completion, dispatcher, legacy_runner
from takeoff.scheduler.orchestrator import run_job
from takeoff.services import limiter, metrics, vision
from takeoff.storage import repo_jobs, repo_results
from takeoff.workers import handler


# ---------------------------------------------------------------------------
# R3-1: Unexpected (non-TakeoffError) exception in a page must not hang job
# ---------------------------------------------------------------------------


def test_r3_1_unexpected_page_exception_is_logged_and_settles_job(db, caplog):
    """An unexpected error (e.g. ValueError) on one page must be logged via
    log.exception, counted in page.failed / pages_failed, and allow the job
    to settle immediately rather than hanging until completion_timeout_s."""
    real_render = handler.page_worker.render.render_page

    def exploding_render(job, page_no):
        if page_no == 3:
            raise ValueError("boom on page 3")
        return real_render(job, page_no)

    with caplog.at_level(logging.ERROR, logger="takeoff"), patch(
        "takeoff.workers.page_worker.render.render_page", side_effect=exploding_render
    ), patch("takeoff.workers.page_worker.progress.publish"):
        started = time.monotonic()
        row = run_job(db, "r3-boom", 5, scale=48, sheet_size="ARCH_D")
        elapsed = time.monotonic() - started

    assert elapsed < 3.0
    assert row["status"] == "complete"
    assert row["pages_done"] == 4
    assert row["pages_failed"] == 1
    assert metrics.counter("page.failed") == 1
    assert metrics.counter("job.stuck") == 0
    assert "boom on page 3" in caplog.text


def test_r3_1_legacy_runner_also_catches_unexpected_page_exception(db, caplog):
    real_render = handler.page_worker.render.render_page

    def exploding_render(job, page_no):
        if page_no == 2:
            raise ValueError("legacy boom")
        return real_render(job, page_no)

    with caplog.at_level(logging.ERROR, logger="takeoff"), patch(
        "takeoff.workers.page_worker.render.render_page", side_effect=exploding_render
    ), patch("takeoff.workers.page_worker.progress.publish"):
        started = time.monotonic()
        row = legacy_runner.start_and_wait(db, schemas.build_job("r3-leg-boom", 4))
        elapsed = time.monotonic() - started

    assert elapsed < 3.0
    assert row["status"] == "complete"
    assert row["pages_done"] == 3
    assert row["pages_failed"] == 1
    assert "legacy boom" in caplog.text


# ---------------------------------------------------------------------------
# R3-2: A job marked stuck transitions to complete once remaining pages finish
# ---------------------------------------------------------------------------


def test_r3_2_stuck_job_transitions_to_complete_when_remaining_pages_finish(db):
    """If completion_timeout_s expires while slow pages are still running,
    status becomes stuck; once all in-flight pages subsequently finish,
    status must advance to complete so totals stop mutating under 'stuck'."""
    job = schemas.build_job("r3-slow", 12)
    repo_jobs.create(db, job)

    def slow_analyze(page, gate):
        time.sleep(0.08)
        return Measurement(10.0)

    with patch("takeoff.workers.page_worker.vision_client.analyze", side_effect=slow_analyze), patch(
        "takeoff.workers.page_worker.progress.publish"
    ):
        runner = dispatcher.fan_out(db, job)
        # Force an early timeout while pages are still in flight.
        row_at_timeout = completion.wait_for_settle(db, "r3-slow", timeout_s=0.03, poll_s=0.01)
        assert row_at_timeout["status"] == "stuck"
        assert row_at_timeout["pages_done"] < 12

        # Wait for the background fan-out threads to finish all remaining pages.
        runner.join(timeout=5.0)

    final = repo_jobs.get(db, "r3-slow")
    assert final["pages_done"] == 12
    assert final["status"] == "complete"
    assert totals.job_total(db, "r3-slow") == pytest.approx(120.0)


# ---------------------------------------------------------------------------
# R3-3: TTLCache evicts expired entries and api.app._runs does not leak
# ---------------------------------------------------------------------------


def test_r3_3_ttl_cache_evicts_expired_entries_and_len_excludes_dead():
    now = [100.0]
    cache = TTLCache(ttl_s=1.0, clock=lambda: now[0])
    for i in range(1000):
        cache.put("k-{}".format(i), i)
    assert len(cache) == 1000

    now[0] += 2.0
    cache.put("fresh", "val")
    assert len(cache) == 1
    assert cache.get("fresh") == "val"


def test_r3_3_api_runs_registry_does_not_leak_finished_jobs(db):
    with patch("takeoff.workers.page_worker.vision_client.analyze", return_value=Measurement(5.0)), patch(
        "takeoff.workers.page_worker.progress.publish"
    ):
        for i in range(10):
            jid = "r3-run-{}".format(i)
            app.submit_job(db, {"job_id": jid, "total_pages": 2})
            final = app.wait(db, jid)
            assert final["status"] == "complete"
            # Calling wait a second time on a finished job still returns it.
            again = app.wait(db, jid)
            assert again["status"] == "complete"

    with app._runs_lock:
        leaked = [k for k in app._runs if k[0] == db._id]
    assert leaked == []


# ---------------------------------------------------------------------------
# R3-4: Concurrent deliveries of the same page bill vision only once
# ---------------------------------------------------------------------------


def test_r3_4_concurrent_deliveries_of_same_page_call_vision_once(db):
    """Two simultaneous handler.invoke calls for the exact same (job_id, page_no)
    must coalesce so the metered vision service is billed once and one result
    row is stored."""
    job = schemas.build_job("r3-conc", 5)
    repo_jobs.create(db, job)
    gate = limiter.local(4)
    barrier = threading.Barrier(2)
    calls = {"n": 0}
    calls_lock = threading.Lock()
    def slow_vision(page_bytes):
        with calls_lock:
            calls["n"] += 1
        time.sleep(0.05)
        return {"area_sqft": 42.5}

    results = []
    errors = []

    def invoke_once(attempt):
        try:
            barrier.wait(timeout=2.0)
            m = handler.invoke(db, job, 2, attempt=attempt, gate=gate)
            results.append(m.area_sqft)
        except Exception as exc:
            errors.append(exc)

    with patch("takeoff.services.vision.analyze_page", side_effect=slow_vision), patch(
        "takeoff.workers.page_worker.progress.publish"
    ):
        t1 = threading.Thread(target=invoke_once, args=(1,))
        t2 = threading.Thread(target=invoke_once, args=(2,))
        t1.start()
        t2.start()
        t1.join(timeout=5.0)
        t2.join(timeout=5.0)

    assert not errors
    assert len(results) == 2
    assert results[0] == pytest.approx(results[1])
    assert repo_results.count(db, "r3-conc") == 1
    assert repo_jobs.get(db, "r3-conc")["pages_done"] == 1
    assert calls["n"] == 1
    assert handler.page_worker._in_flight == {}


def test_r3_1_db_tx_translates_sqlite_operational_error_to_storage_busy(db):
    import sqlite3
    from takeoff.core.errors import StorageBusy

    with pytest.raises(StorageBusy):
        with db.tx() as cur:
            raise sqlite3.OperationalError("database is locked")
