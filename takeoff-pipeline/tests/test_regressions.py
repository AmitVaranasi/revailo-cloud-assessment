"""Reproduction tests for all defects identified in the Part 1 investigation."""

import hashlib
import random
import threading
import time
from datetime import datetime, timezone
from unittest.mock import patch

import pytest

from takeoff.api import app, schemas, serializers
from takeoff.cache import memo
from takeoff.config import flags
from takeoff.core import clock, ids
from takeoff.core.errors import ProgressPublishError
from takeoff.core.models import Measurement
from takeoff.reporting import totals
from takeoff.scheduler import completion, dispatcher
from takeoff.scheduler.orchestrator import run_job
from takeoff.services import limiter, vision
from takeoff.storage import repo_jobs, repo_pages, repo_results
from takeoff.workers import handler, render


def _expected_area(page_bytes):
    """Mirror vision.py's deterministic measurement formula without side effects."""
    digest = hashlib.blake2b(page_bytes, digest_size=8).digest()
    cents = int.from_bytes(digest, "big") % 39001
    return 10.0 + cents / 100


def _expected_job_total(job):
    return sum(
        _expected_area(render.render_page(job, p).data)
        for p in range(1, job.total_pages + 1)
        if p % render.CORRUPT_EVERY != 0
    )


# ---------------------------------------------------------------------------
# Defect 1: Non-idempotent receipts cause double-counting on retries / replays
# ---------------------------------------------------------------------------


def test_defect1_retry_after_progress_failure_does_not_double_count(db):
    """When progress.publish fails transiently after storing a result, retrying
    the page with a new invocation_id must not insert a duplicate row or
    double-increment pages_done."""
    job_id = "d1-progress-retry"
    total_pages = 20
    fail_once = {3, 7, 12, 18}
    seen_failures = set()

    def flaky_publish(jid, page_no, pages_done, total):
        if page_no in fail_once and page_no not in seen_failures:
            seen_failures.add(page_no)
            raise ProgressPublishError("transient sns failure")

    with patch("takeoff.workers.page_worker.progress.publish", side_effect=flaky_publish):
        row = run_job(db, job_id, total_pages, scale=48, sheet_size="ARCH_D")

    job = schemas.build_job(job_id, total_pages, scale=48, sheet_size="ARCH_D")
    expected = _expected_job_total(job)

    assert ids.receipt(job_id, 3, "rid-1") == ids.receipt(job_id, 3, "rid-2")
    assert row["status"] == "complete"
    assert row["pages_done"] == total_pages
    assert row["pages_failed"] == 0
    assert totals.measured_pages(db, job_id) == total_pages
    assert totals.job_total(db, job_id) == pytest.approx(expected)


def test_defect1_duplicate_delivery_is_idempotent(db):
    """Two direct invocations for the same (job_id, page_no) with distinct
    invocation_ids (at-least-once delivery) must store one row and count once."""
    job = schemas.build_job("d1-dup", 5)
    repo_jobs.create(db, job)
    gate = limiter.local(2)

    with patch("takeoff.workers.page_worker.vision_client.analyze", return_value=Measurement(50.0)), patch(
        "takeoff.workers.page_worker.progress.publish"
    ):
        handler.invoke(db, job, 2, attempt=1, gate=gate)
        handler.invoke(db, job, 2, attempt=2, gate=gate)

    assert repo_results.count(db, "d1-dup") == 1
    assert totals.job_total(db, "d1-dup") == pytest.approx(50.0)
    assert repo_jobs.get(db, "d1-dup")["pages_done"] == 1


def test_defect1_progress_outage_does_not_mark_stored_page_failed(db):
    """If progress.publish fails on every retry after the result is already
    persisted, the page must not be double-accounted as both done and failed."""
    job = schemas.build_job("d1-sns-down", 1)
    repo_jobs.create(db, job)
    policy = dispatcher.retry.RetryPolicy(max_attempts=4, base_s=0.0, cap_s=0.0, jitter=False)

    with patch("takeoff.workers.page_worker.vision_client.analyze", return_value=Measurement(25.0)), patch(
        "takeoff.workers.page_worker.progress.publish", side_effect=ProgressPublishError("sns down")
    ):
        dispatcher.run_page(db, job, 1, limiter.local(1), policy)

    row = repo_jobs.get(db, "d1-sns-down")
    assert row["pages_done"] == 1
    assert row["pages_failed"] == 0
    assert repo_pages.get(db, "d1-sns-down", 1)["status"] == "done"
    assert repo_results.count(db, "d1-sns-down") == 1


# ---------------------------------------------------------------------------
# Defect 2: Set fingerprint omits drawing scale -> cross-scale memo poisoning
# ---------------------------------------------------------------------------


def test_defect2_memo_does_not_collide_across_drawing_scales(db):
    """Two sets with the same sheet_size and total_pages but different drawing
    scales must have distinct fingerprints and never share memo entries, while
    a true re-upload at the same scale still hits the memo."""
    j48 = schemas.build_job("d2-48", 30, scale=48, sheet_size="ARCH_D")
    j96 = schemas.build_job("d2-96", 30, scale=96, sheet_size="ARCH_D")
    assert j48.fingerprint != j96.fingerprint

    with patch("takeoff.workers.page_worker.progress.publish"):
        r48 = run_job(db, "d2-48", 30, scale=48, sheet_size="ARCH_D")
        stats_after_48 = memo.stats()
        r96 = run_job(db, "d2-96", 30, scale=96, sheet_size="ARCH_D")
        stats_after_96 = memo.stats()
        r96_reupload = run_job(db, "d2-96-re", 30, scale=96, sheet_size="ARCH_D")
        stats_after_reupload = memo.stats()

    exp48 = _expected_job_total(j48)
    exp96 = _expected_job_total(j96)

    assert r48["status"] == "complete"
    assert r96["status"] == "complete"
    assert r96_reupload["status"] == "complete"
    assert totals.job_total(db, "d2-48") == pytest.approx(exp48)
    assert totals.job_total(db, "d2-96") == pytest.approx(exp96)
    assert totals.job_total(db, "d2-96") != pytest.approx(exp48)
    # Different scale must miss the memo; re-upload of identical set must hit it.
    assert stats_after_96["hits"] - stats_after_48["hits"] == 0
    assert stats_after_reupload["hits"] - stats_after_96["hits"] == 30


# ---------------------------------------------------------------------------
# Defect 3: shared_gate misconfigured under [vision] instead of [flags]
# ---------------------------------------------------------------------------


def test_defect3_shared_gate_flag_enabled_and_prevents_concurrent_429s(db):
    """settings.toml must enable flags.SHARED_GATE so concurrent jobs share
    one vision concurrency gate and never exceed vision.MAX_CONCURRENT."""
    assert flags.SHARED_GATE is True

    limiter.reset_registry()
    ga = dispatcher.gate_for(schemas.build_job("d3-a", 10))
    gb = dispatcher.gate_for(schemas.build_job("d3-b", 10))
    assert ga is gb
    assert ga.capacity == vision.MAX_CONCURRENT

    random.seed(42)
    vision.SERVICE.reset_counters()
    configs = [
        ("d3-j0", 30, 12, "ARCH_A"),
        ("d3-j1", 30, 24, "ARCH_B"),
        ("d3-j2", 30, 48, "ARCH_C"),
        ("d3-j3", 30, 96, "ARCH_D"),
        ("d3-j4", 30, 192, "ARCH_E"),
        ("d3-j5", 31, 48, "ARCH_D"),
    ]
    rows = {}

    def _run(job_id, pages, scale, sheet):
        rows[job_id] = run_job(db, job_id, pages, scale=scale, sheet_size=sheet)

    threads = [threading.Thread(target=_run, args=cfg) for cfg in configs]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert vision.SERVICE.peak_in_flight <= vision.MAX_CONCURRENT
    assert vision.SERVICE.throttled_count == 0
    for job_id, pages, scale, sheet in configs:
        job = schemas.build_job(job_id, pages, scale=scale, sheet_size=sheet)
        assert rows[job_id]["status"] == "complete"
        assert rows[job_id]["pages_done"] == pages
        assert rows[job_id]["pages_failed"] == 0
        assert totals.job_total(db, job_id) == pytest.approx(_expected_job_total(job))


# ---------------------------------------------------------------------------
# Defect 4: Completion check ignores pages_failed -> >=97 page jobs hang/stuck
# ---------------------------------------------------------------------------


def test_defect4_is_settled_counts_failed_pages(db):
    """A job with failed pages settles as complete once pages_done + pages_failed
    equals total_pages, without waiting for completion_timeout_s."""
    assert completion.is_settled({"total_pages": 100, "pages_done": 99, "pages_failed": 1}) is True

    job = schemas.build_job("d4-unit", 100)
    repo_jobs.create(db, job)
    for _ in range(99):
        repo_jobs.increment_done(db, "d4-unit")
    repo_jobs.increment_failed(db, "d4-unit")

    row = completion.wait_for_settle(db, "d4-unit", timeout_s=0.3, poll_s=0.01)
    assert row["status"] == "complete"


def test_defect4_large_job_with_corrupt_page_completes_accurately(db):
    """End-to-end 120-page job (corrupt page 97, real vision + real progress
    events) completes quickly with exact totals and 119 measured pages."""
    random.seed(42)
    started = time.monotonic()
    row = run_job(db, "d4-120", 120, scale=48, sheet_size="ARCH_D")
    elapsed = time.monotonic() - started

    job = schemas.build_job("d4-120", 120, scale=48, sheet_size="ARCH_D")
    expected = _expected_job_total(job)

    assert elapsed < 5.0
    assert row["status"] == "complete"
    assert row["pages_done"] == 119
    assert row["pages_failed"] == 1
    assert totals.measured_pages(db, "d4-120") == 119
    assert totals.job_total(db, "d4-120") == pytest.approx(expected)


# ---------------------------------------------------------------------------
# Defect 5: sheet_label off-by-one modulo collides on large sets (>=199 pages)
# ---------------------------------------------------------------------------


def test_defect5_sheet_labels_unique_across_max_set():
    """Every valid page in a 500-page set must have a distinct sheet label and
    rendered bytes, with no '-00' sheet numbers."""
    job = schemas.build_job("d5-500", 500, scale=48, sheet_size="ARCH_D")
    pages = [
        render.render_page(job, p)
        for p in range(1, 501)
        if p % render.CORRUPT_EVERY != 0
    ]
    labels = [p.label for p in pages]
    payloads = [p.data for p in pages]

    assert not any(lbl.endswith("-00") for lbl in labels)
    assert len(labels) == len(set(labels))
    assert len(payloads) == len(set(payloads))
    assert render.render_page(job, 100).label != render.render_page(job, 199).label


# ---------------------------------------------------------------------------
# Defect 6: API timestamps label America/Chicago wall-clock time as UTC ('Z')
# ---------------------------------------------------------------------------


def test_defect6_api_timestamps_are_actual_utc(db):
    """created_at / updated_at returned by the API with a 'Z' suffix must match
    actual UTC time, not naive deployment-region local time."""
    before = datetime.now(timezone.utc)
    with patch("takeoff.workers.page_worker.vision_client.analyze", return_value=Measurement(10.0)), patch(
        "takeoff.workers.page_worker.progress.publish"
    ):
        body = app.submit_job(db, {"job_id": "d6-utc", "total_pages": 2})
        final = app.wait(db, "d6-utc")
    after = datetime.now(timezone.utc)

    for field in ("created_at", "updated_at"):
        raw = final[field]
        assert raw.endswith("Z")
        parsed = datetime.fromisoformat(raw[:-1]).replace(tzinfo=timezone.utc)
        assert (before.timestamp() - 2.0) <= parsed.timestamp() <= (after.timestamp() + 2.0), (
            f"{field}={raw} is off from UTC by {parsed.timestamp() - before.timestamp():.1f}s"
        )

    # Legacy naive regional timestamps stored before the fix also convert to UTC.
    legacy_local = datetime(2026, 1, 15, 12, 0, 0)  # noon CST == 18:00 UTC
    assert serializers.iso_utc(legacy_local.isoformat(timespec="seconds")) == "2026-01-15T18:00:00Z"
    assert clock.REGION_TZ is not None
