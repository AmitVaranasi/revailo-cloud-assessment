"""Second-pass reproduction tests (round 2 of the investigation).

Each test fails against the code as committed after Part 1 (bf3e6a2) and
passes after the round-2 fixes.
"""

import logging
import random
import threading
import time
from unittest.mock import patch

import pytest

from takeoff.api import schemas
from takeoff.cache import memo
from takeoff.config import flags
from takeoff.core.errors import ProgressPublishError, ValidationError
from takeoff.scheduler import completion, legacy_runner
from takeoff.scheduler.orchestrator import run_job
from takeoff.services import limiter, metrics, vision
from takeoff.storage import repo_jobs
from takeoff.util import logging as takeoff_logging
from takeoff.workers import handler, render


def _original_label(page_no):
    """sheet_label exactly as shipped before any fix."""
    return "{}-{:02d}".format(chr(ord("A") + page_no // 100), page_no % 99)


# ---------------------------------------------------------------------------
# R1: the Part 1 sheet_label fix renumbered 402 pages that were never broken
# ---------------------------------------------------------------------------


def test_r1_sheet_label_fix_only_changes_broken_pages():
    """Only pages the original scheme numbered wrongly may change: pages
    where the sheet counter wrapped around inside a series (A-98, A-00 ...
    or C-99, C-00, C-01, C-02 where C-02 is a duplicate). Every page before
    the wrap must keep its historical label, so re-running an old job
    reproduces the old, correct per-page numbers."""
    labels = [render.sheet_label(p) for p in range(1, 501)]
    assert len(set(labels)) == 500
    assert not any(lbl.endswith("-00") for lbl in labels)
    assert render.sheet_label(150) == "B-51"  # the docstring's own example

    wrapped = set()
    best = {}
    for p in range(1, 501):
        letter, number = _original_label(p).split("-")
        number = int(number)
        if letter in best and number <= best[letter]:
            wrapped.add(p)
        best[letter] = max(best.get(letter, 0), number)

    changed = {p for p in range(1, 501) if labels[p - 1] != _original_label(p)}
    assert changed <= wrapped, "renumbered pages that were in sequence: {}".format(sorted(changed - wrapped))
    assert len(changed) == 15


# ---------------------------------------------------------------------------
# R2: non-integral numbers are silently truncated; infinity crashes with 500
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "payload",
    [
        {"total_pages": 120.9},
        {"total_pages": "120.9"},
        {"total_pages": 10, "scale": "48.7"},
        {"total_pages": True},
        {"total_pages": "inf"},
        {"total_pages": float("nan")},
    ],
)
def test_r2_non_integral_numbers_are_rejected(payload):
    with pytest.raises(ValidationError):
        schemas.parse_submit(payload)


def test_r2_integral_forms_are_still_accepted():
    assert schemas.parse_submit({"total_pages": 120.0}).total_pages == 120
    assert schemas.parse_submit({"total_pages": "120"}).total_pages == 120
    assert schemas.parse_submit({"total_pages": 3, "scale": "96"}).scale == 96


# ---------------------------------------------------------------------------
# R3: the deployed Lambda entry point crashes when the event carries no gate
# ---------------------------------------------------------------------------


def test_r3_lambda_handler_works_without_a_gate(db):
    job = schemas.build_job("r3-lambda", 3)
    repo_jobs.create(db, job)
    limiter.reset_registry()
    with patch("takeoff.workers.page_worker.progress.publish"):
        out = handler.lambda_handler({"job_id": "r3-lambda", "total_pages": 3, "page_no": 1}, None, db)
    assert out["page_no"] == 1
    assert out["area_sqft"] > 0


# ---------------------------------------------------------------------------
# R4: a retry after the result is already stored bills the vision service again
# ---------------------------------------------------------------------------


def test_r4_retry_after_store_does_not_call_vision_again(db):
    calls = {"n": 0}
    real = vision.analyze_page

    def counting(page_bytes):
        calls["n"] += 1
        return real(page_bytes)

    failures = {"n": 0}

    def flaky_publish(*args):
        if failures["n"] < 3:
            failures["n"] += 1
            raise ProgressPublishError("topic unavailable")

    random.seed(7)
    with patch("takeoff.services.vision.analyze_page", side_effect=counting), patch(
        "takeoff.workers.page_worker.progress.publish", side_effect=flaky_publish
    ), patch.object(flags, "MEASUREMENT_CACHE", False):
        row = run_job(db, "r4-bill", 1)

    assert row["status"] == "complete"
    assert row["pages_done"] == 1
    assert calls["n"] == 1


def test_r4_progress_reports_the_committed_count(db):
    """The progress event carries the job's real pages_done after this page
    is committed, not an estimate."""
    seen = []
    with patch(
        "takeoff.workers.page_worker.progress.publish",
        side_effect=lambda jid, page_no, done, total: seen.append((done, total)),
    ):
        run_job(db, "r4-progress", 12)
    assert sorted(d for d, _ in seen) == list(range(1, 13))


# ---------------------------------------------------------------------------
# R5: failed pages and stuck jobs are invisible to metrics and default logs
# ---------------------------------------------------------------------------


def test_r5_failed_pages_and_stuck_jobs_emit_metrics(db):
    row = run_job(db, "r5-fail", 100)  # page 97 is corrupt
    assert row["pages_failed"] == 1
    assert metrics.counter("page.failed") == 1
    assert metrics.counter("job.complete") == 1

    job = schemas.build_job("r5-stuck", 2)
    repo_jobs.create(db, job)
    completion.wait_for_settle(db, "r5-stuck", timeout_s=0.05, poll_s=0.01)
    assert metrics.counter("job.stuck") == 1


def test_r5_log_level_honours_the_documented_settings_key():
    assert takeoff_logging.resolve_level(environ={}, configured="INFO") == logging.INFO
    # The legacy env var still wins when set explicitly.
    assert takeoff_logging.resolve_level(environ={"TAKEOFF_LOG_LEVEL": "DEBUG"}, configured="INFO") == logging.DEBUG


# ---------------------------------------------------------------------------
# R6: the LEGACY_RUNNER rollback path reintroduces fixed defects 3 and 4
# ---------------------------------------------------------------------------


def test_r6_legacy_runner_settles_jobs_with_failed_pages(db):
    random.seed(42)
    started = time.monotonic()
    row = legacy_runner.start_and_wait(db, schemas.build_job("r6-legacy", 120))
    assert time.monotonic() - started < 5.0
    assert row["status"] == "complete"
    assert row["pages_done"] == 119
    assert row["pages_failed"] == 1


def test_r6_legacy_runner_respects_the_account_wide_vision_limit(db):
    random.seed(42)
    limiter.reset_registry()
    vision.SERVICE.reset_counters()
    cfg = [(12, "ARCH_A"), (24, "ARCH_B"), (48, "ARCH_C"), (96, "ARCH_D"), (192, "ARCH_E"), (48, "ARCH_D")]
    rows = {}

    def go(i, scale, sheet):
        rows[i] = legacy_runner.start_and_wait(db, schemas.build_job("r6-c%d" % i, 30, scale, sheet))

    threads = [threading.Thread(target=go, args=(i, s, z)) for i, (s, z) in enumerate(cfg)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert vision.SERVICE.throttled_count == 0
    assert all(r["status"] == "complete" for r in rows.values())
