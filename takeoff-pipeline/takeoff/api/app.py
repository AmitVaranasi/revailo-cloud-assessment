"""Request handlers.

No web framework: the deployed service is API Gateway in front of a Lambda
whose handler calls these functions with the decoded body, and the local
tests call them the same way.
"""

import sqlite3
import threading

from ..cache.ttl import TTLCache
from ..config import flags, settings
from ..core.errors import NotFound
from ..reporting import totals
from ..scheduler import dispatcher, legacy_runner, orchestrator
from ..storage import repo_jobs
from ..util.logging import get_logger
from . import schemas, serializers

log = get_logger("api")

_status_cache = TTLCache(settings.cache.status_ttl_s)
_runs = {}
_runs_lock = threading.Lock()


def _cache_key(db, job_id):
    return (getattr(db, "_id", id(db)), job_id)


def _run(db, job):
    if flags.LEGACY_RUNNER:
        legacy_runner.start_and_wait(db, job, create=False)
        return
    dispatcher.fan_out(db, job)
    orchestrator.wait(db, job.job_id)


def submit_job(db, payload):
    """POST /jobs"""
    req = schemas.parse_submit(payload)
    job = schemas.build_job(req.job_id, req.total_pages, req.scale, req.sheet_size)
    if repo_jobs.exists(db, job.job_id):
        return serializers.job_row(repo_jobs.get(db, job.job_id))

    # Create the row synchronously so the caller can poll immediately.
    try:
        repo_jobs.create(db, job)
    except sqlite3.IntegrityError:
        return serializers.job_row(repo_jobs.get(db, job.job_id))
    key = _cache_key(db, job.job_id)
    _status_cache.invalidate(key)
    done = threading.Event()
    with _runs_lock:
        _runs[key] = done

    def target():
        try:
            _run(db, job)
        except Exception:  # pragma: no cover - surfaced via job status
            log.exception("job %s crashed", job.job_id)
            try:
                repo_jobs.set_status(db, job.job_id, "stuck")
            except Exception:
                pass
        finally:
            done.set()
            with _runs_lock:
                if _runs.get(key) is done:
                    del _runs[key]

    threading.Thread(target=target, name="job-" + job.job_id, daemon=True).start()
    return serializers.job_row(repo_jobs.get(db, job.job_id))


def get_job(db, job_id):
    """GET /jobs/{job_id}"""
    key = _cache_key(db, job_id)
    cached = _status_cache.get(key)
    if cached is not None:
        return cached
    row = repo_jobs.get(db, job_id)
    body = serializers.job_row(row)
    _status_cache.put(key, body)
    return body


def get_totals(db, job_id):
    """GET /jobs/{job_id}/totals"""
    row = repo_jobs.get(db, job_id)
    return serializers.totals_body(
        row, totals.job_total(db, job_id), totals.measured_pages(db, job_id)
    )


def wait(db, job_id, timeout_s=None):
    """Block until the job's run finishes. Test helper; the API itself never
    blocks."""
    key = _cache_key(db, job_id)
    with _runs_lock:
        done = _runs.get(key)
    if done is None:
        # The job may already have finished and cleaned up its Event.
        row = repo_jobs.get(db, job_id)
        if row["status"] == "running":
            raise NotFound(job_id)
        _status_cache.invalidate(key)
        return get_job(db, job_id)
    if timeout_s is None:
        timeout_s = float(settings.scheduler.completion_timeout_s) + 5.0
    done.wait(timeout_s)
    if done.is_set():
        with _runs_lock:
            if _runs.get(key) is done:
                del _runs[key]
    _status_cache.invalidate(key)
    return get_job(db, job_id)
