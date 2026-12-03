"""Pre-dispatcher runner.

Superseded by dispatcher.py + completion.py in the flags rollout. Kept for
the rollback window (OPS-2291); selected only when ``flags.LEGACY_RUNNER``
is on. Do not extend.

Bug fixes only: a rollback must not bring back defects already fixed on the
main path. It now shares the account-wide vision gate, settles jobs that
have failed pages, and uses the same terminal accounting as the dispatcher.
"""

import threading
import time
from concurrent.futures import ThreadPoolExecutor

from ..config import settings
from ..core.errors import PermanentError, TransientError
from ..storage import repo_jobs
from ..util.logging import get_logger
from ..workers import handler
from . import completion, dispatcher

log = get_logger("legacy_runner")

MAX_ATTEMPTS = 4
POOL_SIZE = 24


def _bump_done(db, job_id):
    current = db.query_one("SELECT pages_done FROM jobs WHERE job_id = ?", (job_id,))[0]
    db.execute("UPDATE jobs SET pages_done = ? WHERE job_id = ?", (current + 1, job_id))


def _run_page(db, job, page_no, gate):
    last_error = None
    try:
        for attempt in range(1, MAX_ATTEMPTS + 1):
            try:
                with gate:
                    handler.invoke(db, job, page_no, attempt, _NullGate())
                return True
            except PermanentError as exc:
                last_error = exc
                break
            except TransientError as exc:
                last_error = exc
                if attempt < MAX_ATTEMPTS:
                    time.sleep(0.01 * (2 ** (attempt - 1)))
            except Exception as exc:
                last_error = exc
                log.exception("unexpected error on page %s/%s", job.job_id, page_no)
                break
        return dispatcher.settle_after_retries(db, job, page_no, last_error)
    except Exception:
        log.exception("unhandled error in legacy _run_page for %s/%s", job.job_id, page_no)
        return False


class _NullGate(object):
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def start_and_wait(db, job, create=True):
    if create:
        repo_jobs.create(db, job)
    gate = dispatcher.gate_for(job)

    def submit_all():
        with ThreadPoolExecutor(max_workers=POOL_SIZE) as pool:
            for page_no in range(1, job.total_pages + 1):
                fut = pool.submit(_run_page, db, job, page_no, gate)
                fut.add_done_callback(dispatcher._log_future_exception(job.job_id, page_no))

    threading.Thread(target=submit_all, daemon=True).start()

    return completion.wait_for_settle(
        db, job.job_id, settings.scheduler.completion_timeout_s, 0.02
    )

