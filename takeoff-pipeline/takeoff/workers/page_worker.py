"""Per-page worker.

One invocation handles one page: render it, measure it, store the result,
advance the job counter, publish a progress event, mark the page done.
Raises on any failure; the scheduler decides whether to retry.
"""

from ..cache import memo
from ..config import flags
from ..services import vision_client
from ..storage import repo_pages, repo_results
from ..util.logging import get_logger
from . import progress, render

log = get_logger("worker")


def _measure(job, page, gate):
    key = None
    if flags.MEASUREMENT_CACHE:
        key = memo.key_for(job, page)
        measurement = memo.get(key)
        if measurement is not None:
            return measurement
    measurement = vision_client.analyze(page, gate)
    if key is not None:
        memo.put(key, measurement)
    return measurement


def process_page(db, ctx):
    job = ctx.job
    repo_pages.bump_attempts(db, job.job_id, ctx.page_no)

    page = render.render_page(job, ctx.page_no)

    # A redelivery of a page whose result is already committed (for example
    # a retry after the progress event failed) reuses that result. It must
    # not bill the vision service again, whether or not the memo still holds
    # the page.
    measurement = repo_results.get(db, job.job_id, ctx.page_no)
    if measurement is None:
        measurement = _measure(job, page, ctx.gate)
        _, committed = repo_results.record_and_count(
            db, ctx.receipt, job.job_id, ctx.page_no, measurement.area_sqft, measurement.source
        )
    else:
        committed = repo_results.count(db, job.job_id)

    # Announce the exact committed result count, then transition the page to
    # done. Keeping mark_done after progress.publish ensures wait_for_settle
    # does not return while the final page's progress retry is still in flight;
    # if all publish retries fail, dispatcher.settle_after_retries sees the
    # committed result and still marks the page done.
    progress.publish(job.job_id, ctx.page_no, committed, job.total_pages)
    repo_pages.mark_done(db, job.job_id, ctx.page_no)

    log.debug("page %s/%s done (attempt %s)", job.job_id, ctx.page_no, ctx.attempt)
    return measurement
