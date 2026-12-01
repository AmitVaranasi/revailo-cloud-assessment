"""Per-page worker.

One invocation handles one page: render it, measure it, store the result,
advance the job counter, publish a progress event, mark the page done.
Raises on any failure; the scheduler decides whether to retry.
"""

from ..cache import memo
from ..config import flags
from ..services import vision_client
from ..storage import repo_jobs, repo_pages, repo_results
from ..util.logging import get_logger
from . import progress, render

log = get_logger("worker")


def process_page(db, ctx):
    job = ctx.job
    repo_pages.bump_attempts(db, job.job_id, ctx.page_no)

    page = render.render_page(job, ctx.page_no)

    measurement = None
    key = None
    if flags.MEASUREMENT_CACHE:
        key = memo.key_for(job, page)
        measurement = memo.get(key)
    if measurement is None:
        measurement = vision_client.analyze(page, ctx.gate)
        if key is not None:
            memo.put(key, measurement)

    repo_results.record(
        db, ctx.receipt, job.job_id, ctx.page_no, measurement.area_sqft, measurement.source
    )

    row = repo_jobs.get(db, job.job_id)
    progress.publish(
        job.job_id,
        ctx.page_no,
        min(row["pages_done"] + 1, row["total_pages"]),
        row["total_pages"],
    )

    repo_pages.mark_done(db, job.job_id, ctx.page_no)
    log.debug("page %s/%s done (attempt %s)", job.job_id, ctx.page_no, ctx.attempt)
    return measurement
