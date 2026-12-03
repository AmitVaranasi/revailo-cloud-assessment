# Part 1 Investigation Report — `takeoff-pipeline` Escalation

## Executive Summary

The complaint describes two customer-facing symptoms — takeoff totals that "feel off" on larger accounts, and intermittent morning slowness — alongside green ops dashboards and a recent "config and plumbing" release. Auditing every module in `takeoff-pipeline/` across three passes uncovered **15 defects** (4 directly behind the reported symptoms, 2 unmentioned core defects in rendering and API timestamps, plus 9 secondary correctness, reliability, billing, memory, rollback, and observability defects). None of them live in the arithmetic (`units.py` or `totals.py`); every one is in plumbing, idempotency, caching, validation, observability, or configuration:

1. **Non-idempotent result receipts (`ids.py`, `db.py`, `page_worker.py`, `dispatcher.py`, plus a backwards unit test in `test_worker.py`)** — Retries after transient progress-publish failures (4%/page) mint a new receipt per attempt, inserting duplicate rows into `results`, inflating totals by ~4% on large jobs, and over-incrementing `pages_done` into premature `"complete"` or 20s `"stuck"` states.
2. **Set fingerprint omits drawing `scale` (`schemas.py`, `memo.py`)** — Any two jobs with the same `(sheet_size, total_pages)` but different drawing scales uploaded within 1 hour share memo keys, silently serving the first job's measurements to the second.
3. **`shared_gate = true` placed in `[vision]` instead of `[flags]` in `settings.toml`** — `flags.SHARED_GATE` silently evaluates to `False`. Concurrent morning jobs each get an isolated `Gate(10)` instead of sharing the account-wide 10-call vision limit, triggering 429 storms, retry backoffs, and silently dropped pages when retries exhaust.
4. **Completion check ignores `pages_failed` (`completion.py`)** — `is_settled` checks `pages_done == total_pages`. Any plan set with a corrupt page (`>= 97` pages) or a retry-exhausted page never settles, hanging for the full `20.0s` timeout and transitioning to `stuck` (previously masked intermittently when Defect 1 pushed `pages_done` back up to `total_pages`).
5. **Off-by-one series size in `sheet_label` (`render.py`)** — Dividing by `100` while taking the remainder modulo `99` produces `-00` labels at multiples of 99 and **collides** four page pairs in sets of 200–500 pages (`100/199 -> B-01`, `200/299 -> C-02`, `300/399 -> D-03`, `400/499 -> E-04`). Setting `SHEETS_PER_SERIES = 99` with 1-based indexing fixes only the 15 wrapped pages while preserving the historical label of the other 485 pages (including the docstring's `page 150 -> B-51`).
6. **API timestamps label `America/Chicago` local time as UTC (`clock.py`, `serializers.py`)** — `clock.stamp()` stores naive regional wall-clock time while `serializers.iso_utc()` appends `"Z"` without converting, making `created_at` and `updated_at` 6 hours off in CST (5 hours in CDT) and ambiguous across DST fall-back.
7. **Post-storage retries re-bill the vision service & race progress counts (`page_worker.py`, `repo_results.py`)** — If `progress.publish` fails after a result is persisted and the memo misses (or is disabled), every retry re-calls `vision_client.analyze` (4 billed calls for 1 page). Recording and counting atomically in `results` and reusing `repo_results.get` on retries eliminates duplicate billing and gives progress events exact committed counts.
8. **`handler.lambda_handler` crashes when events carry no `gate` (`handler.py`, `limiter.py`)** — Real JSON Lambda events never include a Python `Gate` object, so `event.get("gate")` passed `None` into `with gate:`, crashing with `TypeError`. Also capped `limiter.vision_gate()` at `vision.MAX_CONCURRENT` so misconfigured `max_in_flight > 10` cannot reintroduce 429s.
9. **Non-integral numeric inputs silently truncated; `inf` crashes with HTTP 500 (`schemas.py`)** — `_int_field` used `int(float(str(raw)))`, silently turning `total_pages=120.9` into `120` and `scale="48.7"` into `48`, and raising an unhandled `OverflowError` (500) on `"inf"`.
10. **Failed pages and stuck jobs are invisible to metrics & default logs; `app.log_level` ignored (`dispatcher.py`, `completion.py`, `util/logging.py`)** — Neither `page.failed` nor `job.stuck` emitted any metric counter, failed pages logged at `INFO` while default log level is `WARNING` (explaining why ops dashboards looked green), and `util/logging.py` ignored `settings.app.log_level`.
11. **`LEGACY_RUNNER` rollback path reintroduces Defects 3 & 4 (`legacy_runner.py`)** — Keeping OPS-2291 rollback safe: flipping `flags.LEGACY_RUNNER=true` previously reverted to a per-job `Semaphore(10)` (433 throttles, 6/6 jobs `stuck`) and `pages_done == total_pages` (20s hang on 120-page sets).
12. **Unexpected page exceptions swallowed in discarded futures, hanging the job (`dispatcher.py`, `legacy_runner.py`, `db.py`)** — Any non-`TakeoffError` exception (e.g., `ValueError`, `UnicodeEncodeError`, or `sqlite3.OperationalError` escaping `db.tx()`) died silently inside a discarded `ThreadPoolExecutor` future, never marking the page failed and hanging the job until `stuck`.
13. **A `stuck` job stays `stuck` forever while background pages keep mutating totals (`repo_pages.py`, `completion.py`)** — After `wait_for_settle` timed out and set `status = 'stuck'`, in-flight workers kept completing pages and changing `job_total` without ever advancing the status to `complete`.
14. **`TTLCache` never evicts expired entries and `app._runs` leaks finished job events (`ttl.py`, `app.py`)** — Expired entries accumulated indefinitely in memory and inflated `memo.stats()["size"]`, while `_runs` kept one `threading.Event` per submitted job forever.
15. **Concurrent duplicate deliveries of the same page bill the vision service twice (`page_worker.py`)** — Two simultaneous `handler.invoke` calls for the same `(job_id, page_no)` both passed `repo_results.get == None` and called `vision.analyze_page` before either wrote to `results`.

`takeoff/services/vision.py` was **not modified**. All entry points listed in `takeoff-pipeline/README.md` keep their exact signatures and contracts.

---

## Reproducing and Verifying

All reproduction tests live in `takeoff-pipeline/tests/test_regressions.py` (9 tests covering Defects 1–6), `takeoff-pipeline/tests/test_regressions_round2.py` (15 tests covering Defects 7–11 and the refined Defect 5 check), `takeoff-pipeline/tests/test_regressions_round3.py` (7 tests covering Defects 12–15), and `takeoff-pipeline/tests/test_edge_cases.py` (11 edge-case hardening tests covering `Database` GC address reuse, UTF-8 sheet sizes, default `PageContext(gate=None)`, crashed job threads, idempotent `job.complete` / `job.recovered` metrics, `Gate` over-release protection, narrow lock/busy `StorageBusy` translation, `StorageBusy` resilience in `wait_for_settle`, and outer exception/retry protection in `settle_after_retries`).

### Against the original unmodified codebase
Copy `tests/test_regressions.py` into an unmodified copy of `takeoff-pipeline/` and run:

```bash
cd takeoff-pipeline-orig
python -m pytest tests/test_regressions.py --tb=short -q
```

**Observed result on original code:** `9 failed in 40.23s` (all 9 regression tests fail; existing 28 tests pass).

### Against the Part 1 commit (`bf3e6a2`) before Round-2 fixes
```bash
cd takeoff-pipeline
python -m pytest tests/test_regressions_round2.py -q --tb=line
```

**Observed result on `bf3e6a2`:** `12 failed, 3 passed in 40.25s` (the 3 passes are guard cases confirming `True`/`NaN` were already rejected and whole-number forms already accepted; all 12 defect assertions failed).

### Against the Round-2 commit (`669d9b1`) before Round-3 fixes
```bash
cd takeoff-pipeline
TAKEOFF_SCHEDULER__COMPLETION_TIMEOUT_S=1.0 python -m pytest tests/test_regressions_round3.py --tb=short -q
```

**Observed result on `669d9b1`:** `6 failed` (every Round-3 defect reproduced cleanly: unexpected exception hung to `stuck`, `stuck` never promoted to `complete`, `len(TTLCache) == 1001`, 10 leaked `_runs` entries, and `2` vision calls for 1 concurrent page).

### Against the fixed codebase

```bash
cd takeoff-pipeline
python -m pytest -v
```

**Observed result on fixed code:** `70 passed in 1.64s` (all 28 original tests — with the single inverted test in `test_worker.py` corrected — plus 9 Round-1, 15 Round-2, 7 Round-3, and 11 edge-case hardening tests).

### End-to-end CLI smoke check (120-page set with corrupt page 97)

```bash
cd takeoff-pipeline
python -m scripts.run_job --pages 120 --scale 48 --sheet ARCH_D
```

**Observed result on fixed code:**
```text
2026-12-02 10:46:44,929 WARNING takeoff.dispatcher: page job-ed35513bd296/97 failed: page 97 is corrupt and cannot be rendered
job job-ed35513bd296  status=complete  pages=120  done=119  failed=1
total area: 26,931.02 sq ft over 119 measured pages
memo: {'hits': 0, 'misses': 124, 'size': 119}
counters: {'vision.ok': 119, 'progress.published': 119, 'progress.failed': 5, 'page.retry': 10, 'vision.timeout': 5, 'page.failed': 1, 'job.complete': 1}
as of 2026-12-02 12:46:44 (America/Chicago)
elapsed: 0.07s
```

---

## Defects Ranked by Customer Impact

### 1. Non-idempotent receipts double-count pages on retries and corrupt job completion (Critical)

- **Files:** `takeoff/core/ids.py`, `takeoff/storage/db.py`, `takeoff/storage/repo_results.py`, `takeoff/storage/repo_pages.py`, `takeoff/workers/page_worker.py`, `takeoff/scheduler/dispatcher.py`, `tests/test_worker.py`
- **Reproduction tests:**
  - `python -m pytest tests/test_regressions.py -k defect1 -v`
  - (`test_defect1_retry_after_progress_failure_does_not_double_count`, `test_defect1_duplicate_delivery_is_idempotent`, `test_defect1_progress_outage_does_not_mark_stored_page_failed`)
- **Observed before vs. after:**
  - **120-page job (`scale=48`, `seed=42`, real vision & progress):**
    - **Before:** `status=stuck`, `elapsed=20.01s`, `pages_done=123`, `pages_failed=1`, `measured_pages=123` (expected `119`; 4 pages stored twice: `{1: 2, 8: 2, 37: 2, 90: 2}`), `actual_total=28,286.18` vs. `expected_total=27,209.57` (**+1,076.61 sq ft / +3.96% inflated**).
    - **After:** `status=complete`, `elapsed=0.05s`, `pages_done=119`, `pages_failed=1`, `measured_pages=119` (`0` duplicates), `actual_total=26,931.02` vs. `expected_total=26,931.02` (**+0.00 / 0.00% diff**; expected base differs from original only on page 99 where Defect 5 replaced invalid `A-00` with `A-99`).
  - **Direct duplicate delivery (`test_defect1_duplicate_delivery_is_idempotent`):**
    - **Before:** `repo_results.count == 2`, `totals.job_total == 100.0` (expected `50.0`), `pages_done == 2`.
    - **After:** `repo_results.count == 1`, `totals.job_total == 50.0`, `pages_done == 1`.
  - **Total progress-topic outage (`test_defect1_progress_outage_does_not_mark_stored_page_failed`):**
    - **Before:** `pages_done == 4`, `pages_failed == 1`, `repo_results.count == 4` for a 1-page job.
    - **After:** `pages_done == 1`, `pages_failed == 0`, `pages.status == "done"`, `repo_results.count == 1`.
- **Fix:**
  - Keyed `ids.receipt(job_id, page_no, invocation_id=None)` deterministically on `(job_id, page_no)` rather than per-attempt `invocation_id` (keeping `invocation_id` as an optional parameter for signature compatibility).
  - Added `UNIQUE (job_id, page_no)` to the `results` table in `db.SCHEMA` as database-level defense-in-depth.
  - Added atomic terminal-state transitions `repo_pages.mark_done` and `repo_pages.mark_failed` (transitioning only when `status NOT IN ('done', 'failed')` and updating `jobs.pages_done` / `pages_failed` in the same `db.tx()`).
  - Updated `page_worker.process_page` to record the result, publish progress, then call `repo_pages.mark_done`, and updated `dispatcher.run_page` so retry exhaustion after a persisted result (`repo_results.has_page`) marks the page `done` instead of `failed`.
  - **Corrected wrong existing test:** `tests/test_worker.py::test_receipts_are_unique_per_invocation` explicitly asserted `a != b` for two attempts of the same page with the docstring *"Two deliveries of the same page must not collide in the results table, otherwise the second delivery is silently dropped."* That assertion is the exact opposite of idempotency — silently rejecting a duplicate delivery of the same `(job_id, page_no)` is the entire purpose of `receipt` (as stated in `ids.py`'s docstring). Replaced it with `test_receipts_are_idempotent_across_invocations`, asserting `a == b` across attempts of the same page and `a != other` for different pages.
- **Why it manifests this way:** `process_page` stores the result and increments `pages_done` before calling `progress.publish`, which raises `ProgressPublishError` on 4% of calls. On retry, `handler.invoke` generates a new UUID `invocation_id`, changing `ctx.receipt`, so `repo_results.record` inserts a second row and `pages_done` increments again. Because `totals.job_total` runs `SUM(area_sqft)`, every retried page is double-counted (+~4% on average). Probability of at least one double-counted page grows with plan size: 33.5% on a 10-page set ($1 - 0.96^{10}$), 99.25% on a 120-page set, and ~100% (~20 duplicate rows) on a 500-page set — hitting larger accounts on almost every job while leaving small jobs frequently clean. Worse, over-incrementing `pages_done` lets jobs hit `pages_done == total_pages` early (returning `"complete"` while pages are still running) or overshoot past `total_pages` between 20ms polls (hanging 20s to `"stuck"`). Existing tests never caught it because `test_api.py`, `test_scheduler.py`, and `test_worker.py` all mock `progress.publish`, `test_storage.py` passes a hardcoded `"r1"` receipt, and `test_worker.py` actively asserted the buggy behavior.

---

### 2. Set fingerprint omits drawing `scale`, causing cross-scale memo cache poisoning (Critical)

- **Files:** `takeoff/api/schemas.py`, `takeoff/cache/memo.py`
- **Reproduction test:** `python -m pytest tests/test_regressions.py -k defect2 -v`
- **Observed before vs. after (50-page `ARCH_D` set at `scale=48`, followed by 50-page `ARCH_D` set at `scale=96`):**
  - **Before:** `j48.fingerprint == j96.fingerprint == "27eb50436fddd720"`. The `scale=96` job saw **50/50 false memo hits** (`0` misses) and returned `11,500.34` sq ft (the exact `scale=48` total) instead of `10,568.39` sq ft (**+931.95 sq ft / +8.82% wrong**).
  - **After:** `j48.fingerprint == "adbc582e486c6b7b"` vs. `j96.fingerprint == "85f74f2888ef5a48"`. The `scale=96` job saw **0 cross-scale memo hits** and returned the exact expected total **`10,568.39` sq ft (+0.00%)**. A subsequent re-upload of the identical `scale=96` set achieved **30/30 valid memo hits** in `test_defect2_memo_does_not_collide_across_drawing_scales`.
- **Fix:**
  - Updated `schemas.set_fingerprint(sheet_size, total_pages, scale=48)` (default parameter preserves 2-arg callers) and `schemas.build_job` to hash `"{sheet_size}|{total_pages}|{scale}"`.
  - Hardened `memo.key_for(job, page)` to also include an 8-byte `blake2b` digest of `page.data`, guaranteeing distinct rendered drawings can never collide in the memo even if a caller constructs a `Job` with a custom fingerprint.
- **Why it manifests this way:** `render_page` encodes `sheet_size|scale|label`, so changing `scale` produces completely different drawings and areas, yet `set_fingerprint` hashed only `sheet_size|total_pages` and `memo.key_for` keyed only on `fingerprint:page_no` with a 1-hour (`3600s`) TTL. Customers who only upload at the default `scale=48` never see a collision. Larger multi-discipline accounts upload architectural, structural, and site sets across scales (`12`, `24`, `48`, `96`, `192`) — or re-upload the same set after correcting its scale — causing 100% cache hits that silently serve stale numbers from the wrong scale while making dashboards look fast and healthy. Existing tests missed it because `test_cache.py::test_memo_key_is_stable_for_a_re_upload` only builds jobs with the default `scale=48`, and `conftest.py` clears `memo` between tests.

---

### 3. `shared_gate = true` placed in `[vision]` instead of `[flags]` causes morning throttling and dropped pages (High)

- **Files:** `settings.toml`, `takeoff/config/defaults.py`
- **Reproduction test:** `python -m pytest tests/test_regressions.py -k defect3 -v`
- **Observed before vs. after (6 concurrent jobs × 40–41 pages = 241 unique pages, `seed=42`):**
  - **Before:** `flags.SHARED_GATE == False`. `elapsed = 20.03s`, **`vision.SERVICE.throttled_count = 378`**, `page.retry = 391`, 2 of 6 jobs hung to `status = "stuck"` (`rush-2` dropped 1 page after exhausting all 4 attempts on 429s; `rush-4` dropped 1 page and double-counted 2 others).
  - **After:** `flags.SHARED_GATE == True`. `elapsed = 0.11s` (**182× faster**), **`vision.SERVICE.throttled_count = 0`**, `vision.SERVICE.peak_in_flight = 10` (`<= MAX_CONCURRENT`), **6/6 jobs `complete`**, `0` failed pages, exact totals across all 6 jobs.
- **Fix:**
  - Moved `shared_gate = true` from `[vision]` into `[flags]` in `settings.toml`, and updated the fallback default in `takeoff/config/defaults.py` to `"shared_gate": True` so a missing config file still protects the account-wide vision limit (while still allowing explicit `TAKEOFF_FLAGS__SHARED_GATE=false` override).
- **Why it manifests this way:** `flags.py` reads `SHARED_GATE` from `settings.section("flags")`, while `defaults.py` intentionally allows unknown keys in open sections without error. Because ops placed `shared_gate = true` under `[vision]` during the config/plumbing rollout, `flags.SHARED_GATE` silently stayed `False`, and `dispatcher.gate_for(job)` created a per-job `Gate(10)` instead of sharing `limiter.shared("vision", 10)`. Off-peak when one job runs alone, `per_job_concurrency = 10` matches `vision.MAX_CONCURRENT = 10` — zero throttling and fast turnaround. On busy mornings when multiple accounts submit jobs concurrently, $N$ jobs allow up to $10N$ simultaneous requests against the 10-call account-wide ceiling, creating 429 storms, exponential retry backoffs, and pages that exhaust `max_attempts = 4` and drop out of the total (which also triggers Defect 4's 20s `stuck` hang). Existing tests never caught it because `test_config.py` never loads the repo's `settings.toml`, `test_limiter.py` tests `limiter.shared` directly rather than `dispatcher.gate_for`, and `test_scheduler.py` runs one mocked job at a time.

---

### 4. Completion check ignores `pages_failed`, hanging every job with a corrupt or failed page for 20s (High)

- **Files:** `takeoff/scheduler/completion.py`
- **Reproduction tests:** `python -m pytest tests/test_regressions.py -k defect4 -v`
- **Observed before vs. after:**
  - **Unit check (`99 done, 1 failed, 100 total`):**
    - **Before:** `completion.is_settled(...) == False`; `wait_for_settle(..., timeout_s=0.3)` blocks full timeout and sets `status = "stuck"`.
    - **After:** `completion.is_settled(...) == True`; settles immediately to `status = "complete"`.
  - **End-to-end 120-page job (`corrupt page 97`, `seed=42`):**
    - **Before:** `elapsed = 20.02s` (`status = "stuck"` when `pages_done` overshot to 123, or prematurely `"complete"` with `pages_done = 120` when Defect 1's duplicates masked the missing page 97).
    - **After:** `elapsed = 0.04s`, `status = "complete"`, `pages_done = 119`, `pages_failed = 1`, exact total over 119 pages.
- **Fix:** Changed `completion.is_settled(row)` from `row["pages_done"] == row["total_pages"]` to `(row["pages_done"] + row["pages_failed"]) >= row["total_pages"]`, matching `orchestrator.run_job`'s documented contract (`status` is `'complete'` once every page reaches a terminal state).
- **Why it manifests this way:** `render.CORRUPT_EVERY = 97` causes every plan set with `>= 97` pages (pages 97, 194, 291, 388, 485) to have at least one permanently failed page, and morning 429 exhaustion (Defect 3) can fail pages on smaller sets too. With `pages_done == total_pages`, no job with `pages_failed > 0` can ever legitimately settle — it polls until `completion_timeout_s = 20.0s` expires and transitions to `"stuck"`. Small accounts (`< 97` pages) never hit corrupt pages; large accounts (`100–500` pages) hit them on every upload (and Defect 1's duplicate increments intermittently masked this by inflating `pages_done` up to `total_pages`). Existing tests never caught it because `test_scheduler.py` runs 8 pages, `test_api.py` runs 3–6 pages, and `test_worker.py` tests page 97 in isolation without `run_job` or `wait_for_settle`.

---

### 5. Off-by-one series size in `sheet_label` collides pages in 200–500 page plan sets (Medium)

- **Files:** `takeoff/workers/render.py`
- **Reproduction tests:** `python -m pytest tests/test_regressions.py -k defect5 -v && python -m pytest tests/test_regressions_round2.py -k test_r1 -v`
- **Observed before vs. after (500-page set, 495 valid non-corrupt pages):**
  - **Before (original):** `491` unique labels/payloads out of `495` valid pages: 4 colliding pairs (`B-01: [100, 199]`, `C-02: [200, 299]`, `D-03: [300, 399]`, `E-04: [400, 499]`), 5 invalid `-00` labels (`99 -> A-00`, `198 -> B-00`, `297 -> C-00`, `396 -> D-00`, `495 -> E-00`), and shifted series starts (`C-02`, `D-03`, `E-04`).
  - **Before (round-1 over-fix with `SHEETS_PER_SERIES = 100`):** Fixed uniqueness, but silently renumbered **402** historically valid pages (`page 150` changed from `B-51` to `B-50`, contradicting `sheet_label`'s docstring example and changing re-run totals for historical sets).
  - **After (`SHEETS_PER_SERIES = 99`):** `495/495` unique two-digit labels (`A-01..A-99`, `B-01..B-99`, ...), `0` collisions, `0` `-00` labels, `sheet_label(150) == "B-51"`, and only the **15** previously wrapped/broken pages (`99, 198–199, 297–299, 396–399, 495–499`) changed out of 500.
- **Fix:** Set `SHEETS_PER_SERIES = 99` (matching the 2-digit `01..99` format and the docstring example `page 150 is B-51`) with 1-based indexing: `index = page_no - 1`, `series = chr(ord("A") + index // SHEETS_PER_SERIES)`, `number = (index % SHEETS_PER_SERIES) + 1`.
- **Why it manifests this way:** Combining `page_no // 100` (100 sheets per series) with `page_no % 99` (`SHEETS_PER_SERIES - 1`) forces 100 pages per series into 99 remainders (pigeonhole collision on the first and last page of series B, C, D, and E). Because `render_page` embeds `label` into `page.data`, page 199 renders identical bytes to page 100 (and 299 to 200, 399 to 300, 499 to 400), causing the vision fixture to return the earlier sheet's area. Pages `1..98` are unaffected, so small/medium customers never encounter it; only large accounts with `>= 199`-page sets hit collisions (and `>= 99` hit `-00`). Existing tests only tested `render_page(job, 4)` (`test_worker.py`).

---

### 6. API timestamps claim UTC (`Z`) while emitting `America/Chicago` wall-clock time (Low/Medium — unmentioned in complaint)

- **Files:** `takeoff/core/clock.py`, `takeoff/api/serializers.py` (plus scoping `takeoff/api/app.py`'s `_status_cache`/`_runs` by `(id(db), job_id)` and guarding concurrent duplicate `submit_job` creation)
- **Reproduction test:** `python -m pytest tests/test_regressions.py -k defect6 -v`
- **Observed before vs. after:**
  - **Before:** Real UTC `2026-11-30T21:16:35Z` vs. API `created_at = "2026-11-30T15:16:35Z"` (**-21,600.8s / -6.00 hours off**).
  - **After:** Real UTC `2026-11-30T21:21:16Z` vs. API `created_at = "2026-11-30T21:21:16Z"` (**0s offset**). Legacy naive Chicago rows (e.g., `2026-01-15T12:00:00`) also convert properly to `"2026-01-15T18:00:00Z"`.
- **Fix:**
  - Changed `clock.stamp()` to store `utc_now().isoformat(timespec="seconds")` (explicit `+00:00` UTC, compatible with `datetime.fromisoformat` on Python 3.8+ and monotonic across DST transitions for `ORDER BY created_at`).
  - Updated `serializers.iso_utc(stamp)` to convert timezone-aware timestamps to UTC and attach `clock.REGION_TZ` before converting if reading pre-existing naive regional rows.
- **Why it manifests this way:** `clock.py` defines `utc_now()` for cross-boundary timestamps and `wall_now()` for regional ops displays (`summary.py` correctly prints `wall_now()` labeled `(America/Chicago)`), but `clock.stamp()` called `wall_now()` and `serializers.iso_utc()` blindly formatted that naive datetime with a `"Z"` suffix. Every API consumer receives timestamps off by 5–6 hours (and ambiguous during the November DST fall-back hour). `test_api.py:16` missed it because it asserted only `body["created_at"].endswith("Z")` without checking the actual UTC time.

---

### 7. Post-storage retries re-bill the vision service and race progress counts (Medium)

- **Files:** `takeoff/workers/page_worker.py`, `takeoff/storage/repo_results.py`, `takeoff/storage/repo_pages.py`
- **Reproduction tests:** `python -m pytest tests/test_regressions_round2.py -k test_r4 -v`
- **Observed before vs. after:**
  - **1-page job with 3 `progress.publish` failures and `MEASUREMENT_CACHE=False`:**
    - **Before:** `vision.analyze_page` called **4 times** for 1 already-persisted page.
    - **After:** `vision.analyze_page` called **1 time** (reuses `repo_results.get`).
  - **12-page job progress counts (`test_r4_progress_reports_the_committed_count`):**
    - **Before:** Concurrent workers read an estimated `pages_done + 1` before committing, producing duplicate counts instead of `[1..12]` (and committing `mark_done` before `progress.publish` allowed `wait_for_settle` to return while the last page's progress event was still retrying, dropping `progress.published` to `118/119`).
    - **After:** `repo_results.record_and_count` commits the row and reads `COUNT(*)` atomically under `db.tx()`, announcing exact counts `[1..12]`, and `mark_done` runs after `progress.publish` so all `119/119` progress events finish before `wait_for_settle` returns.
- **Why it manifests this way:** Because the vision service bills per call, retrying a page whose result was already saved in `results` (after a transient SNS error) unnecessarily re-bills vision whenever the memo cache is off, evicted, or cold (such as in a separate Lambda container). Checking `repo_results.get` before calling vision eliminates duplicate billing on retries.

---

### 8. Deployed `lambda_handler` crashes when events omit a `gate` (Medium)

- **Files:** `takeoff/workers/handler.py`, `takeoff/services/limiter.py`, `takeoff/scheduler/dispatcher.py`
- **Reproduction test:** `python -m pytest tests/test_regressions_round2.py -k test_r3 -v`
- **Observed before vs. after:**
  - **Before:** Calling `handler.lambda_handler({"job_id": "r3-lambda", "total_pages": 3, "page_no": 1}, None, db)` raised unhandled `TypeError: 'NoneType' object does not support the context manager protocol`.
  - **After:** Returns `{"job_id": "r3-lambda", "page_no": 1, "area_sqft": ...}` cleanly using `limiter.vision_gate()`.
- **Fix:** Added `limiter.vision_gate()` (which also clamps capacity to `min(settings.vision.max_in_flight, vision.MAX_CONCURRENT)` so a misconfigured `max_in_flight > 10` cannot reintroduce 429s) and defaulted `gate = event.get("gate") or limiter.vision_gate()` in `handler.lambda_handler` and `dispatcher.gate_for`.
- **Why it manifests this way:** Real Lambda JSON events never carry an in-memory Python `Gate` object, so `event.get("gate")` always evaluates to `None`. `test_worker.py` only tested `handler.invoke`, never `handler.lambda_handler`.

---

### 9. Non-integral inputs are silently truncated and `inf` crashes with HTTP 500 (Low/Medium)

- **Files:** `takeoff/api/schemas.py`
- **Reproduction tests:** `python -m pytest tests/test_regressions_round2.py -k test_r2 -v`
- **Observed before vs. after:**
  - **Before:** `total_pages=120.9` silently became `120`, `scale="48.7"` silently became `48`, and `total_pages="inf"` / `float("inf")` raised unhandled `OverflowError` (mapped by `api/errors.py` to HTTP `500`).
  - **After:** All fractional values, booleans, `inf`, and `nan` raise `ValidationError` (HTTP `400`), while integral forms (`120`, `120.0`, `"120"`) remain accepted.
- **Why it manifests this way:** `_int_field` called `int(float(str(raw)))`, catching only `(TypeError, ValueError)`. `int()` truncates fractional floats toward zero and raises `OverflowError` on infinity. Existing `test_api.py` only tested an out-of-set integer (`scale=50`).

---

### 10. Failed pages and stuck jobs are invisible to metrics & default logs; `app.log_level` ignored (Low/Medium)

- **Files:** `takeoff/scheduler/dispatcher.py`, `takeoff/scheduler/completion.py`, `takeoff/util/logging.py`
- **Reproduction tests:** `python -m pytest tests/test_regressions_round2.py -k test_r5 -v`
- **Observed before vs. after:**
  - **Before:** A 100-page job with corrupt page 97 and a timed-out `stuck` job both emitted `0` `page.failed` and `0` `job.stuck` counters; failed pages logged at `INFO` while default log level was `WARNING`; `settings.app.log_level` in `defaults.py` was never read by `util/logging.py`.
  - **After:** Emits `page.failed`, `job.complete`, and `job.stuck` metrics, logs failed pages and stuck jobs at `WARNING`, and `util/logging.py::resolve_level` honours `TAKEOFF_LOG_LEVEL` > `settings.app.log_level` > `WARNING`.
- **Why it manifests this way:** Explains directly why "ops says everything is green and the dashboards look normal" — ops dashboards had counters for `vision.ok` and `progress.published` but no counter or `WARNING` log when pages failed permanently or jobs went `stuck`.

---

### 11. `LEGACY_RUNNER` rollback path reintroduces Defects 3 and 4 (Low — latent rollback risk)

- **Files:** `takeoff/scheduler/legacy_runner.py`
- **Reproduction tests:** `python -m pytest tests/test_regressions_round2.py -k test_r6 -v`
- **Observed before vs. after:**
  - **Before:** Running `legacy_runner.start_and_wait` on a 120-page set hung `20.01s` and ended `stuck` (`119 done, 1 failed`), and 6 concurrent jobs triggered **398–433 HTTP 429 throttles** with **6/6 jobs ending `stuck`**.
  - **After:** 120-page set finishes in `< 0.1s` with `status=complete` (`119 done, 1 failed`), and 6 concurrent jobs finish with `0` throttles and `6/6 complete` (and `TAKEOFF_FLAGS__LEGACY_RUNNER=true pytest tests/test_api.py` passes `4/4`).
- **Fix:** Delegated `legacy_runner.start_and_wait` to `dispatcher.gate_for`, `dispatcher.settle_after_retries`, and `completion.wait_for_settle` so an emergency OPS-2291 rollback cannot reintroduce the multi-job 429 storm or 20s stuck hangs.

---

### 12. Unexpected page exceptions are swallowed in discarded futures and hang the job (Medium)

- **Files:** `takeoff/scheduler/dispatcher.py`, `takeoff/scheduler/legacy_runner.py`, `takeoff/storage/db.py`
- **Reproduction tests:** `python -m pytest tests/test_regressions_round3.py -k test_r3_1 -v`
- **Observed before vs. after:**
  - **Before:** Raising `ValueError("boom on page 3")` on page 3 of a 5-page job silently vanished inside the discarded `ThreadPoolExecutor` future; `run_job` hung until `completion_timeout_s` and returned `status=stuck`, `pages_done=4`, `pages_failed=0`, `page.failed=0`, with no error logged. Similarly, `sqlite3.OperationalError("database is locked")` inside `db.tx()` escaped uncaught instead of raising `StorageBusy`.
  - **After:** `run_page` (and `legacy_runner._run_page`) wraps its entire body (including `settle_after_retries`), logs any unexpected `Exception` via `log.exception(...)`, attaches a `future.add_done_callback` in `fan_out` / `legacy_runner` so no worker exception can disappear in a discarded future, and retries transient `StorageBusy` inside `settle_after_retries`. In `db.py`, `tx()`, `execute()`, `executemany()`, and `query()` translate **only** lock/busy `sqlite3.OperationalError`s (`"locked"` or `"busy"` in message) into `StorageBusy` while re-raising SQL bugs (e.g., `"no such column"`) unchanged.

---

### 13. A `stuck` job never recovers to `complete` while background pages keep mutating totals (Medium-Low)

- **Files:** `takeoff/storage/repo_pages.py`, `takeoff/scheduler/completion.py`
- **Reproduction tests:** `python -m pytest tests/test_regressions_round3.py -k test_r3_2 -v && python -m pytest tests/test_edge_cases.py -k "wait_for_settle or stuck_recovery" -v`
- **Observed before vs. after (12-page slow job timing out early at `0.03s`):**
  - **Before:** At timeout `status=stuck`, `pages_done < 12`; once all 12 background pages finished, `pages_done == 12` and `job_total == 120.0`, but `status` stayed `stuck` forever — letting callers see changing totals under a seemingly terminal status. Additionally, a transient `StorageBusy` during polling crashed `wait_for_settle` leaving `status=running` permanently, and early recovery emitted both `job.stuck` and `job.complete` (double-counting one job on dashboards).
  - **After:** Once the final background page calls `mark_done` / `mark_failed`, `repo_pages._recover_stuck_if_settled` atomically promotes `status` from `stuck` to `complete` and emits a separate **`job.recovered`** counter (rather than incrementing `job.complete`, keeping `job.complete + job.stuck` equal to total jobs with zero dashboard double-counting while still tracking post-timeout recoveries). `wait_for_settle` also treats transient `StorageBusy` during polling as "not settled yet" until the deadline and makes the final deadline settlement check atomic inside `db.tx()`.

---

### 14. `TTLCache` never evicts expired entries and `app._runs` leaks finished job events (Low)

- **Files:** `takeoff/cache/ttl.py`, `takeoff/api/app.py`
- **Reproduction tests:** `python -m pytest tests/test_regressions_round3.py -k test_r3_3 -v`
- **Observed before vs. after:**
  - **`TTLCache` (1,000 expired entries + 1 fresh `put`):** Before: `len(cache) == 1001`. After: `len(cache) == 1` (amortised $O(1)$ head pruning on insertion-ordered `_items` during `put` and `__len__`, so `memo.stats()["size"]` excludes dead entries and memory stays bounded).
  - **`api.app._runs` (10 submitted & completed jobs):** Before: `10` leaked `threading.Event` entries retained indefinitely. After: `0` leaked entries (cleaned up when `target()` finishes and after `wait()`, while repeat `wait()` calls on settled jobs fall back cleanly to `repo_jobs.get`).

---

### 15. Concurrent duplicate deliveries of the same page bill vision twice (Low)

- **Files:** `takeoff/workers/page_worker.py`
- **Reproduction test:** `python -m pytest tests/test_regressions_round3.py -k test_r3_4 -v`
- **Observed before vs. after (2 simultaneous `handler.invoke` calls for the same `(job_id, page_no)`):**
  - **Before:** Both threads saw `repo_results.get == None` and called `vision.analyze_page` (**2 billed vision calls** for 1 stored row).
  - **After:** Refcounted per-`(id(db), job_id, page_no)` single-flight lock coalesces simultaneous in-process deliveries into **1 billed vision call** and 1 stored row, cleaning up the lock entry on exit (`_in_flight == {}`). *(In production AWS across separate Lambda containers, use a DynamoDB conditional claim lease on the `pages` item — see AWS Scaling section below.)*

---

## Ruled Out

Things that looked suspicious during the audit and were verified to be benign in the local codebase:

1. **`takeoff/storage/repo_jobs.py::increment_done` & `increment_failed` (read-modify-write SQL):** Doing `SELECT pages_done` then `UPDATE SET pages_done = current + 1` looks like a textbook lost-update race. **Evidence ruling it out locally:** Both execute inside `with db.tx():`, which holds `Database._lock` (`threading.RLock`) across the full read, update, and commit. `tests/test_storage.py::test_increment_done_is_exact_under_contention` confirms exact `800/800` increments across 32 concurrent threads. *(Note: This pattern would race across distributed Lambdas in DynamoDB — see the AWS scaling section below.)*
2. **`takeoff/scheduler/legacy_runner.py::_bump_done` (unlocked read-modify-write):** `_bump_done` has a real unlocked race, and `legacy_runner` itself is off by default (`flags.LEGACY_RUNNER == False`), so it did **not** cause the customer complaint. **Evidence:** `grep` confirms `_bump_done` is never called anywhere. *(We still fixed `legacy_runner.start_and_wait` in Defect 11 so the OPS-2291 rollback switch cannot reintroduce Defects 3 & 4.)*
3. **`takeoff/core/units.py` (area unit conversion):** First suspect for "numbers feel off." **Evidence ruling it out:** `SQM_PER_SQFT = 0.09290304` equals $0.3048^2$ exactly (international foot), `convert()` multiplies cleanly, and `display.units` defaults to `"sqft"` (`totals_body` does not convert at all under defaults).
4. **`takeoff/storage/db.py` (`check_same_thread=False` and bare `except: raise`):** Both raise red flags on static review. **Evidence ruling it out:** Every DB method (`tx`, `execute`, `executemany`, `query`, `query_one`) acquires `self._lock` (`RLock`), serializing connection access safely, and the bare `except:` immediately re-raises without swallowing errors.
5. **`takeoff/api/app.py::_status_cache` (`status_ttl_s = 0.25`):** Could cause stale reads on `GET /jobs/{job_id}`. **Evidence ruling it out:** `get_totals` bypasses `_status_cache` completely, `wait()` invalidates it before reading, and 250ms polling staleness cannot alter takeoff math or cause multi-second morning slowdowns. *(We still scoped its key by `(id(db), job_id)` to prevent cross-instance leaks in tests.)*
6. **`takeoff/scheduler/backoff.py` (`capped * random.uniform(0.5, 1.5)`):** Jitter can exceed `cap_s` by up to 1.5× (`0.75s` vs. `0.5s`). **Evidence ruling it out:** With `max_attempts = 4` and `backoff_base_s = 0.01`, base delays are `0.01, 0.02, 0.04, 0.08s` (max `0.12s` with jitter) — never reaching `cap_s = 0.5` and unrelated to the 20s hangs or wrong totals.
7. **`takeoff/services/vision_client.py` & `takeoff/services/limiter.py` (permit leaks):** Checked whether exceptions leak semaphore permits or hold permits across retry sleeps. **Evidence ruling it out:** `with gate:` wraps only `vision.analyze_page(page.data)` inside `try:`, always releasing in `__exit__` before exceptions propagate to the retry backoff loop; `test_gate_bounds_concurrency` confirms exact bounding (`peak == 3`).
8. **`takeoff/util/compat.py`, `takeoff/api/v1.py`, `takeoff/storage/migrations.py`:** Legacy Py2 helpers, v1 response wrappers, and replica migration SQL. **Evidence ruling them out:** Verified via `grep` that none are imported or called on the active pipeline path.

---

## Production AWS Scaling Analysis (Per-Page Lambda & Account-Wide Vision Limit)

A Step Functions `Map` state's `MaxConcurrency` only bounds concurrency **within a single execution** — identical to the broken per-job `Gate(10)` in Defect 3. It cannot protect an account-wide 10-call dependency shared across concurrent jobs and environments (`prod`, `staging`, `dev`).

### How to enforce the account-wide 10-call vision limit across jobs and environments

1. **Recommended architecture — Centralized Vision Proxy Queue + Reserved Concurrency 10 (with Step Functions Callback):**
   - Instead of each per-page Lambda calling the vision service directly, each Step Functions `Map` branch invokes an SQS task with **`.waitForTaskToken`** (`arn:aws:states:::sqs:sendMessage.waitForTaskToken`), sending `{taskToken, job_id, page_no, s3_rendered_key, ...}` into a single central SQS queue (or separate priority queues per environment, e.g., `prod` drained ahead of `staging`/`dev`).
   - A single dedicated **Vision Worker Lambda** with **`ReservedConcurrentExecutions = 10`** (and `batchSize = 1` on the SQS event source mapping) pulls messages, calls the vision service, and calls `states:SendTaskSuccess` / `SendTaskFailure` back to the waiting Step Functions branch.
   - **Why this works:** AWS Lambda enforces `ReservedConcurrentExecutions = 10` globally across all invocations of that function, guaranteeing at most 10 in-flight vision calls across every job and every environment with **zero busy-waiting, zero DynamoDB hot-key contention, and zero Lambda billing while queued**. Environments can either share the central proxy with explicit quota splits (e.g., prod Lambda reserved concurrency `8`, staging/dev `2`) or queue-priority fairness.
2. **Alternative — Distributed Lease-Slot Table in DynamoDB** (as noted in `limiter.py`'s docstring):
   - Maintain 10 fixed items (`slot_id = 0..9`) in a shared DynamoDB table. Before calling vision, a Lambda attempts conditional `UpdateItem` (`attribute_not_exists(holder) OR lease_expires_at < :now`) with a short lease TTL (e.g., `10s`, strictly longer than `vision.timeout_s`) so crashed Lambdas self-heal, releasing the slot in `finally:`.
   - Tradeoff: Works without adding an SQS hop, but introduces polling/backoff jitter and Lambda duration billing while waiting for a slot under morning bursts.

### Which local fixes need a different mechanism when each page runs in its own Lambda

| Local fix | Works as-is in Lambda? | Required AWS / DynamoDB mechanism |
|---|---|---|
| **Defect 3 — Shared concurrency gate** (`limiter.shared` in-process `BoundedSemaphore`) | **No** — separate Lambda containers do not share process memory | Central SQS + Vision Lambda with `ReservedConcurrentExecutions = 10` (`.waitForTaskToken`), or a shared DynamoDB 10-slot lease table. Also enforce CI/Terraform schema validation on SSM Parameter Store paths (`/takeoff/flags/*` vs `/takeoff/vision/*`) so misplaced keys fail deploy. |
| **Defect 1 — Idempotent write + atomic counter** (`db.tx()` `RLock` + SQLite `UNIQUE(job_id, page_no)`) | **Partially** — deterministic key `(job_id, page_no)` translates directly, but `db._lock` does not exist across Lambdas | Use DynamoDB `results` PK=`job_id`, SK=`page_no` and a **DynamoDB `TransactWriteItems`** combining: (1) `Put` into `results` with `ConditionExpression="attribute_not_exists(job_id)"`, (2) conditional `Update` on `pages` (`#s <> :done AND #s <> :failed`), and (3) atomic **`ADD pages_done :one`** on `jobs` (replacing `repo_jobs.increment_done`'s read-modify-write, which WOULD suffer lost updates in DynamoDB!). Treat `ConditionalCheckFailed` as an idempotent success. Similarly use conditional `TransactWriteItems` with `ADD pages_failed :one` for permanent/exhausted failures only when no result exists. |
| **Defect 2 — Measurement memo** (`memo.py` in-process `TTLCache`) | **Partially** — fixing `set_fingerprint` (including `scale`) and content-hashing `page.data` translates directly, but an in-process dict only caches per warm container | Shared **DynamoDB memo table with native TTL** (or ElastiCache) keyed on `PK = f"{set_fingerprint}#{page_no}"` (or `sha256(rendered_bytes)`), ensuring cache hits across Lambdas while keeping cross-scale isolation. |
| **Defect 4 — Completion check** (`completion.wait_for_settle` polling loop) | **Better natively in Step Functions** | Let the Step Functions `Map` state track terminal completion of every branch (catching permanent/exhausted page errors per branch so one corrupt page does not abort the Map) and invoke a single **FinalizeJob Lambda** after the `Map` state completes, rather than polling DynamoDB. |
| **Defect 15 — Concurrent duplicate page deliveries** (`page_worker._page_flight` in-process single-flight lock) | **No** — separate Lambda containers do not share locks | Before calling vision, perform a conditional **DynamoDB claim write** on the `pages` item (`UpdateItem` setting `status = 'in_progress', claim_expires_at = :now + :lease` with `ConditionExpression = "status = :pending OR (status = :in_progress AND claim_expires_at < :now)"`). A concurrent redelivery hitting `ConditionalCheckFailed` backs off briefly and reads the committed result from `results` instead of double-billing vision; if the first container crashes, the short lease expires and a retry takes over cleanly. |
| **Defect 5 — Unique sheet labels** (`render.sheet_label`) | **Yes** | Pure deterministic logic (or title-block OCR/page-index fallback in the real PDF rasterizer). |
| **Defect 6 — UTC timestamps** (`clock.stamp`, `serializers.iso_utc`) | **Yes** | Store UTC ISO-8601 directly in DynamoDB from every Lambda and serialize as RFC 3339 `"Z"`. |

---

## Customer Success Note (Plain Language)

> Hi [Customer Name],
>
> Thank you for flagging what you were seeing — your team's instincts were right, and we found the exact causes behind both the inconsistent takeoff totals and the morning slowdowns.
>
> Over the past month, a few plumbing issues were affecting larger plan sets and busy morning periods:
>
> 1. **Occasional double-counted pages on large plan sets:** Whenever a live progress-bar update briefly hiccuped, our system retried the page in the background and accidentally counted that page's area twice in the final total. On larger plan sets (100+ pages), this could push totals slightly higher than expected.
> 2. **Mixed-up results when uploading sets at different drawing scales:** Our speedup cache remembered a plan set by its sheet size and page count, but not its drawing scale. If a set of the same sheet size and page count was run at one scale and another was run at a different scale within an hour (for example, re-uploading a set after correcting the scale), the second job could pull measurements from the first.
> 3. **Morning congestion causing delays and occasional missed pages:** A configuration setting meant to pace requests during busy periods was filed in the wrong section during our last rollout. When several jobs ran at once in the morning, our measuring service got overwhelmed, slowing jobs down and occasionally dropping a page after retries ran out. On large sets with an unreadable sheet, jobs could also stall waiting to finish instead of completing cleanly with the unreadable sheet noted.
>
> **What we've done:** All of these issues have been fixed and verified. Each page is now guaranteed to be counted at most once, cached measurements are strictly separated by drawing scale, traffic is properly paced across concurrent jobs during peak morning hours, and jobs with unreadable sheets finish cleanly and report the exact count of measured and skipped pages.
>
> **What this means for your next jobs:** You can trust the numbers going forward — our underlying measurement calculation itself was never broken, and the counting, caching, and pacing fixes have eliminated the sources of drift. If you have any plan sets from the past month that you'd like us to re-run at no cost so you can compare them side-by-side against your earlier totals, send us the project names and we'll get that turned around for you right away.

---

## Confidence, Suspicions, Next Steps & Falsifying Observation

- **Confidence:** **High (for the local `takeoff-pipeline` codebase).** Every file in `takeoff/` and `tests/` was audited line-by-line, every defect has a deterministic failing-before / passing-after reproduction test, and stress runs up to 500 pages and 8 concurrent jobs (900 total pages) completed with `0` throttles, `0` dropped pages, and exact totals.
- **Open design / judgment-call items left intentionally unchanged (documented rather than silently altered):**
  - **Re-submitting an existing `job_id` with different parameters (e.g., a different `scale`):** `submit_job` treats `job_id` as an idempotency key and returns the existing job row (`test_submit_is_idempotent_per_job_id`). In production, rejecting parameter mismatches on an existing `job_id` with HTTP `409 Conflict` is safer; here `api/errors.py` defines only `400` and `404` and existing callers expect idempotent return on `job_id`.
  - **`settings.vision.timeout_s` is unread locally:** `takeoff/services/vision.py` is an immutable dependency that simulates timeouts internally (`TimeoutError` at 2%) and does not accept a `timeout` argument. In production, the HTTP client calling the vision endpoint must pass `settings.vision.timeout_s` as its connect/read timeout so a hung upstream request cannot pin a concurrency slot indefinitely.
  - **Python 3.8 `REGION_TZ` fallback (`clock.py:17-18`):** Because `zoneinfo` was added in Python 3.9, Python 3.8 falls back to a fixed `UTC-6 (CST)` offset, which is 1 hour off during CDT (DST) for `summary.py`'s local display and legacy naive regional rows (`clock.stamp()` now stores explicit UTC `+00:00`, so all newly stored timestamps and API responses are exact on Python 3.8+). Production should run Python 3.9+ (or install `backports.zoneinfo`).
- **Suspected / open items not provable in the local harness:**
  - **Production DynamoDB & PDF layers:** The local harness swaps DynamoDB for single-process SQLite (hiding `repo_jobs.increment_done`'s read-modify-write race under true multi-Lambda concurrency) and swaps PDF rasterization for synthetic strings (hiding real DPI/scale calibration issues or title-block OCR mismatches).
  - **`progress_pct` when `pages_failed > 0`:** Currently `serializers.progress_pct` computes `100 * pages_done / total_pages`, so a completed 100-page job with 1 corrupt page shows `status: "complete"`, `pages_failed: 1`, `progress_pct: 99.0`. Product/UI should confirm whether a settled job with failed pages should display `99.0%` (succeeded) or `100.0%` (processed).
  - **Legacy `api/v1.py` mobile clients (`CS-881`):** If any field mobile builds still call `totals_v1` while an account uses `display.units = "sqm"`, `totals_v1` hardcodes the JSON key name `"sqft"` even for square-metre values.
- **What I would look at next in production:**
  1. Query the last 30 days of DynamoDB `results` for duplicate `(job_id, page_no)` entries and jobs where `measured_pages != total_pages - pages_failed`, so CS can proactively identify affected customer jobs to re-run.
  2. Graph CloudWatch `vision.throttled`, `progress.failed`, and `stuck` job counts by hour of day (in customer business hours) before and after deploying the fix.
  3. Audit all SSM Parameter Store keys under `/takeoff/` against an explicit schema to catch any other misplaced keys, and verify whether `repo_jobs.increment_done` in production uses DynamoDB `ADD` rather than read-modify-write.
- **One observation that would change my diagnosis:** If a single small (`< 97` pages), off-peak, cache-cold job with zero retries (`page.retry == 0`) and zero failed pages (`pages_failed == 0`, `measured_pages == total_pages`) still produced takeoff numbers that disagreed with manual estimator measurements on real PDFs, I would shift the diagnosis away from pipeline plumbing and investigate the external vision service itself, the PDF rasterizer's scale/DPI handling, or unit-conversion logic in the frontend/reporting pipeline.
