"""
workers/fullscan.py — Full scan worker (Phase 6).

Reads companies from the poll:fullscan ZSET (score-ascending = most-overdue
first) and performs a comprehensive scan of every job page, using a per-company
Bloom filter to efficiently skip job IDs already seen during adaptive polling.

─── Architecture ─────────────────────────────────────────────────────────────

    scheduler._schedule_full_scan()
        → ZADD poll:fullscan {company: now + 300}   ← Rule 3 buffer
    [this worker]
        → ZPOPMIN poll:fullscan  (score-ascending = most overdue first)
        → SET fullscan:lock:{company} NX (no TTL)    ← exclusive lease, deleted by the scheduler reaper/sweep_inflight when the owner is gone
        → Resume from checkpoint if full_scan_interrupted=TRUE
        → Page-by-page: Bloom filter → save pending_detail → detail queue
        → On pause: checkpoint + re-queue immediately (score=now-1)
        → On complete: refresh Bloom filter TTL + update DB + reschedule

─── Two-tier detail queue ────────────────────────────────────────────────────

    Full scan jobs → queue:detail:fullscan   (low priority, Tier 2)
    detail_worker drains queue:detail:adaptive FIRST (BRPOP priority)

─── Bloom filter pair ────────────────────────────────────────────────────────

    OLD bloom  bloom:fullscan:{company}      — authoritative (last completed scan)
    NEW bloom  bloom:fullscan:new:{company}  — being built this cycle
    Fallback   bloom:fallback:{company}      — Redis SET if RedisBloom unavailable
    TTL = FULLSCAN_BLOOM_TTL (default 7 days; a multiple of the fullscan interval)

    OLD bloom: read-only during the scan.  It is the "already handled" GATE: a hit means
    the job is skipped entirely (no date/title work, no DB insert, no queue).  It is also
    the adaptive scan's stop test (only the stop test; adaptive's new/known decision is the DB).

    NEW bloom: EVERY valid fetched job ID is added whatever its outcome (queued, date-stale,
    title/location-rejected, already handled), except payload-build failures which must retry.
    Closed/filled jobs fall out naturally — they are no longer fetched.  Sized from the fetched
    board (capacity = fetched count); scalable, no hard cap, no headroom.

    Per-job order: OLD bloom / adaptive_seen -> date (reliable listing dates only) ->
    title+location -> save_pending_detail.  adaptive_seen is deleted when the fullscan FINISHES.

    On completion: one RENAME promotes NEW over OLD (also after an incomplete fetch: a job
                   missing from the bloom is just re-evaluated next scan).  Not for an
                   unusable ATS config (STOP_NO_CONFIG): both stay, no adaptive bootstrap.
    On resume:    both keys are preserved; NEW bloom provides intra-scan dedup
                   so jobs queued before the pause are not re-queued.

─── Order for a new company ──────────────────────────────────────────────────

    One rule: first fullscan, and only then adaptive polling.  A fullscan never
    waits for or triggers an adaptive poll (the former adaptive-first "Rule 4" is gone).

─── Pause / resume ───────────────────────────────────────────────────────────

    Pause is detected by polling r.exists(db:maintenance) between page chunks.
    On pipeline:pause channel message (set by nightly cron via redis_signal.py):
        1. Finish current page chunk
        2. Write checkpoint: full_scan_interrupted=TRUE, interrupted_at_page=N
        3. ZADD poll:fullscan score=now-1  (immediately re-due on resume)
        4. Release lock + clear heartbeat

    On resume: fullscan dispatch picks up the company again (score <= now),
    restores the Bloom filter state, and continues processing — jobs already
    in the Bloom filter are skipped, ensuring no duplicate queue pushes.

─── No early exit ───────────────────────────────────────────────────────────

    A fullscan always fetches and gates the whole board (it is the safety net for adaptive's
    heuristic early exit).  fetch_jobs() returns all pages at once; the board is processed in
    FULLSCAN_CHUNK_SIZE chunks only so pause / shutdown can be honoured between them.

─── Usage ────────────────────────────────────────────────────────────────────

    python -m workers.fullscan          # run forever
    python -m workers.fullscan --once   # process one company then exit
    python -m workers.fullscan --skip-lock  # bypass lock (dev/debug only)

─── Architecture doc reference ───────────────────────────────────────────────

    Section 9  — Full scan (Tier 2)
    Section 11 — Smart early exit (sorted platforms only)
    Section 15 — Redis key reference (bloom:fullscan:*, fullscan:lock:*)
    Section 18 — Checkpoint / resume on pause
"""

import copy
import json
import os
import socket
import redis.exceptions
import sys
import time
from datetime import datetime, timezone
try:
    from zoneinfo import ZoneInfo
except ImportError:
    from backports.zoneinfo import ZoneInfo
from typing import Optional

from logger import get_logger
from workers.digest_counts import record_fullscan_counts
from config import (
    REDIS_POLL_ADAPTIVE,
    REDIS_POLL_FULLSCAN,
    REDIS_DETAIL_FULLSCAN,
    REDIS_FEED_VERIFY_PREFIX,
    JOBVITE_FEED_VERIFY_INTERVAL_H,
    REDIS_DB_MAINTENANCE,
    REDIS_INFLIGHT_FULLSCAN,
    REDIS_INFLIGHT_FULLSCAN_DC_PREFIX,
    REDIS_INFLIGHT_MSG_PREFIX,
    WORKER_CURRENT_JOB_FULLSCAN_PREFIX,
    WORKER_CURRENT_JOB_FULLSCAN_TTL,
    WORKER_BLOCK_SECS,
    SCHEDULER_FULL_SCAN_INTERVAL_S,
    SCHEDULER_FULL_SCAN_BUFFER_S,
    SCHEDULER_HEARTBEAT_TTL,
    FULLSCAN_BLOOM_TTL,
    FULLSCAN_BLOOM_ERROR_RATE,
    FULLSCAN_CHUNK_SIZE,
    REDIS_ADAPTIVE_SEEN_PREFIX,
    # Stream-based delivery (two-layer scheduler redesign)
    REDIS_STREAM_FULLSCAN,
    STREAM_CONSUMER_GROUP,
    STREAM_BLOCK_MS,
    WARMING_POLLS_COUNT,
    REDIS_FULLSCAN_PARTIAL_PREFIX,
    FULLSCAN_PARTIAL_MAX_RETRIES,
    FULLSCAN_PARTIAL_RETRY_TTL_S,
)
from workers.redis_client import get_redis, ping
from workers.heartbeat import BusyMeter, Heartbeat
from workers.queue_stamp import count_arrival
from workers import company_load, progress
from workers.scheduler import (
    set_heartbeat, clear_heartbeat, set_progress, clear_reaped,
    _pick_schedule_time, _next_digest_deadline, _atomic_schedule,
)
from workers.paginator import estimate_scan_depth
from jobs.ats_detector import get_ats_module
from jobs.ats.registry import detail_key_present, get_config, parse_slug, should_fetch_detail
from jobs.ats.avature import IncompleteSearchError
from jobs.ats.fetch_report import STOP_EMPTY_PAGE, STOP_NO_CONFIG, STOP_REQUEST_FAILED, FetchReport, report_of
from db.scan_health import SOURCE_FULLSCAN, annotate_latest, record_scan
from workers.http_client import CeilingExceeded
from jobs.job_filter import filter_jobs, filter_jobs_title_only, passes_listing_date
from db.db import init_db, get_conn
from db.job_monitor import (
    get_company_row,
    is_company_row_active,
    save_pending_detail,
)

logger = get_logger(__name__)

# Identity of THIS worker process.  The module is preloaded by the scheduler's forkserver, so
# a PID taken at import time is the fork-server's; run_worker() calls _init_identity() to
# re-derive both from the real worker PID before the lock, heartbeat or consumer are used
# (the heartbeat key worker:alive:fullscan_worker:{host}:{pid} and the lock owner must match).
WORKER_ID      = f"{socket.gethostname()}:{os.getpid()}"
_CONSUMER_NAME = f"worker-{socket.gethostname()}-{os.getpid()}"


def _init_identity() -> None:
    """Set WORKER_ID / _CONSUMER_NAME from the current (worker) process PID."""
    global WORKER_ID, _CONSUMER_NAME
    WORKER_ID      = f"{socket.gethostname()}:{os.getpid()}"
    _CONSUMER_NAME = f"worker-{socket.gethostname()}-{os.getpid()}"

# Shared EMA alpha for fullscan duration: used in _complete_fullscan_db,
# _run_fullscan, and the deadline guard in _pick_schedule_time.
_EMA_ALPHA = 0.3

# Conservative seed for avg_fullscan_duration_s on first scan.
# Matches db/schema.py DEFAULT 1800.0 — overwritten after first real scan.
_AVG_DURATION_SEED = 1800.0

# FULLSCAN_CHUNK_SIZE (jobs processed between pause / shutdown checks) lives in
# config.py (env FULLSCAN_CHUNK_SIZE, default 50).

# Seconds to wait between pause-polling loops
FULLSCAN_PAUSE_POLL_SECS = 10


# ─────────────────────────────────────────
# BLOOM FILTER ABSTRACTION
# ─────────────────────────────────────────

class _BloomPair:
    """
    Two-key Bloom filter pair for per-company full scan (Section 9 / 13).

    OLD key (bloom:fullscan:{company}):
        State from the last scan (replaced by one RENAME at the end).  Read-only
        during the current scan — a hit means the job is already handled (no date/
        title work, no DB insert).  Adaptive scan also uses it (OR adaptive_seen)
        as the seen-check of its early-exit gate (workers/paginator.EarlyExitGate).

    NEW key (bloom:fullscan:new:{company}):
        Being built fresh during the current scan.  ALL currently active job
        IDs are added to it regardless of whether they were known.  On scan
        completion it is promoted to OLD so closed/filled jobs fall out
        naturally (they were not fetched → not in NEW → absent next cycle).

    Resume behaviour (interrupted scan):
        OLD key: still present — continues to serve as DB-skip reference.
        NEW key: partially built — new_exists() used for intra-scan dedup so
                 jobs processed before the pause are not re-queued.

    RedisBloom / SET fallback:
        Uses BF.* commands when available; falls back to SADD/SISMEMBER on
        TTL'd keys (bloom:fallback:{company} / bloom:fallback:new:{company}).
        The fallback is exact-match (no false positives) but uses more memory.
    """

    # NEW bloom needs a slightly longer TTL than OLD so it survives slow scans.
    _NEW_TTL = FULLSCAN_BLOOM_TTL + 3600   # OLD TTL + 1h

    def __init__(self, r, company: str):
        self.r        = r
        self._old_bf  = f"bloom:fullscan:{company}"
        self._new_bf  = f"bloom:fullscan:new:{company}"
        self._old_fb  = f"bloom:fallback:{company}"
        self._new_fb  = f"bloom:fallback:new:{company}"
        self._use_bf: Optional[bool] = None

    # ── RedisBloom probe ──────────────────────────────────────────────────────

    def _probe(self) -> bool:
        """Detect RedisBloom availability (cached after first call)."""
        if self._use_bf is not None:
            return self._use_bf
        try:
            self.r.execute_command("BF.EXISTS", self._old_bf, "_probe_")
            self._use_bf = True
        except Exception:
            self._use_bf = False
            logger.debug("bloom: RedisBloom unavailable — using SET fallback")
        return self._use_bf

    # ── OLD bloom reads ───────────────────────────────────────────────────────

    def old_exists(self, job_id: str) -> bool:
        """True if job_id was in the last completed full scan (old bloom)."""
        if self._probe():
            try:
                return bool(
                    self.r.execute_command("BF.EXISTS", self._old_bf, job_id)
                )
            except Exception:
                self._use_bf = False
        return bool(self.r.sismember(self._old_fb, job_id))

    def old_present(self) -> bool:
        """True when an OLD bloom exists at all (a completed fullscan left one); BF.EXISTS on a missing key just says 0."""
        return bool(self.r.exists(self._old_bf)) or bool(self.r.exists(self._old_fb))

    def old_exists_fn(self):
        """Return the old-bloom membership check, usable as a seen-check for the early-exit gate."""
        return self.old_exists

    # ── NEW bloom reads + writes ──────────────────────────────────────────────

    def new_exists(self, job_id: str) -> bool:
        """True if job_id was already processed in this scan cycle (new bloom)."""
        if self._probe():
            try:
                return bool(
                    self.r.execute_command("BF.EXISTS", self._new_bf, job_id)
                )
            except Exception:
                self._use_bf = False
        return bool(self.r.sismember(self._new_fb, job_id))

    def new_add(self, job_id: str) -> None:
        """Add job_id to the NEW bloom (call for EVERY fetched job ID)."""
        if self._probe():
            try:
                self.r.execute_command("BF.ADD", self._new_bf, job_id)
                return
            except Exception:
                self._use_bf = False
        self.r.sadd(self._new_fb, job_id)

    # ── Lifecycle ─────────────────────────────────────────────────────────────

    def prepare_fresh(self) -> None:
        """
        Prepare for a FRESH full scan (not a resume).

        Keeps OLD key as-is (the "already handled" gate for this scan cycle).
        Wipes NEW key; reserve() creates it once the board size is known.
        """
        self.r.delete(self._new_bf)
        self.r.delete(self._new_fb)

    def reserve(self, fetched_count: int) -> None:
        """
        Create the NEW bloom sized from this scan's fetched board (no hard cap).

        capacity = number of jobs fetched (BF.RESERVE needs at least 1). RedisBloom filters created by
        BF.RESERVE are scalable, so no headroom is needed. Skipped when the NEW key already exists (resume).
        """
        capacity = max(1, fetched_count)
        if self._probe():
            try:
                if not self.r.exists(self._new_bf):
                    self.r.execute_command(
                        "BF.RESERVE",
                        self._new_bf,
                        str(FULLSCAN_BLOOM_ERROR_RATE),
                        str(capacity),
                    )
            except Exception:
                pass  # BF.RESERVE failed — BF.ADD will auto-create
        self.r.expire(self._new_bf, self._NEW_TTL)
        self.r.expire(self._new_fb, self._NEW_TTL)

    def prepare_resume(self) -> None:
        """
        Prepare for a RESUMED scan (after pause checkpoint).

        Both OLD and NEW keys are still present; extend TTL so they don't
        expire during a long-running resumed scan.
        """
        self.r.expire(self._old_bf, FULLSCAN_BLOOM_TTL)
        self.r.expire(self._old_fb, FULLSCAN_BLOOM_TTL)
        self.r.expire(self._new_bf, self._NEW_TTL)
        self.r.expire(self._new_fb, self._NEW_TTL)
        logger.debug(
            "bloom: resume — OLD=%s NEW=%s TTLs extended",
            self._old_bf, self._new_bf,
        )

    def finalize(self) -> None:
        """
        Promote NEW bloom → OLD after a COMPLETE fetch.

        One RENAME per key: Redis RENAME replaces the destination atomically, so there is no moment
        with no OLD bloom (the old DEL-then-RENAME left a crash window). If the NEW key does not
        exist (empty board, or the other implementation was in use) the matching OLD key is dropped.
        The promoted OLD bloom is the fullscan's gate next cycle and the adaptive scan's stop test.
        """
        for new_key, old_key in ((self._new_bf, self._old_bf), (self._new_fb, self._old_fb)):
            try:
                self.r.rename(new_key, old_key)
                self.r.expire(old_key, FULLSCAN_BLOOM_TTL)
            except redis.exceptions.ResponseError:
                # no such key: nothing was built under this implementation
                self.r.delete(old_key)


# ─────────────────────────────────────────
# REDIS HELPERS
# ─────────────────────────────────────────

def _is_paused(r) -> bool:
    """
    Return True if the nightly maintenance window is active.

    Checks db:maintenance key — set by redis_signal.py cmd_pause()
    and cleared by cmd_resume(). No TTL (must be explicitly cleared).
    """
    return bool(r.exists(REDIS_DB_MAINTENANCE))


def _acquire_lock(company: str, r) -> bool:
    """
    Acquire exclusive full-scan lock for company.

    Uses SET NX to prevent two fullscan workers from scanning the same
    company simultaneously (possible if worker restarts or two processes run).
    The lock has no TTL: it is a lease held while the owner works, and the
    scheduler's reaper / sweep_inflight delete it when the owner is gone.

    Returns True if lock acquired, False if already held.
    """
    key = f"fullscan:lock:{company}"
    return bool(
        r.set(key, WORKER_ID, nx=True)
    )


def _release_lock(company: str, r) -> None:
    """Release the fullscan lock (only if we hold it)."""
    key = f"fullscan:lock:{company}"
    # Only delete if our worker_id holds the lock (safe-delete).
    # r.get() may return bytes (redis-py without decode_responses) or str —
    # normalise to str before comparing with the WORKER_ID str constant.
    current = r.get(key)
    if isinstance(current, (bytes, bytearray)):
        current = current.decode()
    if current == WORKER_ID:
        r.delete(key)


def _partial_retry_allowed(r, company: str) -> bool:
    """
    Count one more request_failed fetch for `company`; True while it is within FULLSCAN_PARTIAL_MAX_RETRIES.
    Past the budget the scan completes with its incomplete verdict instead of retrying hourly forever.
    A Redis failure allows the retry (the previous behaviour).
    """
    key = f"{REDIS_FULLSCAN_PARTIAL_PREFIX}:{company}"
    try:
        n = int(r.incr(key))
        r.expire(key, FULLSCAN_PARTIAL_RETRY_TTL_S)
    except Exception as exc:
        logger.warning("fullscan partial-retry counter failed for %s: %s", company, exc)
        return True
    if n > FULLSCAN_PARTIAL_MAX_RETRIES:
        logger.warning("fullscan %s: request_failed %d times in a row — completing with incomplete verdict", company, n)
        return False
    return True


def _clear_partial_retries(r, company: str) -> None:
    """Reset the request_failed retry counter after a scan completes."""
    try:
        r.delete(f"{REDIS_FULLSCAN_PARTIAL_PREFIX}:{company}")
    except Exception as exc:
        logger.warning("fullscan partial-retry counter clear failed for %s: %s", company, exc)


# ─────────────────────────────────────────
# STREAM CONSUMER GROUP INIT
# ─────────────────────────────────────────

def _ensure_consumer_group(r) -> None:
    """
    Ensure the consumer group exists for stream:fullscan (idempotent).

    Uses id='$' so only NEW messages are delivered — never replays history.
    BUSYGROUP means the group already exists; safe to ignore.
    MKSTREAM creates the stream key if it doesn't exist yet.
    """
    try:
        r.xgroup_create(
            REDIS_STREAM_FULLSCAN, STREAM_CONSUMER_GROUP,
            id="$", mkstream=True,
        )
    except Exception as exc:
        if "BUSYGROUP" not in str(exc):
            logger.warning("fullscan: xgroup_create error: %s", exc)
            raise


# ─────────────────────────────────────────
# WARMING BOOTSTRAP (first full scan)
# ─────────────────────────────────────────

def _bootstrap_warming_adaptive(company: str, r) -> None:
    """
    Bootstrap a brand-new company into the WARMING lifecycle.

    Called after the FIRST successful full scan completes
    (detected by last_poll_at IS NULL before the scan).

    Steps:
        1. Read initial_slot_offset_s from DB (set at registration time).
           Falls back to slot_offset(company_id) for legacy rows without it.
        2. first_poll_at = now + initial_slot_offset_s.
           This spreads new companies across the next 24 h window from the
           moment of their first scan — no midnight anchoring, no daily wave.
        3. Write warming_polls_remaining = WARMING_POLLS_COUNT to DB.
        4. ZADD company to poll:adaptive at first_poll_at.
    """
    from workers.slot import slot_offset

    now_ts = time.time()

    # Fetch initial_slot_offset_s from DB
    conn = get_conn()
    try:
        row = conn.execute("""
            SELECT id, initial_slot_offset_s, warming_polls_remaining, next_poll_at
            FROM company_poll_stats
            WHERE company = %s
        """, (company,)).fetchone()
    finally:
        conn.close()

    # Already bootstrapped (warming counter set, or a pending adaptive entry):
    # keep the existing schedule and counter. last_poll_at stays NULL until the
    # first adaptive scan completes, so a later fullscan would otherwise reset them.
    pending = r.zscore(REDIS_POLL_ADAPTIVE, company) is not None
    if (row and row["warming_polls_remaining"] is not None) or pending:
        # A previous bootstrap committed the DB counter but died before the ZADD:
        # restore the persisted schedule, unless it is queued or an adaptive scan is in flight.
        next_at = row["next_poll_at"] if row and row["warming_polls_remaining"] is not None else None
        if (next_at is not None and not pending
                and not r.exists(f"{REDIS_INFLIGHT_MSG_PREFIX}:scan:{company}")):
            # next_poll_at is a naive-local TIMESTAMP (same as scheduler.py's write and
            # rebuild.py's .timestamp() read), so .timestamp() here is correct as is.
            r.zadd(REDIS_POLL_ADAPTIVE, {company: next_at.timestamp()}, nx=True)
            logger.info("fullscan: WARMING bootstrap for %r — restored adaptive schedule from next_poll_at", company)
            return
        logger.info("fullscan: WARMING bootstrap for %r skipped — adaptive schedule already pending", company)
        return

    if row and row["initial_slot_offset_s"] is not None:
        offset_s = int(row["initial_slot_offset_s"])
    elif row:
        # Legacy row — derive offset from company_poll_stats.id
        offset_s = slot_offset(row["id"])
        logger.debug(
            "_bootstrap_warming_adaptive: %r has no initial_slot_offset_s — "
            "using slot_offset(id=%d) = %ds",
            company, row["id"], offset_s,
        )
    else:
        offset_s = slot_offset(company)   # fallback: hash of company name

    # Spread across the next 24 h from now — always in the future.
    first_poll_at = now_ts + offset_s
    first_poll_dt = datetime.fromtimestamp(first_poll_at)   # naive local, like scheduler.py / rebuild.py

    conn = get_conn()
    try:
        conn.execute("""
            UPDATE company_poll_stats
            SET warming_polls_remaining = %s,
                next_poll_at            = %s,
                updated_at              = CURRENT_TIMESTAMP
            WHERE company = %s
        """, (WARMING_POLLS_COUNT, first_poll_dt, company))
        conn.commit()
    finally:
        conn.close()

    r.zadd(REDIS_POLL_ADAPTIVE, {company: first_poll_at})

    logger.info(
        "fullscan: WARMING bootstrap for %r — "
        "warming_polls=%d first_poll_in=%.1fh (offset=%ds)",
        company, WARMING_POLLS_COUNT,
        offset_s / 3600,
        offset_s,
    )


# ─────────────────────────────────────────
# DB HELPERS (fullscan-specific)
# ─────────────────────────────────────────

def _get_fullscan_state(company: str) -> dict:
    """
    Fetch fullscan-relevant columns from company_poll_stats.

    Returns dict with keys:
        full_scan_interrupted    bool
        interrupted_at_page      int | None
        full_scan_interval_s     int
        last_poll_at             datetime | None   (None = never adaptive-polled = first fullscan)
        last_full_scan_at        datetime | None
        avg_fullscan_duration_s  float             (EMA of past scan durations)
    Returns empty dict if company not in company_poll_stats yet.
    """
    conn = get_conn()
    try:
        row = conn.execute("""
            SELECT full_scan_interrupted, interrupted_at_page,
                   full_scan_interval_s, last_poll_at, last_full_scan_at,
                   avg_fullscan_duration_s
            FROM company_poll_stats
            WHERE company = %s
        """, (company,)).fetchone()
        if not row:
            return {}
        return {
            "full_scan_interrupted":   bool(row["full_scan_interrupted"]),
            "interrupted_at_page":     row["interrupted_at_page"],
            "full_scan_interval_s":    row["full_scan_interval_s"] or SCHEDULER_FULL_SCAN_INTERVAL_S,
            "last_poll_at":            row["last_poll_at"],
            "last_full_scan_at":       row["last_full_scan_at"],
            "avg_fullscan_duration_s": float(row["avg_fullscan_duration_s"] or _AVG_DURATION_SEED),
        }
    finally:
        conn.close()


def _write_checkpoint(company: str, page_num: int) -> None:
    """
    Persist a pause checkpoint to company_poll_stats.

    Marks full_scan_interrupted=TRUE and records the current page so we
    have accurate stats on resume. The Bloom filter is the real resume
    state — this checkpoint is for DB integrity and observability.
    """
    conn = get_conn()
    try:
        conn.execute("""
            UPDATE company_poll_stats SET
                full_scan_interrupted = TRUE,
                interrupted_at_page   = %s,
                interrupted_at        = NOW(),
                updated_at            = NOW()
            WHERE company = %s
        """, (page_num, company))
        conn.commit()
    finally:
        conn.close()


def _complete_fullscan_db(
    company: str,
    platform: str,
    new_jobs: int,
    interval_s: int,
    duration_s: float,
    prev_avg_duration_s: float = _AVG_DURATION_SEED,
    next_scan_ts: float = 0.0,
    keep_checkpoint: bool = False,
) -> bool:
    """
    Update company_poll_stats on successful full scan completion.

    Sets last_full_scan_at, next_full_scan_at, clears interrupted flag,
    increments total_new_jobs, and updates the scan duration EMA.

    keep_checkpoint: leave full_scan_interrupted and the page checkpoint of an
        existing row as they are (a run that fetched nothing must not make the
        next scan start fresh and wipe the partial NEW bloom).

    next_scan_ts: exact Unix timestamp written to Redis by _atomic_schedule.
        When provided (non-zero), it is persisted directly so the DB and Redis
        ZSET agree on the scheduled time.  If omitted, falls back to
        NOW() + interval_s seconds (legacy behaviour).

    EMA formula (alpha=0.3):
        new_avg = 0.3 * duration_s + 0.7 * prev_avg_duration_s

    The EMA is read by _pick_schedule_time() to skip gap midpoints where
        midpoint + avg_fullscan_duration_s >= next 7 AM deadline
    ensuring every scheduled scan can finish before the daily digest.
    """
    new_avg = _EMA_ALPHA * duration_s + (1 - _EMA_ALPHA) * prev_avg_duration_s

    conn = get_conn()
    try:
        # Two fully-static SQL branches — no f-string — to avoid S608 linting.
        # next_scan_ts is either an exact Redis-scheduled Unix timestamp (preferred)
        # or 0 (fall back to NOW()+interval for legacy/test callers).
        if next_scan_ts:
            _sql = """
            INSERT INTO company_poll_stats
                (company, ats_platform, last_full_scan_at, next_full_scan_at,
                 full_scan_interrupted, interrupted_at_page, interrupted_at,
                 total_new_jobs, last_fullscan_duration_s, avg_fullscan_duration_s,
                 updated_at)
            VALUES
                (%s, %s, NOW(), to_timestamp(%s::double precision),
                 FALSE, NULL, NULL,
                 %s, %s, %s,
                 NOW())
            ON CONFLICT (company) DO UPDATE SET
                ats_platform             = EXCLUDED.ats_platform,
                last_full_scan_at        = NOW(),
                next_full_scan_at        = to_timestamp(%s::double precision),
                total_new_jobs           = COALESCE(company_poll_stats.total_new_jobs, 0) + %s,
                last_fullscan_duration_s = %s,
                avg_fullscan_duration_s  = %s,
                full_scan_interrupted    = CASE WHEN %s THEN company_poll_stats.full_scan_interrupted
                                                ELSE FALSE END,
                interrupted_at_page      = CASE WHEN %s THEN company_poll_stats.interrupted_at_page END,
                interrupted_at           = CASE WHEN %s THEN company_poll_stats.interrupted_at END,
                updated_at               = NOW()
            """
            _params = (company, platform, next_scan_ts, new_jobs, int(duration_s), new_avg,
                       next_scan_ts, new_jobs, int(duration_s), new_avg,
                       keep_checkpoint, keep_checkpoint, keep_checkpoint)
        else:
            _sql = """
            INSERT INTO company_poll_stats
                (company, ats_platform, last_full_scan_at, next_full_scan_at,
                 full_scan_interrupted, interrupted_at_page, interrupted_at,
                 total_new_jobs, last_fullscan_duration_s, avg_fullscan_duration_s,
                 updated_at)
            VALUES
                (%s, %s, NOW(), NOW() + (%s * INTERVAL '1 second'),
                 FALSE, NULL, NULL,
                 %s, %s, %s,
                 NOW())
            ON CONFLICT (company) DO UPDATE SET
                ats_platform             = EXCLUDED.ats_platform,
                last_full_scan_at        = NOW(),
                next_full_scan_at        = NOW() + (%s * INTERVAL '1 second'),
                total_new_jobs           = COALESCE(company_poll_stats.total_new_jobs, 0) + %s,
                last_fullscan_duration_s = %s,
                avg_fullscan_duration_s  = %s,
                full_scan_interrupted    = CASE WHEN %s THEN company_poll_stats.full_scan_interrupted
                                                ELSE FALSE END,
                interrupted_at_page      = CASE WHEN %s THEN company_poll_stats.interrupted_at_page END,
                interrupted_at           = CASE WHEN %s THEN company_poll_stats.interrupted_at END,
                updated_at               = NOW()
            """
            _params = (company, platform, interval_s, new_jobs, int(duration_s), new_avg,
                       interval_s, new_jobs, int(duration_s), new_avg,
                       keep_checkpoint, keep_checkpoint, keep_checkpoint)

        conn.execute(_sql, _params)
        conn.commit()
        return True
    except Exception as exc:
        logger.error(
            "fullscan: _complete_fullscan_db failed for %r: %s",
            company, exc, exc_info=True,
        )
        conn.rollback()
        return False
    finally:
        conn.close()


# ─────────────────────────────────────────
# DETAIL QUEUE PAYLOAD BUILDER
# ─────────────────────────────────────────

def _build_detail_payload(
    company: str,
    platform: str,
    job: dict,
    slug_info,
) -> dict:
    """
    Build the payload pushed to queue:detail:fullscan.

    Mirrors scan_worker._build_detail_payload() but marks found_by as
    'tier2_fullscan' so detail_worker and the digest can attribute the
    discovery correctly.
    """
    payload = {
        "company":      company,
        "ats_platform": platform,
        "job_id":       job.get("job_id"),
        "job_url":      job.get("job_url", ""),
        "title":        job.get("title", ""),
        "location":     job.get("location", ""),
        "posted_at":    (
            job["posted_at"].isoformat()
            if hasattr(job.get("posted_at"), "isoformat")
            else job.get("posted_at")
        ),
        "description":  job.get("description", ""),
        "content_hash": job.get("content_hash"),
        "skill_score":  job.get("skill_score", 0),
        "found_by":     "tier2_fullscan",
        "enqueued_at":  datetime.now(timezone.utc).isoformat(),
        "slug_info":    (
            slug_info
            if isinstance(slug_info, (str, dict, type(None)))
            else str(slug_info)
        ),
    }

    # Forward platform-specific detail keys (same map as scan_worker).
    #
    # Rule: forward EVERY key that fetch_job_detail() reads from the job dict.
    # Omitting a required key causes a silent fail — the guard clause returns
    # the original job unchanged with empty location / description.
    #
    # Workday:  _slug + _wd + _path + _external_path are ALL checked by the
    #           guard: if not all([slug, wd, path, external_path]): return job
    #           _site is optional (myworkdaysite.com tenants).
    #
    # Taleo:    _base_url + _contest_no are BOTH checked by the guard:
    #           if not base_url or not contest_no: return job
    #           _section defaults to "ex" but some tenants use a different
    #           section code — forward it to preserve the per-tenant value.
    #
    # iCIMS:    guard is only `if not job_url` (job_url is in the base
    #           payload). _base_url and _feed_type are forwarded as extras;
    #           _base_url doubles as the should_fetch_detail() gate key.
    #
    # Jobvite:  fetch_job_detail only reads job_url (base payload). _slug is
    #           forwarded solely because should_fetch_detail() gates on it.
    #
    # SmartRecruiters: guard checks job_id (base) + _company_slug. ✓
    # Oracle HCM: guard checks _detail_url (the full-description request address). ✓
    # Sitemap:  _feed_type gate: if _feed_type=="xml" return job (skip). ✓
    # Avature/Phenom/TalentBrew/Eightfold: guard is only `if not job_url`. ✓
    PLATFORM_DETAIL_KEYS = {
        "workday":         ["_external_path", "_slug", "_wd", "_path", "_site"],
        "icims":           ["_base_url", "_feed_type"],
        "jobvite":         ["_slug"],
        "taleo":           ["_base_url", "_contest_no", "_section"],
        "smartrecruiters": ["_company_slug"],
        "oracle_hcm":      ["_detail_url"],   # the full-description request address
        "sitemap":         ["_feed_type"],
    }
    for key in PLATFORM_DETAIL_KEYS.get(platform, []):
        # Truthiness, same as scan_worker._build_detail_payload (BDP): an empty
        # string is "absent" for the fetch_job_detail guards (`not all([...])`),
        # so both tiers must drop it the same way.
        # Workday `_wd` is the exception: "" is the bare host and must be forwarded.
        if detail_key_present(platform, key, job):
            payload[key] = job[key]

    if job.get("_country_code"):
        payload["_country_code"] = job["_country_code"]

    # Validate required keys — same contract as detail_worker._REQUIRED_DETAIL_KEYS.
    # Raising here instead of silently forwarding an empty payload means the
    # caller catches ValueError and logs exc_info=True → full stack trace.
    _REQUIRED = {
        "workday":         ["_external_path", "_slug", "_wd", "_path"],
        "taleo":           ["_base_url", "_contest_no"],
        "smartrecruiters": ["_company_slug"],
        "oracle_hcm":      ["_detail_url"],
        "icims":           ["_base_url"],
        "jobvite":         ["_slug"],
    }
    _missing_required = [k for k in _REQUIRED.get(platform, [])
                         if not detail_key_present(platform, k, payload)]
    if _missing_required:
        raise ValueError(
            f"detail payload missing required keys for {company!r}/{platform} "
            f"job_id={job.get('job_id')} missing={_missing_required} "
            f"raw_underscore_keys={[k for k in job if k.startswith('_')]}"
        )

    return payload


# ─────────────────────────────────────────
# JOBVITE COMPLETENESS (feed cross-check)
# ─────────────────────────────────────────

def _record_fetch_failure(platform: str, company: str, exc: Exception, start_mono: float) -> None:
    """
    A fullscan whose fetch raised produces no jobs and so no completeness report; record it as a
    failed scan so the health verdict sees the company failing instead of silently skipping it.
    """
    record_scan(
        company, platform, SOURCE_FULLSCAN,
        FetchReport(stop_reason=STOP_REQUEST_FAILED).finalize(),
        duration_ms=int((time.monotonic() - start_mono) * 1000),
        error=f"{type(exc).__name__}: {exc}",
    )
    _count_failed_board(company)


def _count_failed_board(company: str) -> None:
    """A failed fetch counts towards re-detection (at most once per day). Never raises."""
    try:
        from db.job_monitor import count_failed_check
        count_failed_check(company)
    except Exception as exc:
        logger.warning("fullscan [%s]: could not count failed fetch (non-fatal): %s", company, exc)


def _verify_jobvite_feed(company: str, r, slug_info, valid_jobs: list,
                         stop_reason: str = STOP_EMPTY_PAGE) -> None:
    """
    After a finished Jobvite full scan, cross-check the fetched board against the
    account XML feed — at most once per JOBVITE_FEED_VERIFY_INTERVAL_H per company
    (Redis SET NX gate). Logs the verdict and stores it on the scan's scan_health row;
    never raises, never blocks the scan result.
    """
    gate = f"{REDIS_FEED_VERIFY_PREFIX}:{company}"
    try:
        if not r.set(gate, "1", nx=True, ex=JOBVITE_FEED_VERIFY_INTERVAL_H * 3600):
            return
        from jobs.ats import jobvite
        # progress:<company> has a short TTL and the trace can run for JOBVITE_FEED_TRACE_BUDGET_S, so refresh it
        verdict = jobvite.verify_fetch(
            slug_info, valid_jobs, stop_reason,
            on_progress=lambda: set_progress(company, "fullscan_jobvite_verify"),
        )
        annotate_latest(company, SOURCE_FULLSCAN, verdict["status"])
        log = logger.info if verdict["status"] == "verified" else logger.warning
        log("fullscan [%s]: jobvite feed check %s — %s %s", company,
            verdict["status"], verdict["reason"],
            verdict.get("missing", [])[:10])
    except Exception as exc:
        logger.warning("fullscan [%s]: jobvite feed check failed: %s", company, exc)
        try:
            r.delete(gate)   # release the gate so a later fullscan can retry the check
        except Exception:
            pass


# ─────────────────────────────────────────
# CORE: run one full scan
# ─────────────────────────────────────────

def _run_fullscan(company: str, r, skip_lock: bool = False,
                  dc_key: str = "",
                  shutdown_event=None) -> dict:
    """
    Perform one complete full scan for a company.

    Fetches every job page, uses the Bloom filter pair for DB-check speedup,
    and pushes genuinely new job IDs to queue:detail:fullscan.

    Returns a result dict summarising the outcome. Never raises — all
    exceptions are caught and logged.

    Args:
        company:        Company name (must match prospective_companies.company).
        r:              Redis connection.
        skip_lock:      If True, bypass the exclusivity lock (dev/debug only).
        shutdown_event: Optional threading.Event; when set, the scan exits
                        early and returns outcome="shutdown".

    Returns:
        dict with keys: company, success, new_jobs, fetched, pages,
        duration_ms, outcome (completed/paused/error/deferred/skipped/shutdown),
        worker_id, completed_at.
    """
    start_mono = time.monotonic()

    result: dict = {
        "company":      company,
        "success":      False,
        "new_jobs":     0,
        "fetched":      0,
        "pages":        0,
        "duration_ms":  0,
        "outcome":      "error",
        "worker_id":    WORKER_ID,
        "completed_at": datetime.now(timezone.utc).isoformat(),
    }

    def _release_dc(reason: str) -> None:
        if dc_key:
            try:
                r.zrem(f"{REDIS_INFLIGHT_FULLSCAN_DC_PREFIX}:{dc_key}", company)
            except Exception as exc:
                logger.debug(
                    "fullscan [%s]: dc inflight ZREM failed on early exit (%s): %s",
                    company, reason, exc,
                )

    # ── 1. Company metadata ───────────────────────────────────────────────────
    company_row = get_company_row(company)
    if not company_row:
        logger.warning("fullscan [%s]: company not found in DB — skipping", company)
        result["outcome"] = "skipped"
        _release_dc("company-not-found")
        return result

    # Disabled (or marked stale) after it was queued: drop this delivery and do
    # NOT reschedule — the scheduler's reconcile sweep clears its remaining state.
    if not is_company_row_active(company_row):
        logger.info(
            "fullscan [%s]: no longer monitored (disabled/stale) — skipping, not rescheduling",
            company,
        )
        result["outcome"] = "skipped"
        _release_dc("company-disabled")
        return result

    display_name = company_row.get("company_name") or company

    platform = company_row.get("ats_platform", "unknown")
    slug     = company_row.get("ats_slug")

    if platform == "unknown" or not slug:
        logger.warning(
            "fullscan [%s]: unknown ATS or missing slug — skipping", company
        )
        result["outcome"] = "skipped"
        _release_dc("unknown-ats-or-missing-slug")
        return result

    # ── 2. ATS module + config ────────────────────────────────────────────────
    config     = get_config(platform)
    ats_module = get_ats_module(platform)
    if not ats_module:
        logger.error(
            "fullscan [%s]: no ATS module for platform=%s", company, platform
        )
        _release_dc("missing-ats-module")
        return result

    slug_info = parse_slug(platform, slug, config)

    # ── 3. Fullscan state ────────────────────────────────────────────────────
    # No adaptive-first rule: a fullscan never waits for an adaptive poll.  A new
    # company gets its fullscan first and only then its adaptive polling (bootstrap
    # at fullscan completion).
    fs_state = _get_fullscan_state(company)

    # ── 4. Exclusive lock ─────────────────────────────────────────────────────
    if not skip_lock:
        if not _acquire_lock(company, r):
            logger.info(
                "fullscan [%s]: lock held by another worker — skipping",
                company,
            )
            result["outcome"] = "skipped"
            # Do NOT call _release_dc here — this worker never claimed a DC slot;
            # the worker that holds the lock owns the slot and will release it.
            return result

    try:
        # ── 5. Heartbeat + inflight tracking + progress ───────────────────────
        set_heartbeat(company)
        # Mark this company as actively being scanned so _get_worker_missed_companies()
        # in --monitor-jobs does not treat it as "missed" mid-scan.
        # ZREM is called in the finally block regardless of outcome.
        try:
            r.zadd(REDIS_INFLIGHT_FULLSCAN, {company: time.time()})
        except Exception as exc:
            # Non-fatal — missed inflight write at most delays 7 AM fallback exclusion.
            logger.debug("fullscan [%s]: inflight ZADD failed (non-fatal): %s", company, exc)
        # Per-DC slot was claimed atomically in fullscan_loop's Lua script (ZADD to
        # inflight:fullscans:{dc_key}).  Register current_job key so that
        # _replace_dead_workers() can find company|dc_key on crash and release the slot.
        if dc_key:
            try:
                r.set(
                    f"{WORKER_CURRENT_JOB_FULLSCAN_PREFIX}:{os.getpid()}",
                    f"{company}|{dc_key}",
                    ex=WORKER_CURRENT_JOB_FULLSCAN_TTL,
                )
            except Exception as exc:
                logger.debug(
                    "fullscan [%s]: current_job SET failed (non-fatal): %s",
                    company, exc,
                )
        set_progress(company, "fullscan_start")

        is_resume    = fs_state.get("full_scan_interrupted", False)
        interval_s   = fs_state.get("full_scan_interval_s", SCHEDULER_FULL_SCAN_INTERVAL_S)

        logger.info(
            "fullscan [%s] starting | platform=%s resume=%s",
            company, platform, is_resume,
        )

        # ── 6. Bloom filter + adaptive_seen setup ────────────────────────────────
        bloom = _BloomPair(r, company)
        adaptive_seen_key = f"{REDIS_ADAPTIVE_SEEN_PREFIX}:{company}"

        if is_resume:
            # Resume: OLD bloom (last completed scan) and NEW bloom (partially
            # built before pause) are both still present. Extend TTLs.
            bloom.prepare_resume()
            logger.info(
                "fullscan [%s]: resuming from page=%s "
                "(old+new bloom preserved)",
                company, fs_state.get("interrupted_at_page"),
            )
        else:
            # Fresh scan: keep OLD bloom as the "already handled" gate, wipe NEW bloom.
            # adaptive_seen is NOT cleared here: step 1 of the per-job gate reads it, so the
            # fullscan does not redo what adaptive already handled. It is deleted when this
            # fullscan finishes (see the completion branch).
            bloom.prepare_fresh()
            logger.info(
                "fullscan [%s]: fresh scan — NEW bloom cleared (adaptive_seen kept)",
                company,
            )

        # ── 7. Fetch all jobs ─────────────────────────────────────────────────
        # Phase 7 will replace this with page-by-page streaming so we can
        # honour pause signals between HTTP requests. Until then, we fetch
        # all pages in one call and process in FULLSCAN_CHUNK_SIZE chunks.
        set_progress(company, "fullscan_fetching")
        _slug_info_before = copy.deepcopy(slug_info) if isinstance(slug_info, dict) else None
        _partial_fetch = False
        try:
            raw_jobs = ats_module.fetch_jobs(slug_info, company)
        except CeilingExceeded:
            # Platform at concurrency ceiling — reschedule and return without
            # processing. No checkpoint needed (no pages processed yet).
            # XACK happens in the outer loop for "ceiling_exceeded" outcome.
            r.zadd(REDIS_POLL_FULLSCAN, {company: time.time() + 30})
            result["outcome"] = "ceiling_exceeded"
            logger.debug(
                "fullscan [%s]: CeilingExceeded for %r — "
                "rescheduled poll:fullscan +30s",
                company, company,
            )
            return result
        except IncompleteSearchError as exc:
            if not exc.stubs:
                _record_fetch_failure(platform, company, exc, start_mono)
                raise
            logger.warning(
                "fullscan [%s]: avature partial fetch for %r — %d stubs "
                "(HTTP failure mid-pagination)",
                company, company, len(exc.stubs),
            )
            raw_jobs = exc.stubs
            _partial_fetch = True
        except Exception as exc:
            _record_fetch_failure(platform, company, exc, start_mono)
            raise
        set_progress(company, "fullscan_processing")

        # ── Persist slug_info mutations made in-place by ATS modules ──────────
        # e.g. talentbrew updates slug_info["tenant_id"] in-place when the live
        # sitemap tenant_id differs from the stored value.
        if _slug_info_before is not None and slug_info != _slug_info_before:
            _conn = None
            try:
                _conn = get_conn()
                if company.startswith("ca:"):
                    try:
                        _ca_id = int(company[3:])
                    except ValueError:
                        raise ValueError(f"malformed ca: key: {company!r}")
                    _written = _conn.execute(
                        "UPDATE company_ats SET slug = %s WHERE id = %s AND slug = %s RETURNING 1",
                        (json.dumps(slug_info), _ca_id, slug),
                    ).fetchone()
                else:
                    _written = _conn.execute(
                        "UPDATE prospective_companies SET ats_slug = %s "
                        "WHERE company = %s AND ats_slug = %s RETURNING 1",
                        (json.dumps(slug_info), company, slug),
                    ).fetchone()
                _conn.commit()
                if _written:
                    logger.info(
                        "fullscan [%s]: persisted updated slug_info for %r "
                        "(changed keys: %s)",
                        company, company,
                        sorted(k for k in slug_info if slug_info.get(k) != _slug_info_before.get(k)),
                    )
                else:
                    logger.info(
                        "fullscan [%s]: stored slug changed during the fetch, "
                        "not writing slug_info for %r",
                        company, company,
                    )
            except Exception as _slug_exc:
                logger.warning(
                    "fullscan [%s]: failed to persist updated slug_info: %s",
                    company, _slug_exc,
                )
            finally:
                if _conn is not None:
                    _conn.close()

        valid_jobs = [
            j for j in raw_jobs
            if j.get("job_url") and j.get("job_id")
        ]
        dropped = len(raw_jobs) - len(valid_jobs)
        if dropped:
            logger.debug(
                "fullscan [%s]: dropped %d jobs missing job_url/job_id",
                company, dropped,
            )

        result["fetched"] = len(valid_jobs)

        # Size the NEW bloom from what was actually fetched (no-op on resume: key already exists).
        bloom.reserve(len(valid_jobs))

        # Completeness verdict of this fetch (jobs/ats/fetch_report.py): recorded, and an incomplete
        # fetch is treated like Avature's partial one so nothing downstream reads it as the full board.
        _report = report_of(raw_jobs)
        if _partial_fetch:
            _report.complete    = False
            _report.stop_reason = STOP_REQUEST_FAILED
            _report.note        = _report.note or "avature partial fetch"
        elif _report.complete is False and _report.stop_reason == STOP_REQUEST_FAILED:
            # Only a transient failure is worth the hourly retry; structural incompleteness (page cap,
            # repeat page, shortfall) would loop forever, so it completes normally with its verdict recorded.
            # A failure that never clears gets the same treatment once the retry budget is spent.
            _partial_fetch = _partial_retry_allowed(r, company)
        # Unusable slug / undiscoverable target: nothing was fetched, so this scan is no view of the board.
        _no_config = _report.complete is False and _report.stop_reason == STOP_NO_CONFIG
        record_scan(
            company, platform, SOURCE_FULLSCAN, _report,
            raw_count=len(raw_jobs), valid_count=len(valid_jobs),
            duration_ms=int((time.monotonic() - start_mono) * 1000),
        )
        if _partial_fetch and not valid_jobs:
            _count_failed_board(company)   # fetch failed and will be retried; still a failed day

        if platform == "jobvite" and not _partial_fetch:
            _verify_jobvite_feed(company, r, slug_info, valid_jobs, _report.stop_reason)

        # ── 8. Apply listing-level title filter (same as scan_worker) ─────────
        listing_filter = config.get("listing_filter", "full")
        if listing_filter == "title_only":
            title_matched = filter_jobs_title_only(valid_jobs)
        else:
            title_matched = filter_jobs(valid_jobs)

        # ── 9. Intra-scan dedup (Python set — one scan run fits in memory) ───────
        cycle_seen: set = set()

        # ── 10. Per-job gate over the WHOLE fetched board ────────────────────
        # Per job: (1) OLD bloom / adaptive_seen -> already handled; (2) date; (3) title/location;
        # (4) save_pending_detail. Every valid ID ends up in the NEW bloom, whatever the outcome,
        # except payload-build failures (retried next scan) -- a DB error raises and aborts the scan.
        new_count     = 0
        page_num      = 0
        paused        = False
        early_exit    = False   # fullscan never exits early: it must see the whole board
        matched_ids   = {j.get("job_id") for j in title_matched}
        gate_hit = date_skipped = filter_skipped = db_known = 0

        # The board is already in memory; chunks exist only so pause/shutdown can be honoured.
        for chunk_start in range(0, max(len(valid_jobs), 1), FULLSCAN_CHUNK_SIZE):
            if shutdown_event and shutdown_event.is_set():
                logger.info("fullscan [%s]: shutdown during chunk processing", company)
                try:
                    _write_checkpoint(company, page_num)
                except Exception as _ckpt_err:
                    logger.warning(
                        "fullscan [%s]: checkpoint write failed during chunk shutdown: %s",
                        company, _ckpt_err,
                    )
                result["duration_ms"] = int((time.monotonic() - start_mono) * 1000)
                result["outcome"] = "shutdown"
                return result
            chunk = valid_jobs[chunk_start:chunk_start + FULLSCAN_CHUNK_SIZE]
            if not chunk:
                break

            # ── Pause check (between chunks) ─────────────────────────────────
            if _is_paused(r):
                logger.info(
                    "fullscan [%s]: maintenance pause detected at page=%d",
                    company, page_num,
                )
                paused = True
                break

            # ── Process jobs in this chunk ────────────────────────────────────
            for job in chunk:
                job_id = job.get("job_id")
                if not job_id:
                    continue

                # Layer 1: intra-scan dedup (Python set — catches pagination overlap)
                if job_id in cycle_seen:
                    continue
                cycle_seen.add(job_id)

                # Layer 2 (resume): already queued before pause → skip re-queuing
                if bloom.new_exists(job_id):
                    continue

                # Step 1: already handled -- OLD bloom (last completed scan) or adaptive_seen
                # (adaptive handled it since). A hit means no date/title work, no DB insert, no
                # queue; it just carries into the NEW bloom. A bloom false positive (~0.1% of
                # genuinely NEW ids) is carried forward too, so fullscan never inserts that job
                # while it stays on the board; only an adaptive scan (adaptive_seen + DB decide
                # per job) can still pick it up. Accepted by design.
                if bloom.old_exists(job_id) or r.sismember(adaptive_seen_key, job_id):
                    bloom.new_add(job_id)
                    gate_hit += 1
                    continue

                # Step 2: date, where the listing carries a trustworthy one.
                if not passes_listing_date(job, platform):
                    bloom.new_add(job_id)
                    date_skipped += 1
                    continue

                # Step 3: title / location filter result (computed once for the board above).
                if job_id not in matched_ids:
                    bloom.new_add(job_id)
                    filter_skipped += 1
                    continue

                # Step 4: save for the detail worker.
                try:
                    detail_payload = _build_detail_payload(
                        display_name, platform, job, slug_info,
                    )
                except ValueError:
                    logger.error(
                        "fullscan: _build_detail_payload raised — job skipped "
                        "to avoid orphaned DB record. "
                        "company=%r platform=%s job_id=%s",
                        company, platform, job.get("job_id"),
                        exc_info=True,
                    )
                    continue   # NOT added to the bloom: it is retried next scan
                else:
                    if save_pending_detail(
                        display_name, platform, job, found_by="tier2_fullscan",
                        detail_payload=detail_payload,
                    ):
                        # Save only: the detail drainer releases the held row to
                        # the queue at the bucket rate (pushed_at NULL = held).
                        count_arrival(r, REDIS_DETAIL_FULLSCAN)
                        new_count += 1
                    else:
                        db_known += 1   # FSHELD/ADPSKIP: row already in the DB, not queued

                # Inserted or already in the DB: handled either way.
                bloom.new_add(job_id)

            set_progress(company, f"fullscan_page_{page_num}")
            page_num += 1

        result["pages"]    = page_num
        result["new_jobs"] = new_count

        logger.info(
            "fullscan [%s]: gate | board=%d already_handled=%d date_skipped=%d "
            "filter_skipped=%d db_known=%d queued=%d",
            company, len(valid_jobs), gate_hit, date_skipped, filter_skipped, db_known, new_count,
        )

        # ── 11. Depth/waste stats ─────────────────────────────────────────────
        depth_stats = estimate_scan_depth(
            total_fetched=len(valid_jobs),
            new_found=new_count,
            early_exit=early_exit,
        )
        logger.info(
            "fullscan [%s] done | platform=%s fetched=%d new=%d "
            "pages=%d waste=%.0f%% early_exit=%s paused=%s",
            company, platform,
            depth_stats["total_fetched"],
            depth_stats["new_found"],
            page_num,
            depth_stats["waste_ratio"] * 100,
            early_exit,
            paused,
        )

        # ── 12. Pause checkpoint OR completion ────────────────────────────────
        now = time.time()

        if paused:
            # Write checkpoint and re-queue with score=now-1 (immediately due)
            _write_checkpoint(company, page_num)
            r.zadd(REDIS_POLL_FULLSCAN, {company: now - 1})

            result["outcome"]     = "paused"
            result["success"]     = True
            result["duration_ms"] = int((time.monotonic() - start_mono) * 1000)
            result["completed_at"] = datetime.now(timezone.utc).isoformat()

            logger.info(
                "fullscan [%s]: checkpointed at page=%d — "
                "re-queued with score=now-1 (immediately due on resume)",
                company, page_num,
            )

        elif _partial_fetch:
            # Avature pagination cut short — presence-tracked jobs already
            # queued for detail; bloom and DB left unchanged so the next
            # scheduled fullscan starts from a clean, complete baseline.
            result["outcome"]     = "partial"
            result["success"]     = True
            result["duration_ms"] = int((time.monotonic() - start_mono) * 1000)
            # Explicitly reschedule so the partial scan is retried in ~1h
            # rather than waiting for the full scan interval.
            r.zadd(REDIS_POLL_FULLSCAN, {company: time.time() + 3600})
            logger.warning(
                "fullscan [%s]: partial avature fetch — bloom and DB not updated; "
                "rescheduled retry in 1h",
                company,
            )

        else:
            # ── Successful completion ─────────────────────────────────────────
            # Capture whether this is the first full scan BEFORE updating DB
            # (last_poll_at IS NULL = company has never had an adaptive scan).
            is_first_fullscan = (fs_state.get("last_poll_at") is None)

            # Scan completed — a later transient failure gets a fresh retry budget.
            _clear_partial_retries(r, company)

            if _no_config:
                # Not an empty board: the last completed baseline stays (old bloom and adaptive_seen),
                # so a repaired slug does not re-evaluate everything already handled.
                logger.warning(
                    "fullscan [%s]: unusable ATS config (%s) — nothing fetched, bloom and adaptive_seen kept",
                    company, _report.note,
                )
            else:
                # Promote NEW bloom → OLD with one RENAME (the gate for the next fullscan and the
                # adaptive stop test). Also after an incomplete fetch: a job missing from the
                # bloom is simply re-evaluated next scan.
                bloom.finalize()
                # The fullscan has now seen everything adaptive handled meanwhile.
                # (An ID adaptive adds after this scan's last read but before this delete is lost,
                # so a rejected job may be queued once more: accepted.)
                r.delete(adaptive_seen_key)

            # Reschedule using gap-detection algorithm (Phase 2 — thundering herd prevention).
            #
            # _pick_schedule_time() finds the largest gap between already-scheduled
            # companies in poll:fullscan within a ±10% window (tolerance_pct=0.20
            # gives a 20%-of-interval total window centred on now+interval_s).
            #
            # The deadline guard ensures the chosen midpoint + avg scan duration
            # falls before the next 7 AM ET digest — replacing the old danger-zone
            # jitter + clamping logic with a single principled constraint.
            #
            # Self-correcting in 2-3 cycles:
            #   Day 1: all companies in a tight cluster -> each gets a different gap midpoint
            #   Day 2: midpoints now spread across the window -> gaps rebalance further
            #   Day 3+: stable maximum-spread distribution maintained automatically
            avg_duration_s = fs_state.get("avg_fullscan_duration_s", _AVG_DURATION_SEED)
            duration_s = max(0.0, time.monotonic() - start_mono)

            # Compute the updated EMA using the module-level _EMA_ALPHA so the
            # deadline guard in _pick_schedule_time reflects current performance.
            # Without this, a scan that suddenly took 4 h would still schedule the
            # next one using the old seed average — risking a digest collision.
            updated_avg_duration = _EMA_ALPHA * duration_s + (1 - _EMA_ALPHA) * avg_duration_s

            # _atomic_schedule: gap-detection + ZADD under a short Redis lock so
            # concurrent fullscan completions don't both pick the same slot.
            # Deadline relative to target_ts (see scheduler.py's _atomic_schedule).
            next_scan_at = _atomic_schedule(
                r, REDIS_POLL_FULLSCAN, company,
                now + interval_s, interval_s, 0.20,
                deadline_ts    = _next_digest_deadline(now + interval_s),
                avg_duration_s = updated_avg_duration,
            )
            # _atomic_schedule already did r.zadd(REDIS_POLL_FULLSCAN, ...)

            # Update DB: persist scan duration EMA + reschedule time.
            # full_scan_interval_s (base 86400) stays clean — not overwritten here.
            db_ok = _complete_fullscan_db(
                company, platform, new_count,
                interval_s          = int(next_scan_at - now),
                duration_s          = duration_s,
                prev_avg_duration_s = avg_duration_s,   # DB function recomputes EMA
                next_scan_ts        = next_scan_at,     # exact Redis score → no drift
                # nothing was fetched: an interrupted scan still resumes with its partial bloom
                keep_checkpoint     = _no_config,
            )

            if db_ok:
                # Fullscan sizing table (workers/company_load.py): d is the EMA just
                # persisted, T the stored full_scan_interval_s (the column the
                # nightly rebuild reads, so event and rebuild totals agree).
                company_load.update(r, "fullscan", company, updated_avg_duration, interval_s)

                result["outcome"]      = "completed"
                result["success"]      = True
                result["duration_ms"]  = int(duration_s * 1000)
                result["completed_at"] = datetime.now(timezone.utc).isoformat()

                logger.info(
                    "fullscan [%s]: completed — new=%d duration=%.0fs "
                    "next_scan_in=%.1fh avg_duration=%.0fs",
                    company, new_count, duration_s,
                    (next_scan_at - now) / 3600,
                    updated_avg_duration,
                )

                # ── Bootstrap new companies into WARMING adaptive cycle ───────
                # Only after successful DB write — adaptive polling must start
                # from a persisted baseline, not an in-memory-only scan result.
                if is_first_fullscan and not _no_config:
                    try:
                        _bootstrap_warming_adaptive(company, r)
                    except Exception as bw_exc:
                        # Non-fatal — fall back to immediate ZADD so company isn't lost.
                        # Wrap the fallback itself so a Redis error here cannot escape
                        # into the outer except and overwrite the already-success result.
                        logger.error(
                            "fullscan [%s]: _bootstrap_warming_adaptive failed: %s — "
                            "falling back to immediate ZADD",
                            company, bw_exc,
                        )
                        try:
                            from config import ADAPTIVE_DEFAULT_INTERVAL
                            r.zadd(REDIS_POLL_ADAPTIVE, {company: now + ADAPTIVE_DEFAULT_INTERVAL})
                        except Exception as _zadd_err:
                            logger.error(
                                "fullscan [%s]: fallback ZADD also failed: %s — "
                                "company will be rescheduled by next adaptive cycle",
                                company, _zadd_err,
                            )

                # Daily digest: this scan saw the whole board, so its counts are
                # the company's "jobs fetched / matched" (see workers/digest_counts).
                if not _no_config:
                    record_fullscan_counts(r, company, len(valid_jobs), len(title_matched))

                # Sync prospective_companies.last_checked_at and
                # consecutive_empty_days so the monitor table reflects actual
                # worker activity — without this, covered companies appear frozen.
                # "Empty" means the ATS returned no jobs at all (valid_jobs), never
                # "no job matched our title filter": a big board with no matching
                # titles is healthy and must not drift toward ATS re-detection.
                # An unusable config counts as empty on purpose (as in jobs/job_monitor.py):
                # re-detection is what repairs it.
                try:
                    from db.job_monitor import update_company_check
                    update_company_check(company, found_jobs=(len(valid_jobs) > 0))
                except Exception as _uc_exc:
                    logger.warning(
                        "fullscan [%s]: update_company_check failed (non-fatal): %s",
                        company, _uc_exc,
                    )
            else:
                result["outcome"] = "error"
                result["success"] = False
                # DB write failed — reschedule sooner so stats get persisted on
                # the next attempt rather than waiting a full interval.
                _retry_s = min(3600, interval_s // 4)
                try:
                    _atomic_schedule(
                        r, REDIS_POLL_FULLSCAN, company,
                        now + _retry_s, _retry_s, 0.20,
                    )
                    logger.warning(
                        "fullscan [%s]: DB write failed — rescheduled retry in %ds",
                        company, _retry_s,
                    )
                except Exception as _sched_err:
                    logger.error(
                        "fullscan [%s]: DB write failed and reschedule failed: %s",
                        company, _sched_err,
                    )

    except Exception as exc:
        result["duration_ms"] = int((time.monotonic() - start_mono) * 1000)
        result["outcome"]     = "error"
        logger.error(
            "fullscan [%s] unhandled error: %s", company, exc, exc_info=True,
        )
        # Re-queue with 1h delay to avoid tight crash loops
        r.zadd(REDIS_POLL_FULLSCAN, {company: time.time() + 3600})

    finally:
        try:
            r.zrem(REDIS_INFLIGHT_FULLSCAN, company)
            r.delete(f"{REDIS_INFLIGHT_MSG_PREFIX}:fullscan:{company}")
        except Exception as exc:
            logger.debug("fullscan [%s]: inflight ZREM failed (non-fatal): %s", company, exc)
        if dc_key:
            _pid = os.getpid()
            try:
                r.zrem(f"{REDIS_INFLIGHT_FULLSCAN_DC_PREFIX}:{dc_key}", company)
            except Exception as exc:
                logger.debug(
                    "fullscan [%s]: dc inflight ZREM failed (non-fatal): %s",
                    company, exc,
                )
            try:
                r.delete(f"{WORKER_CURRENT_JOB_FULLSCAN_PREFIX}:{_pid}")
            except Exception as exc:
                logger.debug(
                    "fullscan [%s]: current_job DEL failed (non-fatal): %s",
                    company, exc,
                )
        clear_heartbeat(company)
        if not skip_lock:
            _release_lock(company, r)

    return result


# ─────────────────────────────────────────
# MAIN DISPATCH LOOP
# ─────────────────────────────────────────

def run_worker(once: bool = False, skip_lock: bool = False,
               skip_init_db: bool = False,
               shutdown_event=None) -> None:
    """
    Main fullscan worker loop — stream-based delivery (Section 9 redesign).

    Reads full-scan payloads from stream:fullscan via XREADGROUP (crash-safe):
        1. XREADGROUP COUNT 1 BLOCK 500ms — get next undelivered message
        2. Check maintenance pause (db:maintenance key)
        3. Run _run_fullscan() — Bloom filters, checkpoint/resume, detail queue
        4. XACK — remove from PEL, mark work complete

    _run_fullscan() handles all scheduling internally:
        - On success: ZADD poll:fullscan at next_scan_at
                      _bootstrap_warming_adaptive() for first-scan companies
        - On pause:   _write_checkpoint() + ZADD poll:fullscan at score=now-1
        - On error:   ZADD poll:fullscan with 1h retry

    If the worker dies between steps 3 and 4, the stream message stays in the
    PEL.  The scheduler's claim_stale_work() (XAUTOCLAIM with p95×3 idle
    timeout) reclaims it.  _run_fullscan()'s lock + interrupted_at_page
    checkpoint ensures the resumed scan doesn't duplicate work.

    Args:
        once:           If True, process at most one company then exit.
        skip_lock:      If True, bypass exclusivity lock (dev/debug only).
        skip_init_db:   If True, skip init_db() (parent process already did it).
        shutdown_event: Optional multiprocessing.Event; when set the worker exits
                        cleanly after the current XREADGROUP poll completes.
                        Unacked messages remain in the PEL for XAUTOCLAIM recovery.
    """
    _init_identity()
    from workers.sentry_init import init_sentry
    init_sentry()

    # ── Startup validation before init_db() so infra failures produce a clear
    # STARTUP FAILED message rather than an opaque DB initialisation error.
    from workers.startup import validate_startup
    validate_startup("fullscan_worker",
                     check_redis=True,
                     check_db=True,          # always verify DB reachability even when
                                             # skip_init_db=True (scheduler-managed run)
                     check_config=True)

    if not skip_init_db:
        init_db()

    r = get_redis()
    _ensure_consumer_group(r)

    # Signal manager that this worker is now online (reduces pending_spawns counter)
    try:
        _ps_key = "manager:pool:fullscan:pending_spawns"
        if r.exists(_ps_key):
            if r.decr(_ps_key) < 0:
                r.set(_ps_key, 0)
    except Exception:
        pass

    logger.info(
        "fullscan worker started | worker_id=%s consumer=%s stream=%s "
        "once=%s skip_lock=%s",
        WORKER_ID, _CONSUMER_NAME, REDIS_STREAM_FULLSCAN, once, skip_lock,
    )
    logger.info("fullscan: ready worker=%s stream=%s group=%s once=%s",   # GL
                WORKER_ID, REDIS_STREAM_FULLSCAN, STREAM_CONSUMER_GROUP, once)
    print(f"[fullscan] Ready — worker={WORKER_ID}")
    print(f"[fullscan] Consuming from {REDIS_STREAM_FULLSCAN!r} "
          f"group={STREAM_CONSUMER_GROUP!r}")
    if once:
        print("[fullscan] --once mode: process one company then exit")
    elif skip_lock:
        print("[fullscan] --skip-lock mode (dev only)")
    else:
        if sys.stdout.isatty():  # CTRLC: no interactive hint under systemd
            print("[fullscan] Press Ctrl+C to stop\n")

    # ── Background heartbeat ─────────────────────────────────────────────────
    # Full scans can legitimately take 20-30 minutes for large Workday tenants.
    # Writing the heartbeat at the top of the loop (old approach) created a
    # gap equal to the scan duration — a 30-minute scan meant the key was absent
    # for ~29 minutes, which the watchdog misread as a dead worker.
    #
    # A daemon thread writes worker:alive:fullscan_worker every interval_s=60s,
    # completely independent of the current scan.  TTL = 60×3 = 180s.
    # Watchdog dead threshold for fullscan_worker = 1,900s — three missed
    # writes would need to accumulate for ~3 minutes, which only happens if
    # the process truly exited (daemon thread dies with the process → key TTL
    # runs out → watchdog correctly detects the dead worker).
    # Busy time for the manager's utilization signal rides in the heartbeat:
    # _busy.begin()/end() bracket each full scan.
    _hw = {"count": 0}
    _busy = BusyMeter()
    _hb = Heartbeat(r, "fullscan_worker", lambda: _hw["count"],
                    interval_s=60, busy_meter=_busy).start()
    # Progress reports (worker:cur:{consumer}), checkpoints at the transport layer.
    progress.bind(r, _CONSUMER_NAME)
    progress.install()

    while True:
        try:
            progress.end()   # idempotent: clears the previous message on every path
            if shutdown_event and shutdown_event.is_set():
                logger.info("fullscan: shutdown_event set — stopping cleanly")
                break

            # ── Pause check ───────────────────────────────────────────────────
            # Full scans are long (minutes); polling db:maintenance every 10s
            # is fine (cheaper than adding pub/sub to an already-complex module).
            if _is_paused(r):
                logger.debug("fullscan: maintenance window active — sleeping %ds",
                             FULLSCAN_PAUSE_POLL_SECS)
                time.sleep(FULLSCAN_PAUSE_POLL_SECS)
                continue

            # ── XREADGROUP: block up to STREAM_BLOCK_MS for next message ──────
            stream_result = r.xreadgroup(
                STREAM_CONSUMER_GROUP,
                _CONSUMER_NAME,
                {REDIS_STREAM_FULLSCAN: ">"},
                count=1,
                block=STREAM_BLOCK_MS,
            )

            if shutdown_event and shutdown_event.is_set():
                logger.info("fullscan: shutdown_event set after xreadgroup — stopping")
                break

            if not stream_result:
                if once and _hw["count"] == 0:
                    print("[fullscan] Stream empty — exiting (--once)")
                    break
                if once:
                    break
                continue

            _stream_name, messages = stream_result[0]
            msg_id, fields = messages[0]

            company = fields.get("company", "")
            if not company:
                logger.warning("fullscan: received stream message with no company — XACK and skip")
                r.xack(REDIS_STREAM_FULLSCAN, STREAM_CONSUMER_GROUP, msg_id)
                continue

            dc_key = fields.get("dc_key", "")
            progress.begin(msg_id, dc_key)

            # ── Run full scan ─────────────────────────────────────────────────
            _busy.begin()
            try:
                result = _run_fullscan(company, r, skip_lock=skip_lock,
                                       dc_key=dc_key,
                                       shutdown_event=shutdown_event)
            finally:
                _busy.end()

            progress.end()
            _hw["count"] += 1

            outcome = result["outcome"]
            if outcome == "completed":
                clear_reaped(r, "fullscan", company)

            # ── XACK: remove from PEL (work complete) ────────────────────────
            # Skip XACK on shutdown so the message stays in the PEL for
            # XAUTOCLAIM recovery — the scan was aborted, not finished.
            # For all other outcomes, _run_fullscan() handled rescheduling
            # internally, so marking this delivery done is safe.
            # XACK for all outcomes except "shutdown" (aborted mid-scan —
            # leave in PEL for XAUTOCLAIM recovery) and "ceiling_exceeded"
            # is XACK'd here too — ZADD to poll:fullscan is the reschedule.
            if outcome != "shutdown":
                r.xack(REDIS_STREAM_FULLSCAN, STREAM_CONSUMER_GROUP, msg_id)
            icon    = {
                "completed":       "[DONE]",
                "partial":         "[PART]",
                "paused":          "[PAUSE]",
                "skipped":         "[SKIP]",
                "error":           "[ERR]",
                "ceiling_exceeded": "[CEIL]",
            }.get(outcome, "[?]")

            logger.info(
                "%s %s — %d new / %d fetched (%d pages, %dms)",
                icon, company,
                result["new_jobs"], result["fetched"],
                result["pages"], result["duration_ms"],
            )

            if once:
                break

        except KeyboardInterrupt:
            logger.info("fullscan: KeyboardInterrupt — shutting down")
            logger.info("fullscan: shutting down worker=%s", WORKER_ID)
            print("\n[fullscan] Shutting down.")
            break

        except redis.exceptions.TimeoutError:
            logger.warning("fullscan: Redis socket timeout (system load?) — retrying")
            if once:
                break
            continue
        except Exception as exc:
            logger.error(
                "fullscan: unexpected loop error: %s", exc, exc_info=True,
            )
            if once:
                break
            time.sleep(5)

    # Stop heartbeat on ALL exit paths (KeyboardInterrupt, once-flag break,
    # unhandled exception with once=True, or stream-empty condition).
    # Matches the pattern already used in scan_worker.
    _hb.stop()
    logger.info("fullscan worker shutdown | processed=%d worker_id=%s",
                _hw["count"], WORKER_ID)


# ─────────────────────────────────────────
# CLI
# ─────────────────────────────────────────

if __name__ == "__main__":
    from logger import init_logging
    init_logging("fullscan")
    once      = "--once"      in sys.argv
    skip_lock = "--skip-lock" in sys.argv
    run_worker(once=once, skip_lock=skip_lock)
