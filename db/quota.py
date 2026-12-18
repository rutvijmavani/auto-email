# db/quota.py — CareerShift and Gemini quota helpers

import time
from collections import defaultdict, deque
from datetime import datetime

from db.connection import DAILY_LIMITS, RPM_LIMITS, TPM_LIMITS, get_conn
from logger import get_logger

logger = get_logger(__name__)


# ─────────────────────────────────────────
# RPM TRACKING (in-memory sliding window)
# ─────────────────────────────────────────

# { model: [timestamp, ...] } — resets on process restart (fine for 60s windows)
_rpm_timestamps: defaultdict[str, list] = defaultdict(list)

# { model: deque[(timestamp, tokens)] } — sliding window for TPM
_tpm_token_log: defaultdict[str, deque] = defaultdict(deque)


def within_rpm(model: str) -> bool:
    """Return True if model is within RPM limit using 60s sliding window."""
    limit = RPM_LIMITS.get(model)
    if not limit:
        return True
    now = time.time()
    _rpm_timestamps[model] = [t for t in _rpm_timestamps[model] if t > now - 60]
    return len(_rpm_timestamps[model]) < limit


def _record_rpm(model: str) -> None:
    """Record a call timestamp for RPM tracking."""
    _rpm_timestamps[model].append(time.time())


# ─────────────────────────────────────────
# TPM TRACKING (in-memory sliding window)
# ─────────────────────────────────────────

def _prune_tpm(model: str, now: float) -> None:
    log = _tpm_token_log[model]
    while log and log[0][0] <= now - 60:
        log.popleft()


def within_tpm(model: str, estimated_tokens: int = 0) -> bool:
    """Return True if model is within TPM limit using 60s sliding window.

    estimated_tokens: prompt-length estimate (chars // 4 + output buffer) so the
    check accounts for the upcoming request from the very first call.
    """
    limit = TPM_LIMITS.get(model)
    if not limit:
        return True
    now = time.time()
    _prune_tpm(model, now)
    tokens_used = sum(t for _, t in _tpm_token_log[model])
    return tokens_used + estimated_tokens < limit


def tpm_wait_seconds(model: str, estimated_tokens: int = 0) -> float:
    """Return seconds to wait until TPM window has headroom. 0 if already clear.

    estimated_tokens: prompt-length estimate (chars // 4 + output buffer) so the
    check accounts for the upcoming request from the very first call.
    """
    limit = TPM_LIMITS.get(model)
    if not limit:
        return 0.0
    now = time.time()
    _prune_tpm(model, now)
    log = _tpm_token_log[model]
    remaining = sum(t for _, t in log)
    if remaining + estimated_tokens < limit or not log:
        return 0.0
    # Entries expire oldest first: wait until enough have gone for the estimate to fit. When it cannot fit
    # even in an empty window, wait until the window is empty (the last entry's expiry).
    freed_at = log[0][0]
    for stamp, tokens in log:
        freed_at = stamp
        remaining -= tokens
        if remaining + estimated_tokens < limit:
            break
    return max(0.0, 60.0 - (now - freed_at) + 0.1)


def record_tpm(model: str, tokens: int) -> None:
    """Record actual token usage for TPM sliding window."""
    _tpm_token_log[model].append((time.time(), tokens))



# ─────────────────────────────────────────
# CAREERSHIFT QUOTA
# ─────────────────────────────────────────

def get_today_quota(user_id: int):
    conn = get_conn()
    c = conn.cursor()
    today = datetime.now().strftime("%Y-%m-%d")
    # Partial unique index: careershift_quota_user_date_key WHERE user_id IS NOT NULL
    c.execute("""
        INSERT INTO careershift_quota (user_id, date, total_limit, used, remaining)
        VALUES (?, ?, 50, 0, 50)
        ON CONFLICT(user_id, date) WHERE user_id IS NOT NULL DO NOTHING
    """, (user_id, today))
    conn.commit()
    c.execute("SELECT * FROM careershift_quota WHERE user_id = ? AND date = ?",
              (user_id, today))
    row = c.fetchone()
    result = dict(row)
    conn.close()
    return result


def increment_quota_used(count=1, user_id: int = 1):
    conn = get_conn()
    c = conn.cursor()
    today = datetime.now().strftime("%Y-%m-%d")
    # Ensure row exists before updating
    c.execute("""
        INSERT INTO careershift_quota (user_id, date, total_limit, used, remaining)
        VALUES (?, ?, 50, 0, 50)
        ON CONFLICT(user_id, date) WHERE user_id IS NOT NULL DO NOTHING
    """, (user_id, today))
    # GREATEST(0, remaining - ?) prevents negative remaining
    c.execute("""
        UPDATE careershift_quota
        SET used = used + ?,
            remaining = GREATEST(0, remaining - ?)
        WHERE user_id = ? AND date = ?
    """, (count, count, user_id, today))
    conn.commit()
    conn.close()
    logger.debug("increment_quota_used user_id=%d count=%d date=%s", user_id, count, today)


def get_remaining_quota(user_id: int = 1):
    quota = get_today_quota(user_id)
    return max(0, quota["remaining"])


# ─────────────────────────────────────────
# GEMINI QUOTA MANAGER
# ─────────────────────────────────────────

def _get_today():
    return datetime.now().strftime("%Y-%m-%d")


def can_call(model, user_id: int = 1, use_case: str = "email_content"):
    """Return True if model is within both daily and RPM limits for user_id/use_case."""
    conn = get_conn()
    c = conn.cursor()
    today = _get_today()
    c.execute(
        "SELECT count FROM model_usage "
        "WHERE model=? AND date=? AND use_case=? AND user_id=?",
        (model, today, use_case, user_id)
    )
    row = c.fetchone()
    current = row["count"] if row else 0
    limit = DAILY_LIMITS.get(model, 0)
    conn.close()

    if model not in DAILY_LIMITS:
        # An env override (e.g. EMAIL_LLM_GEMINI_MODEL) can name a model with no quota entry:
        # it is treated as exhausted, so say why instead of failing silently.
        logger.error("can_call: model %r has no entry in DAILY_LIMITS (db/connection.py) — treated as "
                     "exhausted; check the *_GEMINI_MODEL env overrides", model)

    if current >= limit:
        return False

    if not within_rpm(model):
        return False

    return True


def increment_usage(model, user_id: int = 1, use_case: str = "email_content"):
    """Record call — updates RPM sliding window and daily DB count."""
    _record_rpm(model)
    conn = get_conn()
    c = conn.cursor()
    today = _get_today()
    # Partial unique index: model_usage_per_user WHERE user_id IS NOT NULL
    c.execute("""
        INSERT INTO model_usage (model, date, count, user_id, use_case)
        VALUES (?, ?, 1, ?, ?)
        ON CONFLICT(model, date, use_case, user_id) WHERE user_id IS NOT NULL
        DO UPDATE SET count = model_usage.count + 1
    """, (model, today, user_id, use_case))
    conn.commit()
    conn.close()


def all_models_exhausted(user_id: int = 1):
    for model in DAILY_LIMITS:
        if can_call(model, user_id=user_id):
            return False
    return True