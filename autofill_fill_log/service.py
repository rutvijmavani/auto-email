"""The application log's rules (docs/autofill-question-matching-design.md, section 11.8).

After an application is submitted, the extension sends one message with a row per Fill click:
how long it took and how many questions were filled, changed and left. Numbers only, never answers.
The message comes from a browser, so every row is checked; a row that does not make sense is skipped
and never fails the others.
"""
import time

from config import (AUTOFILL_FILL_LOG_CLOCK_SKEW_MINUTES, AUTOFILL_FILL_LOG_ID_MAX,
                    AUTOFILL_FILL_LOG_MAX_AGE_DAYS, AUTOFILL_FILL_LOG_MAX_FILLS, AUTOFILL_FILL_LOG_MAX_NUMBER)
from db import autofill_fill_log
from logger import get_logger

logger = get_logger(__name__)

COUNTS = ("total_questions", "required_questions", "filled", "filled_required", "changed", "left_blank")
_MS_PER_DAY = 86_400_000
_MS_PER_MINUTE = 60_000


def _whole(value):
    """A whole number of 0 or more, else None."""
    return value if isinstance(value, int) and not isinstance(value, bool) and value >= 0 else None


def _number(value):
    """A count or a time span: a whole number from 0 up to the largest allowed, else None."""
    value = _whole(value)
    return value if value is not None and value <= AUTOFILL_FILL_LOG_MAX_NUMBER else None


def _click_time_ok(created_ms, now_ms):
    return (now_ms - AUTOFILL_FILL_LOG_MAX_AGE_DAYS * _MS_PER_DAY
            <= created_ms <= now_ms + AUTOFILL_FILL_LOG_CLOCK_SKEW_MINUTES * _MS_PER_MINUTE)


def build_row(raw, now_ms):
    """The row for one fill, or None when the fill cannot be right (the reason is the caller's to log)."""
    if not isinstance(raw, dict):
        return None
    fill_id = raw.get("fill_id")
    if not isinstance(fill_id, str) or not 0 < len(fill_id) <= AUTOFILL_FILL_LOG_ID_MAX:
        return None
    created_ms = _whole(raw.get("created_ms"))   # a clock time, not a span: checked by _click_time_ok
    row = {name: _number(raw.get(name)) for name in ("fill_ms", "server_ms") + COUNTS}
    if created_ms is None or None in row.values() or not _click_time_ok(created_ms, now_ms):
        return None
    # the parts cannot be more than the whole
    if (row["filled"] + row["left_blank"] != row["total_questions"]
            or row["filled_required"] > min(row["filled"], row["required_questions"])
            or row["required_questions"] > row["total_questions"] or row["changed"] > row["filled"]):
        return None
    row["server_ms"] = min(row["server_ms"], row["fill_ms"])   # the wait is part of the time
    return {**row, "fill_id": fill_id, "created_ms": created_ms}


def record(user_id, raw_fills):
    """Write the fills of a submitted application. Returns (new rows, skipped rows); rows already stored
    count as neither. A database error is raised: the extension then keeps the fills and sends them again."""
    fills = raw_fills if isinstance(raw_fills, list) else []
    now_ms = int(time.time() * 1000)
    rows = [row for row in (build_row(raw, now_ms) for raw in fills[:AUTOFILL_FILL_LOG_MAX_FILLS]) if row]
    skipped = min(len(fills), AUTOFILL_FILL_LOG_MAX_FILLS) - len(rows)
    if skipped:
        logger.warning("fill log: %d of %d fills skipped as not valid (user_id=%s)",
                       skipped, min(len(fills), AUTOFILL_FILL_LOG_MAX_FILLS), user_id)
    new = autofill_fill_log.save_many(user_id, rows) if rows else 0
    if new:
        logger.info("fill log: %d fills written (user_id=%s)", new, user_id)
    return new, skipped
