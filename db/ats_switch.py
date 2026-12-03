# db/ats_switch.py — safe ATS switching for monitored companies (docs/redetect-safe-switch-design.md)
#
# Detection never overwrites a monitored company's board untested and never switches monitoring off.
# propose() fetches the new and the old board, then applies the change, leaves it pending for approval,
# or records it as unusable. Every outcome is a row in ats_switch, listed in the daily digest.

import json

from config import JOB_MONITOR_REDETECT_DAYS
from db.connection import get_conn
from logger import get_logger

logger = get_logger(__name__)

PROSPECTIVE = "prospective_companies"
COMPANY_ATS = "company_ats"

# board probe results
JOBS, EMPTY, NO_CONFIG, FAILED = "jobs", "empty", "no_config", "failed"
# ats_switch.status
APPLIED, PENDING, REJECTED, UNUSABLE = "applied", "pending", "rejected", "unusable"

_NO_ATS = (None, "", "unknown", "unsupported")


def _parsed(platform, slug):
    """The slug in the form the feeder reads, so formatting differences do not count as a change."""
    from jobs.ats.registry import get_config, parse_slug
    value = parse_slug(platform, slug, get_config(platform))
    if isinstance(value, str):
        value = value.strip()
        try:
            loaded = json.loads(value)
            if isinstance(loaded, dict):
                return loaded
        except ValueError:
            pass
    return value


def same_board(old_platform, old_slug, new_platform, new_slug) -> bool:
    if old_platform != new_platform:
        return False
    if old_slug == new_slug:
        return True
    try:
        return _parsed(old_platform, old_slug) == _parsed(new_platform, new_slug)
    except Exception as exc:
        logger.debug("ats_switch: could not compare %s slugs: %s", new_platform, exc)
        return False


def probe_board(platform, slug, company):
    """Fetch the board once. Returns (JOBS | EMPTY | NO_CONFIG | FAILED, distinct job count)."""
    if platform in _NO_ATS or not slug:
        return NO_CONFIG, 0
    from jobs.ats.fetch_report import STOP_NO_CONFIG, count_distinct, report_of
    from jobs.ats.registry import get_config, parse_slug
    from jobs.ats_detector import get_ats_module
    try:
        module = get_ats_module(platform)
        if not module:
            return NO_CONFIG, 0
        jobs = module.fetch_jobs(parse_slug(platform, slug, get_config(platform)), company)
    except Exception as exc:
        stubs = getattr(exc, "stubs", None)   # Avature partial search still proves the board has jobs
        if stubs:
            return JOBS, count_distinct(stubs)
        logger.warning("ats_switch: probe of %s board for %r failed: %s", platform, company, exc)
        return FAILED, 0
    count = count_distinct(jobs)
    if count:
        return JOBS, count
    report = report_of(jobs)
    if report.stop_reason == STOP_NO_CONFIG:
        return NO_CONFIG, 0
    return (FAILED, 0) if report.complete is False else (EMPTY, 0)


def decide(new_result, old_result, same_platform, empty_days):
    """
    The status for a proposed switch, or None to decide nothing for now.
    A failing old board counts as broken only once it has failed for JOB_MONITOR_REDETECT_DAYS days.
    """
    if new_result != JOBS:
        return UNUSABLE
    if old_result == JOBS:
        return PENDING
    if old_result == FAILED and (empty_days or 0) < JOB_MONITOR_REDETECT_DAYS:
        return None
    return APPLIED if same_platform else PENDING


def _load_row(conn, source_table, row_key, lock=False):
    """The company's current board. lock=True holds the row until commit or rollback."""
    suffix = " FOR UPDATE" if lock else ""
    if source_table == PROSPECTIVE:
        return conn.execute("""
            SELECT company AS name, ats_platform AS platform, ats_slug AS slug,
                   consecutive_empty_days AS empty_days, domain
            FROM prospective_companies WHERE company = %s
        """ + suffix, (row_key,)).fetchone()
    return conn.execute("""
        SELECT company_name AS name, platform, slug, consecutive_empty_days AS empty_days, domain,
               is_monitored, stale_since
        FROM company_ats WHERE id = %s
    """ + suffix, (int(row_key),)).fetchone()


def _still_on(row, platform, slug) -> bool:
    """
    True when the company is still on the board a decision was based on. A retired company_ats row
    (unmonitored or stale) is not, even with its slug unchanged: applying a switch would revive it.
    prospective_companies rows are read without those columns.
    """
    if row and (not row.get("is_monitored", True) or row.get("stale_since")):
        return False
    return bool(row) and row["platform"] == platform and (
        row["slug"] == slug or same_board(platform, slug, row["platform"], row["slug"]))


def _is_rejected(conn, source_table, row_key, new_platform, new_slug, lock=False) -> bool:
    """
    True when this board was already rejected, under any spelling of its slug. lock=True holds the
    company's proposals for the platform, so reject() cannot run between this check and the write.
    """
    suffix = " FOR UPDATE" if lock else ""
    rows = conn.execute("""
        SELECT new_slug, status FROM ats_switch
        WHERE source_table = %s AND row_key = %s AND new_platform = %s
    """ + suffix, (source_table, row_key, new_platform)).fetchall()
    return any(r["status"] == REJECTED
               and same_board(new_platform, r["new_slug"], new_platform, new_slug)
               for r in rows)


def _retire_other_pending(conn, source_table, row_key, new_platform, new_slug):
    """After a switch is applied, older proposals for the company must not overwrite it."""
    conn.execute("""
        UPDATE ats_switch SET status = %s, last_seen_at = NOW()
        WHERE source_table = %s AND row_key = %s AND status = %s
          AND NOT (new_platform = %s AND new_slug = %s)
    """, (UNUSABLE, source_table, row_key, PENDING, new_platform, new_slug))


def _apply(conn, source_table, row_key, new_platform, new_slug):
    """Write the new board onto a monitored company. is_monitored is never lowered for the company."""
    if source_table == PROSPECTIVE:
        conn.execute("""
            UPDATE prospective_companies
            SET ats_platform = %s, ats_slug = %s, ats_detected_at = NOW(),
                consecutive_empty_days = 0, last_empty_date = NULL
            WHERE company = %s
        """, (new_platform, new_slug, row_key))
        return
    row = _load_row(conn, source_table, row_key)
    if not row:
        return
    if row["platform"] == new_platform:
        conn.execute("""
            UPDATE company_ats
            SET slug = %s, stale_since = NULL, consecutive_empty_days = 0, last_empty_date = NULL
            WHERE id = %s
        """, (new_slug, int(row_key)))
        return
    # Platform change: (domain, platform) is its own row. Monitor the new one, retire the old one.
    conn.execute("""
        INSERT INTO company_ats
            (employer_fein, domain, company_name, platform, slug, source, priority,
             is_monitored, reviewed_at)
        SELECT employer_fein, domain, company_name, %s, %s, 'career_detector', priority, TRUE, NOW()
        FROM company_ats WHERE id = %s
        ON CONFLICT (domain, platform) DO UPDATE SET
            slug = EXCLUDED.slug, is_monitored = TRUE, reviewed_at = NOW(),
            stale_since = NULL, consecutive_empty_days = 0, last_empty_date = NULL
    """, (new_platform, new_slug, int(row_key)))
    conn.execute("""
        UPDATE company_ats SET is_monitored = FALSE, stale_since = NOW() WHERE id = %s
    """, (int(row_key),))


def propose(source_table, row_key, new_platform, new_slug):
    """
    Handle a newly detected board for one monitored company. Returns the status recorded, or None
    when nothing was recorded (same board, already rejected, or undecidable for now).
    """
    row_key = str(row_key)
    if new_platform in _NO_ATS or not new_slug:
        return None
    conn = get_conn()
    try:
        row = _load_row(conn, source_table, row_key)
        if not row or same_board(row["platform"], row["slug"], new_platform, new_slug):
            return None
        if _is_rejected(conn, source_table, row_key, new_platform, new_slug):
            return None
        conn.commit()   # no open transaction while fetching

        name = row["name"] or row["domain"] or row_key
        new_result, new_jobs = probe_board(new_platform, new_slug, name)
        old_result = None
        if new_result == JOBS:
            old_result, _ = probe_board(row["platform"], row["slug"], name)
        # The probes take a while: lock the company and check that nothing changed meanwhile.
        # Company row first, then the switch row (approve() locks in the same order).
        current = _load_row(conn, source_table, row_key, lock=True)
        if not _still_on(current, row["platform"], row["slug"]):
            logger.info("ats_switch: %r changed board during the probe, deciding nothing", name)
            return None
        if _is_rejected(conn, source_table, row_key, new_platform, new_slug, lock=True):
            return None
        status = decide(new_result, old_result, row["platform"] == new_platform, current["empty_days"])
        if status is None:
            logger.info("ats_switch: %r — old board failed but not for long enough, deciding nothing", name)
            return None

        if status == APPLIED:
            _apply(conn, source_table, row_key, new_platform, new_slug)
            _retire_other_pending(conn, source_table, row_key, new_platform, new_slug)
        conn.execute("""
            INSERT INTO ats_switch
                (source_table, row_key, company, old_platform, old_slug, new_platform, new_slug,
                 status, old_result, new_result, new_jobs, applied_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                    CASE WHEN %s THEN NOW() END)
            ON CONFLICT (source_table, row_key, new_platform, new_slug) DO UPDATE SET
                company = EXCLUDED.company, old_platform = EXCLUDED.old_platform,
                old_slug = EXCLUDED.old_slug, status = EXCLUDED.status,
                old_result = EXCLUDED.old_result, new_result = EXCLUDED.new_result,
                new_jobs = EXCLUDED.new_jobs, applied_at = EXCLUDED.applied_at,
                last_seen_at = NOW(), reported_at = NULL
            -- a pending switch stays until approved or rejected, even if a later probe fails
            WHERE NOT (ats_switch.status = 'pending' AND EXCLUDED.status = 'unusable')
        """, (source_table, row_key, name, row["platform"], row["slug"], new_platform, new_slug,
              status, old_result, new_result, new_jobs, status == APPLIED))
        conn.commit()
        logger.info("ats_switch: %r %s/%s -> %s/%s: %s (old=%s new=%s jobs=%d)",
                    name, row["platform"], row["slug"], new_platform, new_slug,
                    status, old_result, new_result, new_jobs)
        return status
    finally:
        conn.rollback()   # releases the row locks on early returns; no-op after commit
        conn.close()


def approve(switch_id) -> bool:
    """
    Apply a pending switch. False when it is no longer pending, or when the company has left the
    board it was proposed against (the proposal is then marked unusable).
    """
    conn = get_conn()
    try:
        key = conn.execute("SELECT source_table, row_key FROM ats_switch WHERE id = %s",
                           (switch_id,)).fetchone()
        if not key:
            return False
        # Company row first, then the switch row (the same order as propose()). The proposal is
        # read only now: propose() may have refreshed its old board before the lock was granted.
        current = _load_row(conn, key["source_table"], key["row_key"], lock=True)
        s = conn.execute("SELECT * FROM ats_switch WHERE id = %s FOR UPDATE", (switch_id,)).fetchone()
        if not s:
            return False
        stale = not _still_on(current, s["old_platform"], s["old_slug"])
        claimed = conn.execute("""
            UPDATE ats_switch
            SET status = %s, applied_at = CASE WHEN %s THEN NOW() END,
                reported_at = NOW(), last_seen_at = NOW()
            WHERE id = %s AND status = %s
            RETURNING id
        """, (UNUSABLE if stale else APPLIED, not stale, switch_id, PENDING)).fetchone()
        if not claimed:
            return False
        if not stale:
            _apply(conn, s["source_table"], s["row_key"], s["new_platform"], s["new_slug"])
            _retire_other_pending(conn, s["source_table"], s["row_key"],
                                  s["new_platform"], s["new_slug"])
        conn.commit()
        return not stale
    finally:
        conn.rollback()
        conn.close()


def reject(switch_id) -> bool:
    """Keep the old board; the same proposal is not raised again."""
    conn = get_conn()
    try:
        done = conn.execute("""
            UPDATE ats_switch SET status = %s WHERE id = %s AND status = %s RETURNING id
        """, (REJECTED, switch_id, PENDING)).fetchone()
        conn.commit()
        return bool(done)
    finally:
        conn.close()


def pending_switches() -> list:
    conn = get_conn()
    try:
        rows = conn.execute(
            "SELECT * FROM ats_switch WHERE status = %s ORDER BY created_at", (PENDING,)
        ).fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


def digest_switches() -> list:
    """Every pending switch, plus applied ones not yet reported."""
    conn = get_conn()
    try:
        rows = conn.execute("""
            SELECT * FROM ats_switch
            WHERE status = %s OR (status = %s AND reported_at IS NULL)
            ORDER BY status, company
        """, (PENDING, APPLIED)).fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


def mark_reported(pairs) -> None:
    """pairs: (id, applied_at) as listed in the digest; a row re-applied since then stays unreported."""
    if not pairs:
        return
    conn = get_conn()
    try:
        for switch_id, applied_at in pairs:
            conn.execute("UPDATE ats_switch SET reported_at = NOW() WHERE id = %s AND applied_at = %s",
                         (switch_id, applied_at))
        conn.commit()
    finally:
        conn.close()
