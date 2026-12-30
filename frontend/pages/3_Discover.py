"""
frontend/pages/3_Discover.py — DOL H-1B employer browser.

Browse aggregated LCA disclosures to find companies worth adding to the pipeline.
All filtering is SQL-based with indexed columns; no pandas post-filtering.
"""

import concurrent.futures
import json
import logging
import re
import sys
import os
import threading
import time
from urllib.parse import quote_plus, urlparse

import pandas as pd
import streamlit as st

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "../..")))
from db.connection import get_conn
from db.prospective import add_prospective_company
from db import ats_switch, company_health, discover_priority
from frontend.auth_gate import has_role, require_sign_in
from db.company_ats_admin import (
    editable_platforms,
    insert_company_ats_row,
    match_job_url,
    queue_redetect,
    update_company_ats_row,
)
from frontend.db_utils import query as _query, SOURCE_LABELS as _SOURCE_LABELS
from config import HEAD_CHECK_CACHE_TTL_S, HEAD_CHECK_ON_DEMAND
from workers.redis_client import get_redis as _get_redis
from jobs.http_safe import make_safe_session as _make_safe_session, is_private_host as _is_private_host

_URL_RE = re.compile(r'https?://[^\s"\'<>]+', re.IGNORECASE)
_INLINE_PROBE_TIMEOUT = 30  # seconds; caps career-page probe in inline discovery

log = logging.getLogger(__name__)

# ── Background careers-URL verification ──────────────────────────────────────
# One thread per FEIN; result written to Redis so st.fragment can poll it.

_HEAD_CHECK_KEY_PREFIX  = "enrichment:head_check:"
_HEAD_CHECK_TTL         = 120          # seconds
_HEAD_CHECK_GOOD_CODES  = {200, 201, 204, 206, 403}
_HEAD_CHECK_TIMEOUT     = 10           # seconds per attempt
_discover_session_local = threading.local()
_DISCOVER_INFLIGHT: set = set()
_DISCOVER_LOCK          = threading.Lock()
_DISCOVER_EXECUTOR      = concurrent.futures.ThreadPoolExecutor(max_workers=4)


def _careers_head_ok(url: str) -> bool:
    """Lightweight HEAD check for the Discover page. Returns True on 2xx/403."""
    try:
        parsed = urlparse(url)
        if parsed.scheme not in ("http", "https"):
            return False
        host = parsed.hostname or ""
        if not host or _is_private_host(host):
            return False
        if not getattr(_discover_session_local, "session", None):
            _discover_session_local.session = _make_safe_session()
        _sess = _discover_session_local.session
        resp = _sess.head(
            url, allow_redirects=True, timeout=_HEAD_CHECK_TIMEOUT,
            headers={"User-Agent": "Mozilla/5.0"},
        )
        if resp.status_code in _HEAD_CHECK_GOOD_CODES:
            return True
        if resp.status_code == 405:
            resp = _sess.get(
                url, allow_redirects=True, stream=True, timeout=_HEAD_CHECK_TIMEOUT,
                headers={"User-Agent": "Mozilla/5.0"},
            )
            resp.close()
            return resp.status_code in _HEAD_CHECK_GOOD_CODES
        return False
    except Exception:
        return False


def _queue_dead_careers_recheck(fein: str) -> None:
    """A failed careers check was display-only; hand it to head_check_worker (on_demand) so a
    dead URL is re-enriched/re-discovered like the extension's /verify-company does. Shares that
    endpoint's cooldown key so repeated page views don't re-queue the same FEIN."""
    try:
        r = _get_redis()
        if r.set(f"verify_company:cooldown:{fein}", 1, nx=True, ex=HEAD_CHECK_CACHE_TTL_S):
            try:
                r.lpush(HEAD_CHECK_ON_DEMAND,
                        json.dumps({"fein": fein, "trigger": "on_demand", "source": None}))
                log.info("discover: dead careers URL fein=%s → head_check:on_demand", fein)
            except Exception:
                r.delete(f"verify_company:cooldown:{fein}")
                raise
    except Exception as exc:
        log.warning("discover: failed to queue head check fein=%s: %s", fein, exc)


def _trigger_careers_check(url: str, fein: str) -> None:
    """Submit a background HEAD check if one isn't already running for this FEIN.

    No-ops when Redis already holds a non-expired result for this URL.
    """
    try:
        if _get_redis().exists(f"{_HEAD_CHECK_KEY_PREFIX}{fein}:{url.rstrip('/')}"):
            return
    except Exception:
        pass  # Redis down — fall through and let the background check run
    with _DISCOVER_LOCK:
        if (fein, url) in _DISCOVER_INFLIGHT:
            return
        _DISCOVER_INFLIGHT.add((fein, url))

    def _run():
        try:
            ok = _careers_head_ok(url)
            try:
                _get_redis().set(
                    f"{_HEAD_CHECK_KEY_PREFIX}{fein}:{url.rstrip('/')}",
                    "ok" if ok else "failed",
                    ex=_HEAD_CHECK_TTL,
                )
            except Exception as _re:
                log.debug("discover: Redis head_check write failed fein=%s: %s", fein, _re)
            if not ok:
                _queue_dead_careers_recheck(fein)
        finally:
            with _DISCOVER_LOCK:
                _DISCOVER_INFLIGHT.discard((fein, url))

    try:
        _DISCOVER_EXECUTOR.submit(_run)
    except Exception as _sub_exc:
        log.warning("discover: failed to submit career check for fein=%s: %s", fein, _sub_exc)
        with _DISCOVER_LOCK:
            _DISCOVER_INFLIGHT.discard((fein, url))


@st.fragment(run_every=2)
def _careers_verify_badge(fein: str, careers: str) -> None:
    """Polls Redis every 2 s and updates the careers-URL verification badge in place.
    Once a terminal result (ok/failed) is seen it is cached in session_state so
    subsequent fragment reruns skip the Redis call entirely.
    A fragment rerun does not run the page, so the admin session is checked first: once it ended or
    is no longer admin nothing is read or scheduled, and the whole page reruns to show the gate."""
    if not has_role("admin"):
        st.rerun()
    _cache_key = f"_hc_result_{fein}_{careers}"
    _cached = st.session_state.get(_cache_key)
    if _cached is not None:
        if _cached.get("expires_at", 0) > time.time():
            if _cached["value"] == "ok":
                st.caption("✅ Careers page verified")
            else:
                st.warning("⚠️ Careers page may have moved — check back soon")
            return
        del st.session_state[_cache_key]

    try:
        result = _get_redis().get(f"{_HEAD_CHECK_KEY_PREFIX}{fein}:{careers.rstrip('/')}")
    except Exception:
        result = None

    if result is None:
        _trigger_careers_check(careers, fein)
        st.caption("⏳ Verifying careers page…")
    elif result in (b"ok", "ok"):
        st.session_state[_cache_key] = {"value": "ok", "expires_at": time.time() + _HEAD_CHECK_TTL}
        st.caption("✅ Careers page verified")
    else:
        st.session_state[_cache_key] = {"value": "failed", "expires_at": time.time() + _HEAD_CHECK_TTL}
        st.warning("⚠️ Careers page may have moved — check back soon")

st.set_page_config(page_title="Discover", page_icon="🔎", layout="wide")
require_sign_in(role="admin")

# ─────────────────────────────────────────────────────────────────────────────
# Data helpers
# ─────────────────────────────────────────────────────────────────────────────


@st.cache_data(ttl=3600)
def load_filter_options() -> dict:
    states = _query(
        "SELECT DISTINCT employer_state FROM dol_h1b_employers "
        "WHERE employer_state IS NOT NULL ORDER BY employer_state"
    )
    return {
        "states": states["employer_state"].tolist() if not states.empty else [],
    }


SOC_SORT_FILED     = "Filed for SOC ↓"
SOC_SORT_CERTIFIED = "Certified for SOC ↓"
SORT_PETITIONS     = "Petition count ↓"

FILTER_ANY, FILTER_HAS, FILTER_MISSING = "Any", "Has", "Missing"
_FILTER_OPTIONS = [FILTER_ANY, FILTER_HAS, FILTER_MISSING]

# Fetch-health filter (company_health, keyed 'ca:{company_ats.id}'). "Problem" = non-ok and not yet marked expected.
HEALTH_ANY, HEALTH_PROBLEM, HEALTH_FAILING, HEALTH_SUSPECT, HEALTH_EXPECTED = (
    "Any", "Problem (suspect or failing)", "Failing", "Suspect", "Expected (silenced)")
_HEALTH_OPTIONS = [HEALTH_ANY, HEALTH_PROBLEM, HEALTH_FAILING, HEALTH_SUSPECT, HEALTH_EXPECTED]
_HEALTH_CONDITION = {
    HEALTH_PROBLEM:  "ch.state <> 'ok' AND ch.expected_state IS DISTINCT FROM ch.state",
    HEALTH_FAILING:  "ch.state = 'failing'",
    HEALTH_SUSPECT:  "ch.state = 'suspect'",
    HEALTH_EXPECTED: "ch.expected_state = ch.state",
}
_HEALTH_ICON = {"ok": "🟢", "suspect": "🟠", "failing": "🔴"}


def _normalize_soc_prefix(raw: str) -> str:
    """'15-1252.00' -> '15-1252'. DOL stores the same occupation with and without the
    '.00' O*NET suffix, and the filter is a prefix match, so dropping it matches both."""
    v = (raw or "").strip()
    if v.endswith(".00"):
        v = v[:-3]
    return v


# Personal priority flag (db/discover_priority.py). "unreviewed" = no row.
_PRIORITY_ICON  = {"high": "⭐", "maybe": "🤔", "skip": "🚫"}
_PRIORITY_LABEL = {"high": "⭐ High", "maybe": "🤔 Maybe", "skip": "🚫 Skip", "unreviewed": "Unreviewed"}
_PRIORITY_ALL   = ("unreviewed", "high", "maybe", "skip")


@st.cache_data(ttl=300)
def load_priority_counts() -> dict:
    """Counts per flag over all employers; unreviewed = employers with no flag row."""
    flagged = _query("SELECT level, COUNT(*) AS n FROM discover_priority GROUP BY level")
    counts = {lvl: 0 for lvl in _PRIORITY_ALL}
    for _, r in flagged.iterrows():
        if r["level"] in counts:
            counts[r["level"]] = int(r["n"])
    total = _query("SELECT COUNT(*) AS n FROM dol_h1b_employers")
    counts["unreviewed"] = max(0, int(total.iloc[0]["n"]) - counts["high"] - counts["maybe"] - counts["skip"])
    return counts


@st.cache_data(ttl=300)
def load_employers(
    search: str,
    state: str,
    naics_prefix: str,
    soc_prefix: str,
    h1b_dependent: bool,
    min_approval: float,
    min_certified: int,
    sort_by: str,
    limit: int,
    ats_filter: str = FILTER_ANY,
    careers_filter: str = FILTER_ANY,
    pd_filter: str = FILTER_ANY,
    health_filter: str = HEALTH_ANY,
    priority_filter: tuple = _PRIORITY_ALL,
) -> pd.DataFrame:
    clauses: list[str] = []
    params: list = []

    # Priority flag filter: all four selected = no restriction (also keeps rows whose level is unexpected).
    _levels = [lv for lv in priority_filter if lv in _PRIORITY_ALL]
    if _levels and len(_levels) < len(_PRIORITY_ALL):
        _stored = [lv for lv in _levels if lv != "unreviewed"]
        _parts = []
        if _stored:
            _parts.append("p.level = ANY(%s)")
            params.append(_stored)
        if "unreviewed" in _levels:
            _parts.append("p.level IS NULL")
        clauses.append("(" + " OR ".join(_parts) + ")")

    if health_filter in _HEALTH_CONDITION:
        clauses.append(
            "EXISTS (SELECT 1 FROM company_ats ca JOIN company_health ch "
            "ON ch.company_key = 'ca:' || ca.id::text "
            f"WHERE ca.employer_fein = e.employer_fein AND {_HEALTH_CONDITION[health_filter]})"
        )

    # Data-completeness filters (ATS / careers page / public domain). Each is independent, so the three
    # tri-state selectors cover every has/missing combination. "ATS" = an ATS detected in h1b_ats_discovery
    # OR any company_ats row (the two ATS-tracking systems are unioned everywhere else in the pipeline).
    for _flt, _expr in (
        (ats_filter,     "(h.detected_platform IS NOT NULL OR EXISTS "
                         "(SELECT 1 FROM company_ats ca WHERE ca.employer_fein = e.employer_fein))"),
        (careers_filter, "(COALESCE(f.careers_url, '') <> '')"),
        (pd_filter,      "(COALESCE(f.public_domain, '') <> '')"),
    ):
        if _flt == FILTER_HAS:
            clauses.append(_expr)
        elif _flt == FILTER_MISSING:
            clauses.append(f"NOT {_expr}")

    if search:
        clauses.append("e.employer_name ILIKE %s")
        params.append(f"%{search}%")

    if state:
        clauses.append("e.employer_state = %s")
        params.append(state)

    if naics_prefix:
        clauses.append("e.naics_code LIKE %s")
        params.append(f"{naics_prefix}%")

    if h1b_dependent:
        clauses.append("e.h1b_dependent = TRUE")

    if min_approval > 0:
        clauses.append("e.approval_rate >= %s")
        params.append(min_approval / 100.0)

    if min_certified > 0:
        clauses.append("e.total_certified >= %s")
        params.append(min_certified)

    # SOC mode: per-employer petition counts for the matching SOC code(s) ONLY, summed
    # across every matching soc_code row (a prefix like "15-1" spans many codes, and DOL
    # stores the same occupation as both "15-1252" and "15-1252.00" across quarters).
    # The join param sits before the WHERE params in the SQL text, so it is kept apart.
    soc_prefix = _normalize_soc_prefix(soc_prefix)
    soc_join = ""
    join_params: list = []
    soc_cols = ""
    if soc_prefix:
        soc_join = """
            JOIN (
                SELECT employer_fein,
                       SUM(total_filed)::bigint     AS soc_filed,
                       SUM(total_certified)::bigint AS soc_certified,
                       SUM(total_positions)::bigint AS soc_positions
                FROM dol_h1b_soc_breakdown
                WHERE soc_code LIKE %s
                GROUP BY employer_fein
            ) sp ON sp.employer_fein = e.employer_fein
        """
        join_params.append(f"{soc_prefix}%")
        soc_cols = "sp.soc_filed, sp.soc_certified, sp.soc_positions,"

    where = ("WHERE " + " AND ".join(clauses)) if clauses else ""

    if soc_prefix:
        order = {
            SOC_SORT_FILED:      "sp.soc_filed DESC, sp.soc_certified DESC",
            SOC_SORT_CERTIFIED:  "sp.soc_certified DESC, sp.soc_filed DESC",
            "Name A→Z":          "e.employer_name ASC",
        }.get(sort_by, "sp.soc_filed DESC, sp.soc_certified DESC")
    else:
        order = {
            SORT_PETITIONS:       "COALESCE(u.petition_count, 0) DESC, e.total_certified DESC",
            "Total certified ↓":  "e.total_certified DESC",
            "Approval rate ↓":    "e.approval_rate DESC NULLS LAST",
            "Total filed ↓":      "e.total_filed DESC",
            "Name A→Z":           "e.employer_name ASC",
        }.get(sort_by, "COALESCE(u.petition_count, 0) DESC, e.total_certified DESC")

    sql = f"""
        SELECT
            {soc_cols}
            COALESCE(u.petition_count, 0) AS petition_count,
            COALESCE(h.detected_platform,
                     (SELECT ca.platform FROM company_ats ca
                      WHERE ca.employer_fein = e.employer_fein
                      ORDER BY ca.priority DESC LIMIT 1)) AS ats_platform,
            (SELECT ch.state FROM company_ats ca JOIN company_health ch
               ON ch.company_key = 'ca:' || ca.id::text
              WHERE ca.employer_fein = e.employer_fein
              ORDER BY CASE ch.state WHEN 'failing' THEN 0 WHEN 'suspect' THEN 1 ELSE 2 END
              LIMIT 1) AS fetch_health,
            f.careers_url,
            f.public_domain,
            p.level AS priority_level,
            e.employer_fein,
            e.employer_name,
            e.employer_city,
            e.employer_state,
            e.naics_code,
            e.h1b_dependent,
            e.willful_violator,
            e.total_filed,
            e.total_certified,
            e.total_denied,
            e.total_positions,
            e.approval_rate,
            e.top_job_titles,
            array_length(e.quarters_processed, 1) AS quarters_count
        FROM dol_h1b_employers e
        LEFT JOIN uscis_petition_counts u ON u.employer_fein = e.employer_fein
        LEFT JOIN fein_domain_map f       ON f.employer_fein = e.employer_fein
        LEFT JOIN h1b_ats_discovery h     ON h.employer_fein = e.employer_fein
        LEFT JOIN discover_priority p     ON p.employer_fein = e.employer_fein
        {soc_join}
        {where}
        ORDER BY {order}
        LIMIT %s
    """
    return _query(sql, join_params + params + [limit])


@st.cache_data(ttl=120)
def load_employer_yearly(fein: str) -> pd.DataFrame:
    return _query(
        "SELECT year, filed, certified, denied, withdrawn, positions "
        "FROM dol_h1b_yearly WHERE employer_fein = %s ORDER BY year",
        (fein,),
    )


@st.cache_data(ttl=120)
def load_employer_soc(fein: str) -> pd.DataFrame:
    return _query(
        "SELECT soc_code, soc_title, total_filed, total_certified, total_positions "
        "FROM dol_h1b_soc_breakdown WHERE employer_fein = %s "
        "ORDER BY total_certified DESC LIMIT 20",
        (fein,),
    )


@st.cache_data(ttl=300)
def load_uscis_petitions(fein: str, employer_name: str) -> pd.DataFrame:
    """
    Load USCIS H-1B petition rows for this employer, aggregated by fiscal year.
    Join key: (employer_legal_norm = dol.employer_name_norm) OR (employer_name_norm = dol.trade_name_dba_norm),
    constrained by last-4 FEIN. Handles both legal-name and brand-name USCIS entries.
    Returns one row per fiscal year; empty DataFrame if no match.
    """
    return _query("""
        SELECT
            u.fiscal_year,
            SUM(u.new_employment_approval)        AS new_employment_approval,
            SUM(u.new_employment_denial)          AS new_employment_denial,
            SUM(u.continuation_approval)          AS continuation_approval,
            SUM(u.continuation_denial)            AS continuation_denial,
            SUM(u.change_same_employer_approval)  AS change_same_employer_approval,
            SUM(u.change_same_employer_denial)    AS change_same_employer_denial,
            SUM(u.new_concurrent_approval)        AS new_concurrent_approval,
            SUM(u.new_concurrent_denial)          AS new_concurrent_denial,
            SUM(u.change_of_employer_approval)    AS change_of_employer_approval,
            SUM(u.change_of_employer_denial)      AS change_of_employer_denial,
            SUM(u.amended_approval)               AS amended_approval,
            SUM(u.amended_denial)                 AS amended_denial
        FROM uscis_h1b_petitions u
        JOIN dol_h1b_employers d ON d.employer_fein = %s
        LEFT JOIN uscis_dol_fuzzy_map f
          ON f.employer_legal_norm = COALESCE(NULLIF(u.employer_legal_norm, ''), u.employer_name_norm)
         AND f.tax_id              = u.tax_id
         AND f.dol_fein            = d.employer_fein
        WHERE u.tax_id = RIGHT(%s, 4)
          AND (
              u.employer_legal_norm = d.employer_name_norm
           OR u.employer_name_norm  = d.trade_name_dba_norm
           OR f.dol_fein IS NOT NULL
          )
        GROUP BY u.fiscal_year
        ORDER BY u.fiscal_year
    """, (fein, fein))


def _norm_domain(url: str | None) -> str | None:
    """Strip scheme, path, query, and www. prefix from a URL or bare hostname."""
    if not url:
        return None
    parsed = urlparse(url if "://" in url else f"http://{url}")
    host = (parsed.hostname or url).lower()
    return re.sub(r'^www\.', '', host)


def _pipeline_status(employer_name: str, canonical_name: str | None = None, domain: str | None = None) -> str | None:
    """Return existing pipeline status string, or None if not in pipeline.
    Checks both the raw DOL name and canonical_name first, then falls back to
    domain match — needed because company names differ across tables
    (e.g. "Amazon" in prospective_companies vs "Amazon.com LLC" in company_ats).
    """
    names = [employer_name.strip()]
    if canonical_name and canonical_name not in ("—", employer_name.strip()):
        names.append(canonical_name.strip())
    conn = get_conn()
    try:
        cur = conn.cursor()
        placeholders = ", ".join(["%s"] * len(names))
        cur.execute(
            f"SELECT status FROM prospective_companies WHERE company IN ({placeholders})",
            names,
        )
        row = cur.fetchone()
        if row:
            return dict(row)["status"]
        norm = _norm_domain(domain)
        if norm:
            cur.execute(
                "SELECT status FROM prospective_companies "
                "WHERE regexp_replace(regexp_replace(LOWER(domain), '^https?://', ''), '^www\\.', '') "
                "    = %s LIMIT 1",
                (norm,),
            )
            row = cur.fetchone()
            return dict(row)["status"] if row else None
        return None
    finally:
        conn.close()


def _pipeline_row_scans(row: dict) -> bool:
    """True when a prospective_companies row is actually scanned by the monitor.

    Same condition get_monitorable_companies() applies: is_monitored, a usable
    platform, a slug, and for 'custom' a non-empty slug.url.
    """
    platform, slug = row.get("ats_platform"), row.get("ats_slug")
    if not row.get("is_monitored") or not slug:
        return False
    if platform in (None, "", "unknown", "unsupported"):
        return False
    if platform == "custom":
        try:
            return bool((json.loads(slug) or {}).get("url"))
        except (TypeError, ValueError, AttributeError):
            return False
    return True


def _pipeline_monitored(employer_name: str, canonical_name: str | None = None, domain: str | None = None) -> bool:
    """True when the prospective pipeline really monitors this company.

    Uses the same name-then-domain row match as _pipeline_status but judges the
    matching rows' is_monitored / ats_platform / ats_slug, not the status string.
    """
    names = [employer_name.strip()]
    if canonical_name and canonical_name not in ("—", employer_name.strip()):
        names.append(canonical_name.strip())
    cols = "is_monitored, ats_platform, ats_slug"
    conn = get_conn()
    try:
        cur = conn.cursor()
        placeholders = ", ".join(["%s"] * len(names))
        cur.execute(
            f"SELECT {cols} FROM prospective_companies WHERE company IN ({placeholders})",
            names,
        )
        rows = [dict(r) for r in cur.fetchall()]
        if not rows:
            norm = _norm_domain(domain)
            if norm:
                cur.execute(
                    f"SELECT {cols} FROM prospective_companies "
                    "WHERE regexp_replace(regexp_replace(LOWER(domain), '^https?://', ''), '^www\\.', '') "
                    "    = %s",
                    (norm,),
                )
                rows = [dict(r) for r in cur.fetchall()]
        return any(_pipeline_row_scans(r) for r in rows)
    finally:
        conn.close()


@st.cache_data(ttl=120)
def load_ats_discovery(fein: str) -> dict | None:
    """Load ATS discovery row for a given employer FEIN, with careers_url from fein_domain_map."""
    df = _query(
        """
        SELECT d.*, f.careers_url AS careers_url
        FROM h1b_ats_discovery d
        LEFT JOIN fein_domain_map f ON f.employer_fein = d.employer_fein
        WHERE d.employer_fein = %s
        """,
        (fein,),
    )
    return df.to_dict("records")[0] if not df.empty else None


@st.cache_data(ttl=60)
def load_company_ats_entries(fein: str) -> list[dict]:
    """Load all company_ats rows for a given employer FEIN, ordered by priority."""
    df = _query(
        "SELECT * FROM company_ats WHERE employer_fein = %s ORDER BY priority DESC",
        (fein,),
    )
    return df.to_dict("records") if not df.empty else []


@st.cache_data(ttl=60)
def load_company_health(keys: tuple) -> dict:
    """company_health rows for the given tracking keys ('ca:{id}'), as {company_key: row}."""
    if not keys:
        return {}
    df = _query("SELECT * FROM company_health WHERE company_key = ANY(%s)", (list(keys),))
    return {r["company_key"]: r for r in df.to_dict("records")} if not df.empty else {}


def _health_detail(h: dict) -> str:
    """One caption line for a company_health row: state, why, how long, and the count against its range."""
    parts = [f"{_HEALTH_ICON.get(h['state'], '')} **{h['state']}**"]
    if h.get("reason"):
        parts.append(h["reason"])
    if h.get("since") is not None and not pd.isna(h["since"]):
        parts.append(f"since {pd.Timestamp(h['since']):%Y-%m-%d}")
    if h.get("count") is not None and not pd.isna(h["count"]) and h.get("baseline") is not None and not pd.isna(h["baseline"]):
        line = f"last full scan {int(h['count'])} jobs vs normal ~{h['baseline']:.0f}"
        if h.get("flag_line") is not None and not pd.isna(h["flag_line"]):
            line += f" (flagged below {h['flag_line']:.0f})"
        parts.append(line)
    return " · ".join(parts)


@st.cache_data(ttl=300)
def load_email_data(fein: str) -> dict | None:
    """Load email domain map + patterns for a FEIN. Returns None if no data."""
    df = _query(
        """
        SELECT
            f.domain_counts,
            f.assigned_domain,
            f.confidence,
            f.low_confidence,
            f.total_emails,
            ep.patterns,
            ep.total_unique_personal
        FROM fein_domain_map f
        LEFT JOIN email_patterns ep ON ep.domain = f.assigned_domain
        WHERE f.employer_fein = %s
        """,
        (fein,),
    )
    if df.empty:
        return None
    row = df.iloc[0]
    return {
        "domain_counts":        row.get("domain_counts") if isinstance(row.get("domain_counts"), dict) else {},
        "assigned_domain":      row.get("assigned_domain"),
        "confidence":           row.get("confidence"),
        "low_confidence":       bool(row.get("low_confidence")),
        "total_emails":         0 if pd.isna(row.get("total_emails")) else int(row.get("total_emails")),
        "patterns":             row.get("patterns") if isinstance(row.get("patterns"), list) else [],
        "total_unique_personal": 0 if pd.isna(row.get("total_unique_personal")) else int(row.get("total_unique_personal")),
    }


_TOKEN_LABELS = {
    "fn": "{first}", "fi": "{f}", "ln": "{last}", "li": "{l}",
    "mn": "{middle}", "mi": "{m}",
}


def _fmt_pattern(pattern_id: str, domain: str) -> str:
    """Convert a pattern_id like 'fn.ln' to '{first}.{last}@domain.com'."""
    # Split on sep while preserving it
    parts = re.split(r'([.\-_])', pattern_id)
    out = []
    for p in parts:
        if p in (".", "-", "_"):
            out.append(p)
        else:
            # Handle fn[:2] style truncations
            m = re.match(r'^(\w+)\[:\d+\]$', p)
            base = m.group(1) if m else p
            label = _TOKEN_LABELS.get(base, f"{{{p}}}")
            if m:
                label = label.rstrip("}") + "[:N]}"
            out.append(label)
    return "".join(out) + f"@{domain}"


def _run_inline_discovery(fein: str, emp_name: str) -> dict | None:
    """
    Run a quick inline ATS discovery from the UI.
    KG API → Wikidata P10311 → career probe. No Qwen3/Brave.
    Writes result to h1b_ats_discovery and returns the row.
    """
    import time
    from scripts.discover_h1b_ats import (
        kg_search, _sparql_batch_p10311, strip_legal_suffixes,
        discover_careers_url, upsert_discovery,
    )

    # Phase 1: KG API → canonical name + website + Freebase MID
    kg, _all_candidates = kg_search(emp_name)
    kg_mid         = None
    canonical_name = None
    website_url    = None
    canonical_source = None
    if kg:
        kg_mid         = kg.get("kg_mid")
        canonical_name = kg.get("name") or None
        website_url    = kg.get("url") or None
        canonical_source = "kg_api" if (canonical_name or website_url) else None
    if not canonical_name:
        canonical_name   = strip_legal_suffixes(emp_name) or None
        canonical_source = canonical_source or ("regex" if canonical_name != emp_name else None)

    # Phase 2: Wikidata P646 → P10311 (official jobs URL)
    wikidata_qid = jobs_url = None
    if kg_mid:
        sparql_result = _sparql_batch_p10311([kg_mid])
        wd = sparql_result.get(kg_mid, {})
        wikidata_qid = wd.get("qid")
        jobs_url     = wd.get("jobs_url")

    # Phase 3: career probe (skip if P10311 found)
    careers_url = jobs_url  # use Wikidata jobs URL if available
    detected_platform = detected_slug = None
    probe_error = None
    if jobs_url:
        _hit = _match_ats_from_url(jobs_url)
        if _hit:
            detected_platform = _hit["platform"]
            detected_slug     = _hit.get("slug")
    if not careers_url and website_url:
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as ex:
            future = ex.submit(discover_careers_url, website_url)
            try:
                careers_url, detected_platform, detected_slug, _last_status = future.result(
                    timeout=_INLINE_PROBE_TIMEOUT
                )
            except concurrent.futures.TimeoutError:
                probe_error = f"Career probe timed out after {_INLINE_PROBE_TIMEOUT}s"
                log.warning("Career-page probe timed out for %r", emp_name)
            except Exception as e:
                probe_error = str(e)
                log.warning("Career-page probe failed for %r: %s", emp_name, e)

    data = {
        "employer_fein":     fein,
        "employer_name":     emp_name,
        "canonical_name":    canonical_name,
        "canonical_source":  canonical_source,
        "wikidata_qid":      wikidata_qid,
        "kg_mid":            kg_mid,
        "website_url":       website_url,
        "jobs_url":          jobs_url,
        "careers_url":       careers_url,
        "detected_platform": detected_platform,
        "detected_slug":     detected_slug,
    }
    if probe_error:
        import streamlit as _st
        _st.warning(f"Careers probe failed: {probe_error}. Result saved as ATS unknown.")
    conn = get_conn()
    try:
        upsert_discovery(data, conn, dry_run=False)
    finally:
        conn.close()
    return data


def _match_ats_from_url(url: str) -> dict | None:
    """Run patterns.py on a user-pasted URL. Returns {platform, slug} or None."""
    try:
        from jobs.ats.patterns import match_ats_pattern
        return match_ats_pattern(url.strip())
    except Exception:
        return None


# ─────────────────────────────────────────────────────────────────────────────
# Sidebar
# ─────────────────────────────────────────────────────────────────────────────

with st.sidebar:
    st.title("🔎 Discover")
    st.divider()

    search       = st.text_input("Employer name", placeholder="e.g. Google")
    opts         = load_filter_options()
    state        = st.selectbox(
        "State",
        [""] + opts["states"],
        format_func=lambda x: "All states" if x == "" else x,
    )
    naics_prefix = st.text_input("NAICS prefix", placeholder="e.g. 54")
    soc_prefix   = st.text_input("SOC code prefix", placeholder="e.g. 15-1")

    st.divider()

    st.caption("Data completeness (combine freely)")
    ats_filter     = st.selectbox("ATS", _FILTER_OPTIONS)
    careers_filter = st.selectbox("Career page", _FILTER_OPTIONS)
    pd_filter      = st.selectbox("Public domain", _FILTER_OPTIONS)
    health_filter  = st.selectbox("Fetch health", _HEALTH_OPTIONS,
                                  help="Verdict from the full scans: Suspect = the last scan fell below the company's "
                                       "own normal range or did not finish; Failing = repeated bad scans or an empty "
                                       "board. Expected = you marked it as real.")

    priority_sel = st.multiselect(
        "My flags", list(_PRIORITY_ALL), default=list(_PRIORITY_ALL),
        format_func=lambda x: _PRIORITY_LABEL[x],
        help="Your own High / Maybe / Skip marks. Pick Unreviewed to see only companies you have not looked at yet.",
    )

    st.divider()

    h1b_dependent = st.checkbox("H1B dependent only")
    min_approval  = st.slider("Min approval rate (%)", 0, 100, 0, step=5)
    min_certified = st.number_input("Min certified (all-time)", min_value=0, value=0, step=10)

    st.divider()

    if _normalize_soc_prefix(soc_prefix):
        # SOC mode: ranking is by petitions for that SOC only, not the employer's all-time totals.
        _sort_options = [SOC_SORT_FILED, SOC_SORT_CERTIFIED, "Name A→Z"]
    else:
        _sort_options = [SORT_PETITIONS, "Total certified ↓", "Approval rate ↓", "Total filed ↓", "Name A→Z"]
    sort_by = st.selectbox("Sort by", _sort_options)
    limit = st.selectbox("Max results", [100, 500, 1000, 2000], index=1)

    st.divider()
    if st.button("🔄 Refresh", use_container_width=True):
        st.cache_data.clear()
        st.rerun()


# ─────────────────────────────────────────────────────────────────────────────
# ATS switches waiting for approval (docs/redetect-safe-switch-design.md)
# ─────────────────────────────────────────────────────────────────────────────

if st.session_state.get("ats_switch_notice"):
    st.warning(st.session_state.pop("ats_switch_notice"))

pending_ats = ats_switch.pending_switches()
if pending_ats:
    with st.expander(f"ATS switches waiting for approval ({len(pending_ats)})", expanded=True):
        st.caption("Re-detection found a different board. The current one stays in use until you approve.")
        for sw in pending_ats:
            info, yes, no = st.columns([6, 1, 1])
            info.text(
                f"{sw['company']}\n"
                f"current: {sw['old_platform']}  {sw['old_slug']}  ({sw['old_result']})\n"
                f"new:     {sw['new_platform']}  {sw['new_slug']}  ({sw['new_jobs']} jobs)"
            )
            approved = yes.button("Approve", key=f"sw_yes_{sw['id']}")
            rejected = no.button("Reject", key=f"sw_no_{sw['id']}")
            if approved or rejected:
                if not (ats_switch.approve if approved else ats_switch.reject)(sw["id"]):
                    st.session_state["ats_switch_notice"] = (
                        f"{sw['company']}: nothing changed. The proposal was already resolved, "
                        "or the company's board changed since it was made."
                    )
                st.cache_data.clear()
                st.rerun()

# ─────────────────────────────────────────────────────────────────────────────
# Load data
# ─────────────────────────────────────────────────────────────────────────────

df = load_employers(
    search=search,
    state=state,
    naics_prefix=naics_prefix,
    soc_prefix=soc_prefix,
    h1b_dependent=h1b_dependent,
    min_approval=float(min_approval),
    min_certified=int(min_certified),
    sort_by=sort_by,
    limit=int(limit),
    ats_filter=ats_filter,
    careers_filter=careers_filter,
    pd_filter=pd_filter,
    health_filter=health_filter,
    priority_filter=tuple(priority_sel),
)


# ─────────────────────────────────────────────────────────────────────────────
# Metrics
# ─────────────────────────────────────────────────────────────────────────────

_pc = load_priority_counts()
st.caption(
    f"My flags — ⭐ {_pc['high']:,} · 🤔 {_pc['maybe']:,} · 🚫 {_pc['skip']:,} · Unreviewed {_pc['unreviewed']:,}"
)
m1, m2, m3, m4 = st.columns(4)
m1.metric("Employers shown", f"{len(df):,}")
m2.metric("States", df["employer_state"].nunique() if not df.empty else 0)
m3.metric(
    "Avg approval rate",
    f"{df['approval_rate'].mean() * 100:.1f}%"
    if not df.empty and df["approval_rate"].notna().any()
    else "—",
)
if "soc_filed" in df.columns:
    m4.metric("Filed (this SOC)", f"{int(df['soc_filed'].sum()):,}" if not df.empty else "0")
else:
    m4.metric(
        "Total certified",
        f"{int(df['total_certified'].sum()):,}" if not df.empty else "0",
    )

st.divider()


# ─────────────────────────────────────────────────────────────────────────────
# Employer table
# ─────────────────────────────────────────────────────────────────────────────

if df.empty:
    st.info("No employers match the current filters.")
    st.stop()

_soc_mode = "soc_filed" in df.columns
if _soc_mode:
    st.caption(
        f"SOC {_normalize_soc_prefix(soc_prefix)}: ranked by petitions filed for this SOC only. "
        "'Filed'/'Certified' are the employer's all-time totals across every occupation."
    )
display = df[
    (["soc_filed", "soc_certified"] if _soc_mode else []) + [
        "priority_level", "employer_name", "petition_count", "ats_platform", "fetch_health", "careers_url", "public_domain",
        "employer_city", "employer_state", "naics_code",
        "total_filed", "total_certified", "approval_rate", "h1b_dependent", "quarters_count",
    ]
].copy()

# Rank 1..N in the table's current sort order (petition count by default), so you can see how far down the list you are.
display.insert(0, "#", range(1, len(display) + 1))

display["priority_level"] = display["priority_level"].map(_PRIORITY_ICON).fillna("")
display["fetch_health"] = display["fetch_health"].map(
    lambda s: f"{_HEALTH_ICON[s]} {s}" if s in _HEALTH_ICON else "")

display["approval_rate"] = (display["approval_rate"] * 100).round(1)
display["h1b_dependent"] = display["h1b_dependent"].map({True: "✓", False: "", None: ""}).fillna("")

display.rename(columns={
    "soc_filed":       "SOC Filed",
    "soc_certified":   "SOC Certified",
    "priority_level":  "Flag",
    "employer_name":   "Employer",
    "petition_count":  "Petitions",
    "ats_platform":    "ATS",
    "fetch_health":    "Fetch",
    "careers_url":     "Career page",
    "public_domain":   "Public domain",
    "employer_city":   "City",
    "employer_state":  "State",
    "naics_code":      "NAICS",
    "total_filed":     "Filed",
    "total_certified": "Certified",
    "approval_rate":   "Approval %",
    "h1b_dependent":   "H1B Dep.",
    "quarters_count":  "Qtrs",
}, inplace=True)

selected = st.dataframe(
    display,
    use_container_width=True,
    hide_index=True,
    on_select="rerun",
    selection_mode="single-row",
    column_config={
        "#":          st.column_config.NumberColumn("#", format="%d", width="small"),
        "Flag":       st.column_config.TextColumn("Flag", width="small"),
        "Approval %": st.column_config.NumberColumn("Approval %", format="%.1f%%"),
        "SOC Filed":    st.column_config.NumberColumn("SOC Filed",     format="%d"),
        "SOC Certified": st.column_config.NumberColumn("SOC Certified", format="%d"),
        "Petitions":  st.column_config.NumberColumn("Petitions",  format="%d"),
        "Career page": st.column_config.LinkColumn("Career page"),
        "Filed":      st.column_config.NumberColumn("Filed",      format="%d"),
        "Certified":  st.column_config.NumberColumn("Certified",  format="%d"),
        "Qtrs":       st.column_config.NumberColumn("Qtrs",       format="%d"),
    },
)


# ─────────────────────────────────────────────────────────────────────────────
# Employer detail panel — shown when a row is selected
# ─────────────────────────────────────────────────────────────────────────────

sel_rows = selected.selection.rows if selected.selection else []
if not sel_rows:
    st.stop()

emp  = df.iloc[sel_rows[0]]
fein = emp["employer_fein"]
name = emp["employer_name"]

# Purge editor session state from the previous company so stale widget
# values don't bleed into this render cycle.
if st.session_state.get("_last_fein") != fein:
    _stale_prefixes = ("edit_careers_", "edit_jobs_", "edit_apply_",
                       "input_edit_", "save_edit_", "cancel_edit_")
    for _k in list(st.session_state.keys()):
        if any(_k.startswith(_p) for _p in _stale_prefixes):
            del st.session_state[_k]
    st.session_state["_last_fein"] = fein

st.divider()
st.subheader(name)
st.caption(
    f"{emp['employer_city'] or '—'}, {emp['employer_state'] or '—'}"
    f"  ·  FEIN: `{fein}`"
    f"  ·  NAICS: `{emp['naics_code'] or '—'}`"
)

_cur_level = emp["priority_level"] if emp["priority_level"] in _PRIORITY_ICON else None
_flag_opts = ["high", "maybe", "skip", "clear"]
_flag_label = {**_PRIORITY_LABEL, "clear": "Clear"}
_new_level = st.radio(
    "My flag", _flag_opts, index=_flag_opts.index(_cur_level) if _cur_level else None,
    format_func=lambda x: _flag_label[x], horizontal=True, key=f"priority_{fein}",
)
# "clear" means no flag, so compare against None — otherwise the radio's stored "clear" would re-trigger forever.
if _new_level is not None and (None if _new_level == "clear" else _new_level) != _cur_level:
    _ok = (discover_priority.clear_level(fein) if _new_level == "clear"
           else discover_priority.set_level(fein, _new_level))
    if _ok:
        load_employers.clear()
        load_priority_counts.clear()
        st.rerun()
    else:
        st.error("Could not save the flag.")

disc = load_ats_discovery(fein)
_canonical =(disc or {}).get("canonical_name") or None

col_chart, col_meta = st.columns([3, 1])

with col_chart:
    yearly = load_employer_yearly(fein)
    if not yearly.empty:
        chart_df = yearly.set_index("year")[["certified", "denied", "withdrawn"]]
        st.bar_chart(chart_df, color=["#2196F3", "#F44336", "#9E9E9E"])
        st.caption("Year-over-year LCA filings: certified / denied / withdrawn")
    else:
        st.info("No yearly breakdown available.")

with col_meta:
    rate     = emp["approval_rate"]
    h1b      = emp["h1b_dependent"]
    wv       = emp["willful_violator"]
    quarters = emp["quarters_count"]

    rate_str     = f"{rate * 100:.1f}%" if (rate is not None and not pd.isna(rate)) else "—"
    quarters_str = "0" if (quarters is None or pd.isna(quarters)) else str(int(quarters))

    st.markdown("**Summary**")
    st.markdown(f"Filed: **{emp['total_filed']:,}**")
    st.markdown(f"Certified: **{emp['total_certified']:,}**")
    st.markdown(f"Denied: **{emp['total_denied']:,}**")
    st.markdown(f"Positions: **{emp['total_positions']:,}**")
    st.markdown(f"Approval: **{rate_str}**")
    st.markdown(f"H1B dependent: **{'Yes' if h1b is True else ('No' if h1b is False else '—')}**")
    st.markdown(f"Willful violator: **{'⚠️ Yes' if wv else 'No'}**")
    st.markdown(f"Quarters: **{quarters_str}**")

    st.divider()

    existing_status = _pipeline_status(name, _canonical)
    if existing_status:
        st.success(f"In pipeline — {existing_status}")
    else:
        pipeline_name = _canonical if _canonical and _canonical != "—" else name
        if st.button("➕ Add to pipeline", use_container_width=True, type="primary"):
            try:
                inserted = add_prospective_company(pipeline_name, priority=0)
                if inserted:
                    st.success("Added to pipeline!")
                    st.rerun()
                else:
                    st.info("Already in pipeline.")
            except Exception as exc:
                log.exception("Failed to add %r to pipeline", name)
                st.error(f"Error: {exc}")

# SOC breakdown + top job titles
st.divider()
col_soc, col_titles = st.columns([3, 2])

with col_soc:
    st.markdown("**SOC breakdown** (top 20 by certified)")
    soc = load_employer_soc(fein)
    if not soc.empty:
        soc.rename(columns={
            "soc_code":        "SOC code",
            "soc_title":       "Title",
            "total_filed":     "Filed",
            "total_certified": "Certified",
            "total_positions": "Positions",
        }, inplace=True)
        st.dataframe(soc, use_container_width=True, hide_index=True)
    else:
        st.info("No SOC breakdown available.")

with col_titles:
    st.markdown("**Top job titles**")
    titles_raw = emp.get("top_job_titles")
    if titles_raw:
        if isinstance(titles_raw, str):
            try:
                titles_raw = json.loads(titles_raw)
            except json.JSONDecodeError:
                titles_raw = None

        if isinstance(titles_raw, dict):
            for title, count in sorted(titles_raw.items(), key=lambda x: -(int(x[1]) if x[1] is not None else 0))[:10]:
                try:
                    c_int = int(count)
                except (TypeError, ValueError):
                    c_int = None
                st.markdown(f"- {title} *({c_int:,})*" if c_int is not None else f"- {title}")
        elif isinstance(titles_raw, list):
            for item in titles_raw[:10]:
                if isinstance(item, dict):
                    t = item.get("title", "—")
                    c = item.get("count")
                    try:
                        c_int = int(c) if c is not None else None
                    except (TypeError, ValueError):
                        c_int = None
                    st.markdown(f"- {t} *({c_int:,})*" if c_int is not None else f"- {t}")
                else:
                    st.markdown(f"- {item}")
        else:
            st.info("No job title data available.")
    else:
        st.info("No job title data available.")


# ─────────────────────────────────────────────────────────────────────────────
# USCIS petition panel
# ─────────────────────────────────────────────────────────────────────────────

st.divider()
st.markdown("#### USCIS H-1B Petitions (FY2024-FY2026)")

uscis = load_uscis_petitions(fein, name)

if uscis.empty:
    st.info("No USCIS petition data found for this employer. Ingest FY2024-FY2026 files via `process_uscis_h1b.py` to populate.")
else:
    _approval_cols = [
        "new_employment_approval", "continuation_approval",
        "change_same_employer_approval", "new_concurrent_approval",
        "change_of_employer_approval", "amended_approval",
    ]
    _denial_cols = [
        "new_employment_denial", "continuation_denial",
        "change_same_employer_denial", "new_concurrent_denial",
        "change_of_employer_denial", "amended_denial",
    ]

    new_sponsorships = int((uscis["new_employment_approval"] + uscis["change_of_employer_approval"]).sum())
    total_approvals  = int(uscis[_approval_cols].sum().sum())
    total_denials    = int(uscis[_denial_cols].sum().sum())
    total_petitions  = total_approvals + total_denials
    uscis_rate       = f"{total_approvals / total_petitions * 100:.1f}%" if total_petitions > 0 else "—"

    u1, u2, u3, u4 = st.columns(4)
    u1.metric(
        "New sponsorships",
        f"{new_sponsorships:,}",
        help="New Employment + Change of Employer approvals — workers actively brought in on H1B",
    )
    u2.metric("Total approvals", f"{total_approvals:,}")
    u3.metric("Total petitions", f"{total_petitions:,}")
    u4.metric("USCIS approval rate", uscis_rate)

    # Stacked bar: group into 4 meaningful buckets per fiscal year
    chart_data = uscis.set_index("fiscal_year").assign(
        **{
            "Active sponsorship":  lambda d: d["new_employment_approval"] + d["change_of_employer_approval"],
            "Continuations":       lambda d: d["continuation_approval"],
            "Other approvals":     lambda d: d["new_concurrent_approval"] + d["change_same_employer_approval"] + d["amended_approval"],
            "Denials":             lambda d: d[_denial_cols].sum(axis=1),
        }
    )[["Active sponsorship", "Continuations", "Other approvals", "Denials"]]

    st.bar_chart(chart_data, color=["#2196F3", "#4CAF50", "#9E9E9E", "#F44336"])
    st.caption(
        "Active sponsorship = New Employment + Change of Employer approvals  ·  "
        "Continuations = renewals of existing H1B workers"
    )

    with st.expander("Full petition breakdown by year"):
        breakdown = uscis.set_index("fiscal_year").rename(columns={
            "new_employment_approval":       "New Emp ✓",
            "new_employment_denial":         "New Emp ✗",
            "continuation_approval":         "Continuation ✓",
            "continuation_denial":           "Continuation ✗",
            "change_same_employer_approval": "Same Emp Chg ✓",
            "change_same_employer_denial":   "Same Emp Chg ✗",
            "new_concurrent_approval":       "Concurrent ✓",
            "new_concurrent_denial":         "Concurrent ✗",
            "change_of_employer_approval":   "Chg Employer ✓",
            "change_of_employer_denial":     "Chg Employer ✗",
            "amended_approval":              "Amended ✓",
            "amended_denial":                "Amended ✗",
        })
        st.dataframe(breakdown, use_container_width=True)


# ─────────────────────────────────────────────────────────────────────────────
# Email Patterns panel
# ─────────────────────────────────────────────────────────────────────────────

st.divider()
st.markdown("#### Email Patterns")

email_data = load_email_data(fein)

if email_data is None:
    st.info("No email data yet for this employer. Run `process_dol_lca.py` to populate.")
else:
    domain_counts: dict = email_data["domain_counts"]
    assigned      = email_data["assigned_domain"]
    confidence    = email_data["confidence"]
    low_conf      = email_data["low_confidence"]
    total_emails  = email_data["total_emails"]
    patterns      = email_data["patterns"]
    total_personal = email_data["total_unique_personal"]

    em1, em2 = st.columns([1, 2])

    with em1:
        if assigned:
            conf_str = f"{confidence * 100:.0f}%" if confidence is not None and not pd.isna(confidence) else "—"
            conf_help = "Fraction of LCA emails that match the assigned domain. Low confidence = ambiguous."
            st.metric("Assigned email domain", assigned,
                      delta="⚠ low confidence" if low_conf else None,
                      delta_color="off" if low_conf else "normal",
                      help=conf_help)
            st.caption(f"Confidence: {conf_str}  ·  {total_emails:,} total LCA emails")
        else:
            st.info("No email domain assigned yet.")

        # Domain distribution
        if domain_counts:
            sorted_domains = sorted(domain_counts.items(), key=lambda x: -x[1])[:8]
            st.markdown("**Email domain distribution**")
            for dom, cnt in sorted_domains:
                pct = cnt / total_emails * 100 if total_emails else 0
                marker = " ✓" if dom == assigned else ""
                st.progress(min(pct / 100, 1.0), text=f"`{dom}`{marker}  {cnt:,} ({pct:.0f}%)")

    with em2:
        if patterns and assigned:
            st.markdown(f"**Email format patterns** — `@{assigned}`")
            st.caption(f"Detected from {total_personal:,} unique personal LCA contacts (≥5% threshold)")
            for p in sorted(patterns, key=lambda x: -(x.get("probability") or 0)):
                prob     = p.get("probability") or 0
                example  = p.get("example_local", "")
                pid      = p.get("pattern_id", "")
                fmt      = _fmt_pattern(pid, assigned)
                has_digit = p.get("has_digit", False)
                digit_note = "  `+digit`" if has_digit else ""
                st.progress(
                    min(prob, 1.0),
                    text=f"`{fmt}`{digit_note}  —  **{prob*100:.0f}%**  *(e.g. `{example}@{assigned}`)*",
                )
        elif assigned:
            st.info(f"No patterns yet for `{assigned}`. Run `build_email_patterns.py` to populate.")
        else:
            st.info("Assign an email domain first to see format patterns.")

# ─────────────────────────────────────────────────────────────────────────────
# ATS Discovery panel
# ─────────────────────────────────────────────────────────────────────────────

st.divider()
st.markdown("#### ATS Discovery")

# ca_entries / pipeline_st are computed before the disc branch: the review panel
# further down renders even when there is no h1b_ats_discovery row for this employer.
ca_entries = load_company_ats_entries(fein)
_domain_hint = next((ca.get("domain") for ca in ca_entries if ca.get("domain")), None)
pipeline_st = _pipeline_status(
    name,
    (disc or {}).get("canonical_name") or None,
    domain=_domain_hint or (disc or {}).get("website_url"),
)
# Whether the pipeline really scans this company (is_monitored + usable ATS),
# as opposed to merely having a row — drives the enable/message decisions.
pipeline_monitored = _pipeline_monitored(
    name,
    (disc or {}).get("canonical_name") or None,
    domain=_domain_hint or (disc or {}).get("website_url"),
)

# One-shot result of the last Re-detect (set just before st.rerun(), which would
# otherwise discard a message rendered in the same run).
_flash = st.session_state.pop(f"redetect_flash_{fein}", None)
if _flash:
    st.success(_flash)

if disc is None:
    st.info("No discovery data yet for this employer.")
    if st.button("Run ATS discovery", key=f"run_disc_{fein}"):
        with st.spinner("Querying KG API + Wikidata + probing careers page …"):
            try:
                disc = _run_inline_discovery(fein, name)
                st.cache_data.clear()
                st.rerun()
            except Exception as exc:
                log.exception("Inline discovery failed for %r", name)
                st.error(f"Discovery failed: {exc}")
else:
    # ── Info row ─────────────────────────────────────────────────────────────
    d1, d2, d3, d4 = st.columns(4)

    canonical = disc.get("canonical_name") or "—"
    source    = disc.get("canonical_source") or ""
    source_label = _SOURCE_LABELS.get(source, source)
    d1.markdown(f"**Brand name**\n\n{canonical}")
    if source_label:
        d1.caption(f"Source: {source_label}")

    website = disc.get("website_url")
    if website:
        d2.markdown(f"**Website**\n\n[{website}]({website})")
    else:
        d2.markdown("**Website**\n\n—")

    careers  = disc.get("careers_url")
    jobs_url = disc.get("jobs_url")

    def _url_editor(
        container, title: str, db_col: str, key_prefix: str,
        current_val: str | None,
        display_md: str | None = None,
        caption: str | None = None,
    ) -> None:
        """Inline URL editor: show value + Edit button, or text input + Save/Cancel.

        current_val  — the actual URL stored in the DB (used in the text input).
        display_md   — optional markdown override for the read-only view; falls
                       back to a link on current_val, then "—".
        """
        _ALLOWED_COLS = frozenset({"careers_url", "jobs_url", "sample_apply_url"})
        if db_col not in _ALLOWED_COLS:
            raise ValueError(f"_url_editor: forbidden column {db_col!r}")
        _sk = f"{key_prefix}_{fein}"
        container.markdown(f"**{title}**")
        if st.session_state.get(_sk):
            new_val = container.text_input(
                title, value=current_val or "",
                key=f"input_{key_prefix}_{fein}",
                label_visibility="collapsed",
            )
            c1, c2 = container.columns(2)
            if c1.button("Save", key=f"save_{key_prefix}_{fein}", type="primary"):
                _to_save = new_val.strip() or None
                if _to_save and not _to_save.startswith(("http://", "https://")):
                    container.error("URL must start with http:// or https://")
                else:
                    conn = get_conn()
                    try:
                        if db_col == "careers_url":
                            conn.execute(
                                """
                                INSERT INTO fein_domain_map (employer_fein, careers_url, updated_at)
                                VALUES (%s, %s, NOW())
                                ON CONFLICT (employer_fein) DO UPDATE
                                    SET careers_url = EXCLUDED.careers_url, updated_at = NOW()
                                """,
                                (fein, _to_save),
                            )
                        else:
                            conn.execute(
                                f"UPDATE h1b_ats_discovery SET {db_col} = %s WHERE employer_fein = %s",
                                (_to_save, fein),
                            )
                        conn.commit()
                    finally:
                        conn.close()
                    st.session_state.pop(_sk, None)
                    load_ats_discovery.clear()
                    st.rerun()
            if c2.button("Cancel", key=f"cancel_{key_prefix}_{fein}"):
                st.session_state.pop(_sk, None)
                st.rerun()
        else:
            shown = display_md or (f"[{current_val}]({current_val})" if current_val else "—")
            container.markdown(shown)
            if caption:
                container.caption(caption)
            if container.button("Edit", key=f"edit_{key_prefix}_btn_{fein}"):
                st.session_state[_sk] = True
                st.rerun()

    # ── Careers page (editable) + live verification badge ────────────────────
    _url_editor(d3, "Careers page", "careers_url", "edit_careers", careers)
    if careers:
        _trigger_careers_check(careers, fein)  # no-op if already in-flight
        with d3:
            _careers_verify_badge(fein, careers)

    # ── Official jobs URL (editable) ──────────────────────────────────────────
    if jobs_url and jobs_url != careers:
        _jobs_display_md = f"[{jobs_url}]({jobs_url})"
        _jobs_caption    = "Source: Wikidata P10311"
    elif jobs_url:
        _jobs_display_md = "*(same as careers page)*"
        _jobs_caption    = None
    else:
        _jobs_display_md = None
        _jobs_caption    = None
    _url_editor(d4, "Official jobs URL", "jobs_url", "edit_jobs",
                jobs_url, display_md=_jobs_display_md, caption=_jobs_caption)

    # ── Sample apply URL (one real listing URL for manual review) ────────────
    apply_col, _ = st.columns([2, 3])
    _url_editor(
        apply_col,
        "Sample apply URL",
        "sample_apply_url",
        "edit_apply",
        disc.get("sample_apply_url"),
        caption="Paste a real job listing URL from this ATS to confirm before adding to monitoring",
    )

    # ── Wikidata detail row ───────────────────────────────────────────────────
    if source == "wikidata":
        with st.expander("🌐 Wikidata details", expanded=False):
            wd_cols = st.columns(3)
            wd_cols[0].markdown(f"**Entity label**\n\n{canonical}")
            if website:
                wd_cols[1].markdown(f"**Official site (P856)**\n\n[{website}]({website})")
            else:
                wd_cols[1].markdown("**Official site (P856)**\n\n—")
            # Link to Wikidata search so user can inspect the entity directly
            wd_search = f"https://www.wikidata.org/w/index.php?search={quote_plus(canonical)}"
            wd_cols[2].markdown(f"**Wikidata**\n\n[Search on Wikidata ↗]({wd_search})")

    # ── Glassdoor + Crunchbase links ─────────────────────────────────────────
    glassdoor_id  = disc.get("glassdoor_id")
    crunchbase_id = disc.get("crunchbase_id")
    if glassdoor_id or crunchbase_id:
        ext_cols = st.columns(2)
        if glassdoor_id:
            gd_url = f"https://www.glassdoor.com/Overview/Working-at-EI_IE{glassdoor_id}.htm"
            ext_cols[0].markdown(f"**Glassdoor**\n\n[View on Glassdoor ↗]({gd_url})")
        if crunchbase_id:
            cb_url = f"https://www.crunchbase.com/organization/{crunchbase_id}"
            ext_cols[1].markdown(f"**Crunchbase**\n\n[View on Crunchbase ↗]({cb_url})")

    # ── ATS badge ────────────────────────────────────────────────────────────
    platform = disc.get("detected_platform")
    slug     = disc.get("detected_slug")
    monitored = disc.get("is_monitored", False)

    ca_any_monitored = any(ca.get("is_monitored") for ca in (ca_entries or []))

    st.markdown("")  # spacing

    if platform:
        badge_col, action_col = st.columns([2, 3])
        badge_col.success(f"ATS detected: **{platform}**" + (f"  ·  slug: `{slug}`" if slug else ""))

        with action_col:
            if ca_any_monitored:
                st.info("Monitored via ATS detection — see entries below")
            elif pipeline_monitored:
                st.info(f"Already monitored via the prospective pipeline — {pipeline_st}")
            elif pipeline_st:
                st.caption(f"In the prospective pipeline ({pipeline_st}) but not monitored "
                           "— enable it on the matching entry below.")
            else:
                st.caption("Not monitored yet — enable it on the matching entry below.")
    else:
        st.warning("ATS not detected. Fix the careers page above and re-detect, or paste a "
                   "direct job URL below.")

    # ── Re-detect / job-URL control ──────────────────────────────────────────
    # One button. With a job URL: match it against the known URL patterns and write
    # the result to company_ats (no worker). Without one: queue the enrichment +
    # discover workers for a forced re-probe.
    checked = disc.get("last_checked")
    if checked:
        checked_str = str(checked)[:16].replace("T", " ")
        st.caption(f"Last checked: {checked_str}")

    st.markdown("**Re-detect ATS**")
    job_url_in = st.text_input(
        "Direct job URL (optional)",
        placeholder="https://acme.wd5.myworkdayjobs.com/External/job/…  — leave empty for normal detection",
        key=f"redetect_job_url_{fein}",
    )
    _target_id = None
    # custom entries are never overwritten from here (see db/company_ats_admin.py)
    _targets = [ca for ca in ca_entries if ca.get("platform") != "custom"]
    if job_url_in.strip() and len(_targets) > 1:
        _opts = {f"{ca['platform']} · {ca['slug']} · {ca['domain']}": ca["id"] for ca in _targets}
        _pick = st.selectbox("Overwrite which entry?", list(_opts), key=f"redetect_target_{fein}")
        _target_id = _opts[_pick]
    elif job_url_in.strip() and len(_targets) == 1:
        _target_id = _targets[0]["id"]

    if st.button("Re-detect ATS", key=f"redetect_btn_{fein}", type="primary"):
        try:
            if job_url_in.strip():
                hit, err = match_job_url(job_url_in)
                if err:
                    st.error(err)
                else:
                    # Enable immediately unless the prospective pipeline already scans this company.
                    _enable = not pipeline_monitored
                    if _target_id is not None:
                        ok, msg = update_company_ats_row(
                            _target_id, hit["platform"], hit["slug"], enable=_enable)
                    else:
                        _dom = _norm_domain(_domain_hint or website)
                        ok, msg = insert_company_ats_row(
                            fein, _dom, canonical if canonical != "—" else name,
                            hit["platform"], hit["slug"], enable=_enable)
                    if ok:
                        load_company_ats_entries.clear()
                        st.session_state[f"redetect_flash_{fein}"] = msg + (
                            " — monitoring enabled, scanned within ~5 minutes."
                            if _enable else " — saved; already monitored via the "
                            "prospective pipeline, so monitoring was not enabled.")
                        st.rerun()
                    else:
                        st.error(msg)
            else:
                ok, msg = queue_redetect(fein, _get_redis())
                (st.success if ok else st.error)(msg)
        except Exception as exc:
            log.exception("Re-detect failed for %r", name)
            st.error(f"Error: {exc}")

# ─────────────────────────────────────────────────────────────────────────────
# company_ats review panel — flip is_monitored after manual review
# ─────────────────────────────────────────────────────────────────────────────

if ca_entries:
    st.divider()
    st.markdown("#### Detected ATS entries (pending review)")
    st.caption(
        "These entries were discovered by the H-1B ATS pipeline. "
        "Toggle **Monitor** to start job tracking once you've confirmed the slug is correct."
    )
    health_by_key = load_company_health(tuple(f"ca:{ca['id']}" for ca in ca_entries))
    for ca in ca_entries:
        ca_id       = ca["id"]
        ca_platform = ca.get("platform", "unknown")
        ca_slug     = ca.get("slug", "")
        ca_domain   = ca.get("domain", "")
        ca_monitored = bool(ca.get("is_monitored"))
        ca_status   = ca.get("status", "pending")
        ca_source   = ca.get("source", "")
        ca_health   = health_by_key.get(f"ca:{ca_id}")
        ca_problem  = bool(ca_health) and ca_health["state"] != "ok"
        ca_expected = ca_problem and ca_health.get("expected_state") == ca_health["state"]

        badge = "🟢 Monitored" if ca_monitored else "⚪ Pending review"
        if ca_problem:
            badge += f"  {_HEALTH_ICON[ca_health['state']]} fetch {ca_health['state']}" + (" (expected)" if ca_expected else "")
        with st.expander(
            f"{badge}  ·  {ca_platform}  ·  `{ca_slug}`  ·  {ca_domain}",
            expanded=(not ca_monitored) or (ca_problem and not ca_expected),
        ):
            if ca_health:
                st.caption(_health_detail(ca_health))
            if ca_problem:
                if ca_expected:
                    if st.button("Report this again", key=f"ca_unexpect_{ca_id}",
                                 help="Undo 'Mark as expected' — the daily digest lists it again."):
                        company_health.clear_expected(f"ca:{ca_id}")
                        load_company_health.clear()
                        load_employers.clear()
                        st.rerun()
                else:
                    if st.button("Mark as expected", key=f"ca_expect_{ca_id}",
                                 help="This is the real state of the board (it shrank, or the site changed). "
                                      "The daily digest stops listing it; if the state changes again "
                                      "(e.g. suspect → failing) it is reported again."):
                        company_health.mark_expected(f"ca:{ca_id}")
                        load_company_health.clear()
                        load_employers.clear()
                        st.rerun()

            info_cols = st.columns(3)
            info_cols[0].markdown(f"**Platform**\n\n{ca_platform}")
            info_cols[1].markdown(f"**Slug**\n\n`{ca_slug}`")
            info_cols[2].markdown(f"**Domain**\n\n{ca_domain}")

            meta_cols = st.columns(3)
            meta_cols[0].markdown(f"**Source**\n\n{ca_source}")
            meta_cols[1].markdown(f"**Status**\n\n{ca_status}")
            meta_cols[2].markdown(f"**Priority**\n\n{ca.get('priority', 0):,}")

            if ca.get("stale_since") is not None and not pd.isna(ca.get("stale_since")):
                st.warning("Marked stale by the redetect — this entry is not being scanned. "
                           "Saving an edit below clears the flag.")

            with st.expander("Edit platform / slug"):
                _plats = editable_platforms()
                if ca_platform == "custom":
                    st.caption("Custom ATS entries can't be edited here — use the prospective form.")
                else:
                    with st.form(key=f"ca_edit_form_{ca_id}"):
                        _new_plat = st.selectbox(
                            "Platform", _plats,
                            index=_plats.index(ca_platform) if ca_platform in _plats else 0,
                            key=f"ca_edit_plat_{ca_id}",
                        )
                        _new_slug = st.text_input(
                            "Slug (JSON object for workday, oracle_hcm and other JSON platforms)",
                            value=ca_slug or "", key=f"ca_edit_slug_{ca_id}",
                        )
                        _saved = st.form_submit_button("Save", type="primary")
                    if _saved:
                        _ok, _msg = update_company_ats_row(ca_id, _new_plat, _new_slug)
                        if _ok:
                            load_company_ats_entries.clear()
                            st.rerun()
                        else:
                            st.error(_msg)

            st.markdown("")
            btn_label = "Disable monitoring" if ca_monitored else "Enable monitoring"
            btn_type  = "secondary" if ca_monitored else "primary"
            already_in_pipeline = pipeline_monitored and not ca_monitored
            btn_disabled = (not ca_monitored and not ca_slug) or already_in_pipeline
            if already_in_pipeline:
                st.caption(f"Already monitored via pipeline ({pipeline_st}) — disable that first")
            if st.button(btn_label, key=f"ca_toggle_{ca_id}", type=btn_type,
                         disabled=btn_disabled):
                new_val = not ca_monitored
                try:
                    conn = get_conn()
                    try:
                        conn.execute(
                            "UPDATE company_ats SET is_monitored = %s, reviewed_at = NOW() "
                            "WHERE id = %s",
                            (new_val, ca_id),
                        )
                        conn.commit()
                    finally:
                        conn.close()
                    load_company_ats_entries.clear()
                    st.rerun()
                except Exception as exc:
                    log.exception("Failed to toggle is_monitored for company_ats id=%s", ca_id)
                    st.error("Failed to update monitoring status. Check logs for details.")
