# db/schema.py — Database schema creation and cleanup (PostgreSQL)
#
# All DDL uses PostgreSQL syntax:
#   BIGSERIAL PRIMARY KEY   instead of INTEGER PRIMARY KEY AUTOINCREMENT
#   BYTEA                   instead of BLOB
#   CITEXT                  instead of TEXT … COLLATE NOCASE (citext extension)
#   CURRENT_DATE            instead of DATE('now')
#   ADD COLUMN IF NOT EXISTS instead of try/except OperationalError
#   is_valid_json()         custom PL/pgSQL function replaces json_valid()
#   json_extract_text()     custom PL/pgSQL function replaces json_extract()
#
# Phase 1 tables added here (previously planned for separate migration):
#   seen_job_ids        — incremental dedup: one row per (company, job_id)
#   company_poll_stats  — per-company adaptive polling state (Phase 5)
#   adaptive_poll_metrics — daily observability metrics (Phase 8)

import os
import re
import time
from datetime import datetime, timedelta, timezone

from db.connection import get_conn
from db.schema_autofill import create_autofill_tables
from db.schema_auth import create_auth_tables
from config import (
    RETENTION_OUTREACH_SENT,
    RETENTION_OUTREACH_PENDING,
    RETENTION_OUTREACH_FAILED,
    RETENTION_JOB_CACHE,
    RETENTION_MODEL_USAGE,
    RETENTION_CAREERSHIFT_QUOTA,
    RETENTION_QUOTA_ALERTS,
    RETENTION_MONITOR_STATS,
    APPLICATION_AUTO_CLOSE_DAYS,
    VERIFY_FILLED_RETENTION,
    RETENTION_VERIFY_FILLED_STATS,
    RETENTION_COVERAGE_STATS,
    RETENTION_API_HEALTH,
    RETENTION_PIPELINE_ALERTS,
    RETENTION_SCAN_HEALTH_DAYS,
    RETENTION_ADAPTIVE_POLL_METRICS_DAYS,
    RETENTION_ATS_SWITCH_DAYS,
    RETENTION_WORKER_SCALING_EVENTS_DAYS,
    RETENTION_CUSTOM_ATS_DIAGNOSTIC,
    DIAGNOSTICS_AUTO_RESOLVED_DAYS,
    RETENTION_ENRICHMENT_METRICS_DAYS,
    RETENTION_EXTERNAL_API_HEALTH,
)


# ─────────────────────────────────────────
# CLEANUP HELPERS
# ─────────────────────────────────────────

def _cleanup_monitor_stats(c):
    cutoff = (datetime.now() - timedelta(days=RETENTION_MONITOR_STATS)).strftime("%Y-%m-%d")
    c.execute("DELETE FROM monitor_stats WHERE date < %s", (cutoff,))


def _cleanup_auto_close_applications(c):
    """Auto-close active applications older than APPLICATION_AUTO_CLOSE_DAYS."""
    cutoff = (datetime.now() - timedelta(days=APPLICATION_AUTO_CLOSE_DAYS)).strftime("%Y-%m-%d")
    c.execute("""
        UPDATE applications
        SET status = 'closed'
        WHERE status = 'active'
        AND applied_date < %s
    """, (cutoff,))


def _cleanup_closed_application_recruiters(c):
    """
    Delete application_recruiters rows for closed applications.
    Runs after _cleanup_auto_close_applications to catch newly closed ones.
    """
    c.execute("""
        DELETE FROM application_recruiters
        WHERE application_id IN (
            SELECT id FROM applications
            WHERE status = 'closed'
        )
    """)


def _cleanup_mark_resolved_diagnostics(c):
    """Mark diagnostics resolved older than DIAGNOSTICS_AUTO_RESOLVED_DAYS."""
    cutoff = (datetime.now() - timedelta(days=DIAGNOSTICS_AUTO_RESOLVED_DAYS)).strftime("%Y-%m-%d")
    c.execute("""
        UPDATE custom_ats_diagnostics
        SET resolved = 1,
            resolved_at = NOW()
        WHERE resolved = 0
        AND created_at < %s
    """, (cutoff,))


def _cleanup_resolved_diagnostics(c):
    """
    Delete resolved diagnostics older than RETENTION_CUSTOM_ATS_DIAGNOSTIC days.
    Retention is measured from resolved_at (when it was resolved), not created_at.
    """
    cutoff = (datetime.now() - timedelta(days=RETENTION_CUSTOM_ATS_DIAGNOSTIC)).isoformat()
    c.execute("""
        DELETE FROM custom_ats_diagnostics
        WHERE resolved = 1
          AND COALESCE(resolved_at, created_at) < %s
    """, (cutoff,))


def _cleanup_expired_ai_cache(c):
    c.execute("DELETE FROM ai_cache WHERE expires_at <= NOW()")


def _cleanup_expired_jobs(c):
    cutoff = int(time.time()) - RETENTION_JOB_CACHE * 86400
    c.execute("DELETE FROM jobs WHERE created_at <= %s", (cutoff,))


def _cleanup_old_model_usage(c):
    cutoff = (datetime.now() - timedelta(days=RETENTION_MODEL_USAGE)).strftime("%Y-%m-%d")
    c.execute("DELETE FROM model_usage WHERE date < %s", (cutoff,))


def _cleanup_job_postings(c):
    """Archive expired job postings and remove old dismissed ones."""
    week_ago = (datetime.now() - timedelta(days=7)).strftime("%Y-%m-%d")
    # Archive new postings older than 7 days (clear description to save space)
    c.execute("""
        UPDATE job_postings
        SET status = 'expired', description = NULL
        WHERE status = 'new'
        AND first_seen < %s
    """, (week_ago,))
    # Archive digested postings older than 7 days
    c.execute("""
        UPDATE job_postings
        SET status = 'expired', description = NULL
        WHERE status = 'digested'
        AND first_seen < %s
    """, (week_ago,))
    # Delete dismissed postings older than 30 days
    month_ago = (datetime.now() - timedelta(days=30)).strftime("%Y-%m-%d")
    c.execute("""
        DELETE FROM job_postings
        WHERE status = 'dismissed'
        AND first_seen < %s
    """, (month_ago,))
    # Delete applied postings (already in applications table)
    c.execute("DELETE FROM job_postings WHERE status = 'applied'")
    # Delete filled postings older than retention period
    filled_cutoff = (datetime.now() - timedelta(days=VERIFY_FILLED_RETENTION)).strftime("%Y-%m-%d")
    c.execute("""
        DELETE FROM job_postings
        WHERE status = 'filled'
        AND stale_since < %s
    """, (filled_cutoff,))


def _cleanup_verify_filled_stats(c):
    """Delete verify_filled_stats older than retention period."""
    cutoff = (datetime.now() - timedelta(days=RETENTION_VERIFY_FILLED_STATS)).strftime("%Y-%m-%d")
    c.execute("DELETE FROM verify_filled_stats WHERE date < %s", (cutoff,))


def _cleanup_outreach(c):
    """Tiered outreach cleanup based on status."""
    cutoff_sent    = (datetime.now() - timedelta(days=RETENTION_OUTREACH_SENT)).strftime("%Y-%m-%d")
    cutoff_pending = (datetime.now() - timedelta(days=RETENTION_OUTREACH_PENDING)).strftime("%Y-%m-%d")
    cutoff_failed  = (datetime.now() - timedelta(days=RETENTION_OUTREACH_FAILED)).strftime("%Y-%m-%d")

    c.execute("DELETE FROM outreach WHERE status = 'sent' AND sent_at < %s",
              (cutoff_sent,))
    c.execute("DELETE FROM outreach WHERE status = 'pending' AND scheduled_for < %s",
              (cutoff_pending,))
    c.execute("""
        DELETE FROM outreach WHERE status IN ('failed', 'bounced', 'cancelled')
        AND created_at < %s
    """, (cutoff_failed,))


def _cleanup_careershift_quota(c):
    cutoff = (datetime.now() - timedelta(days=RETENTION_CAREERSHIFT_QUOTA)).strftime("%Y-%m-%d")
    c.execute("DELETE FROM careershift_quota WHERE date < %s", (cutoff,))


def _cleanup_quota_alerts(c):
    cutoff = (datetime.now() - timedelta(days=RETENTION_QUOTA_ALERTS)).strftime("%Y-%m-%d")
    c.execute("""
        DELETE FROM quota_alerts
        WHERE created_at < %s
    """, (cutoff,))


def _cleanup_coverage_stats(c):
    cutoff = (datetime.now() - timedelta(days=RETENTION_COVERAGE_STATS)).strftime("%Y-%m-%d")
    c.execute("DELETE FROM coverage_stats WHERE date < %s", (cutoff,))


def _cleanup_api_health(c):
    cutoff = (datetime.now() - timedelta(days=RETENTION_API_HEALTH)).strftime("%Y-%m-%d")
    c.execute("DELETE FROM api_health WHERE date < %s", (cutoff,))


def _cleanup_external_api_health(c):
    """external_api_health — same retention cadence as api_health (docs/enrichment_discovery_design.md §11)."""
    cutoff = (datetime.now() - timedelta(days=RETENTION_EXTERNAL_API_HEALTH)).strftime("%Y-%m-%d")
    c.execute("DELETE FROM external_api_health WHERE date < %s", (cutoff,))


def _cleanup_scan_health(c):
    """scan_health — per-scan completeness verdicts, kept RETENTION_SCAN_HEALTH_DAYS days."""
    cutoff = (datetime.now() - timedelta(days=RETENTION_SCAN_HEALTH_DAYS)).isoformat()
    c.execute("DELETE FROM scan_health WHERE scanned_at < %s", (cutoff,))


def _cleanup_adaptive_poll_metrics(c):
    """adaptive_poll_metrics — one row per company per day, kept RETENTION_ADAPTIVE_POLL_METRICS_DAYS."""
    cutoff = (datetime.now() - timedelta(days=RETENTION_ADAPTIVE_POLL_METRICS_DAYS)).strftime("%Y-%m-%d")
    c.execute("DELETE FROM adaptive_poll_metrics WHERE date < %s", (cutoff,))


def _cleanup_ats_switch(c):
    """ats_switch retention (docs/redetect-safe-switch-design.md): applied and unusable rows age out
    after RETENTION_ATS_SWITCH_DAYS; pending and rejected rows last as long as their company row."""
    cutoff = datetime.now(timezone.utc) - timedelta(days=RETENTION_ATS_SWITCH_DAYS)
    c.execute("""
        DELETE FROM ats_switch
        WHERE (status = 'applied'  AND applied_at   < %s)
           OR (status = 'unusable' AND last_seen_at < %s)
    """, (cutoff, cutoff))
    c.execute("""
        DELETE FROM ats_switch s
        WHERE (s.source_table = 'prospective_companies'
               AND NOT EXISTS (SELECT 1 FROM prospective_companies p WHERE p.company = s.row_key))
           OR (s.source_table = 'company_ats'
               AND NOT EXISTS (SELECT 1 FROM company_ats ca WHERE ca.id::text = s.row_key))
    """)


def _cleanup_worker_scaling_events(c):
    """Delete worker_scaling_events older than RETENTION_WORKER_SCALING_EVENTS_DAYS (Phase 10)."""
    cutoff = (datetime.now() - timedelta(days=RETENTION_WORKER_SCALING_EVENTS_DAYS)).isoformat()
    c.execute(
        "DELETE FROM worker_scaling_events WHERE occurred_at < %s", (cutoff,)
    )


def _cleanup_pipeline_alerts(c):
    cutoff = (datetime.now() - timedelta(days=RETENTION_PIPELINE_ALERTS)).strftime("%Y-%m-%d")
    c.execute("""
        DELETE FROM pipeline_alerts
        WHERE notified = 1
        AND notified_at < %s
    """, (cutoff,))


def _cleanup_custom_ats_inspection(c):
    """
    Remove inspection rows for companies no longer in prospective_companies.
    CITEXT company column makes the comparison case-insensitive automatically.
    """
    c.execute("""
        DELETE FROM custom_ats_inspection
        WHERE company NOT IN (
            SELECT company FROM prospective_companies
        )
    """)


def _cleanup_h1b_enrichment_metrics(c):
    cutoff = (datetime.now() - timedelta(days=RETENTION_ENRICHMENT_METRICS_DAYS)).strftime("%Y-%m-%d")
    c.execute("DELETE FROM h1b_enrichment_metrics WHERE run_at < %s", (cutoff,))


def _cleanup_unmatched_emails(c):
    cutoff = (datetime.now(timezone.utc) - timedelta(days=30)).isoformat()
    c.execute("DELETE FROM unmatched_emails WHERE created_at < %s", (cutoff,))


def _cleanup_applied_emails(c):
    cutoff = (datetime.now(timezone.utc) - timedelta(days=30)).isoformat()
    c.execute("DELETE FROM applied_emails WHERE applied_at < %s", (cutoff,))


def _cleanup_seen_job_ids(c):
    """
    Remove seen_job_ids entries for companies no longer monitored.
    Keeps the table lean as companies are removed.
    Also prune entries not polled in 90 days (dormant cleanup).
    company_ats entries use 'ca:{id}' keys — excluded from deletion while
    is_monitored=TRUE.
    """
    c.execute("""
        DELETE FROM seen_job_ids
        WHERE company NOT IN (
            SELECT company FROM prospective_companies
        )
        AND company NOT IN (
            SELECT 'ca:' || id::text FROM company_ats
        )
    """)
    cutoff = (datetime.now() - timedelta(days=90)).isoformat()
    c.execute("DELETE FROM seen_job_ids WHERE last_polled < %s", (cutoff,))


# ─────────────────────────────────────────
# SCHEMA INIT
# ─────────────────────────────────────────

# ── No-op column DDL without the table lock ───────────────────────────────────
# ALTER TABLE ... ADD COLUMN IF NOT EXISTS / DROP COLUMN IF EXISTS takes an
# AccessExclusiveLock on the table BEFORE it checks whether the column exists,
# so a no-op ALTER still blocks every reader — and init_db() holds that lock
# until its single commit.  A reader that joins two tables in the opposite
# order to init_db()'s ALTERs (e.g. fein_domain_map then dol_h1b_employers)
# deadlocks against it.  Checking the catalog first (no table lock) and
# skipping the statement when it would be a no-op removes the lock in steady
# state; a genuinely missing/present column still runs the original ALTER.
_COLUMN_DDL_RE = re.compile(
    r"^\s*ALTER\s+TABLE\s+(?P<table>\w+)\s+"
    r"(?:(?P<add>ADD\s+COLUMN\s+IF\s+NOT\s+EXISTS)|(?P<drop>DROP\s+COLUMN\s+IF\s+EXISTS))\s+"
    r"(?P<column>\w+)\b",
    re.IGNORECASE,
)
# Multi-action ALTERs (", ADD COLUMN ...") are left to run unchanged.
_MULTI_ACTION_RE = re.compile(r",\s*(?:ADD|DROP|ALTER|RENAME|SET|OWNER)\b", re.IGNORECASE)


class _SkipNoopColumnDDL:
    """Cursor wrapper for init_db(): skips single-column ADD/DROP COLUMN IF [NOT]
    EXISTS statements that the catalog shows would be no-ops. Everything else
    is delegated to the wrapped cursor unchanged."""
    __slots__ = ("_c",)

    def __init__(self, cur):
        self._c = cur

    def _column_state(self, table: str, column: str) -> "tuple[bool, bool]":
        """Return (table_exists, column_exists) from information_schema — takes no table lock."""
        self._c.execute(
            """
            SELECT COUNT(*) AS n_cols,
                   COUNT(*) FILTER (WHERE column_name = %s) AS has_col
            FROM information_schema.columns
            WHERE table_schema = current_schema() AND table_name = %s
            """,
            (column.lower(), table.lower()),
        )
        row = self._c.fetchone()
        return row["n_cols"] > 0, row["has_col"] > 0

    def execute(self, sql, params=None):
        m = _COLUMN_DDL_RE.match(sql) if params is None else None
        if m and not _MULTI_ACTION_RE.search(sql):
            table_exists, has_col = self._column_state(m["table"], m["column"])
            if m["add"] and has_col:
                return self
            if m["drop"] and table_exists and not has_col:
                return self
        return self._c.execute(sql, params)

    def __getattr__(self, name):
        return getattr(self._c, name)


def init_db():
    conn = get_conn()
    c = _SkipNoopColumnDDL(conn.cursor())

    # ── Serialize concurrent DDL ──────────────────────────────────────────────
    # Worker processes are spawned via multiprocessing.Process and all call
    # init_db() at startup.  CREATE OR REPLACE FUNCTION / CREATE EXTENSION
    # lock PostgreSQL system catalog rows; concurrent calls race on those locks
    # producing "tuple concurrently updated".
    #
    # pg_advisory_xact_lock(N) is transaction-scoped: it auto-releases when
    # this transaction commits (conn.commit() at the end of this function), so
    # there is no risk of leaving a stale lock.  Workers queue up here and each
    # run the DDL in turn — idempotent statements (IF NOT EXISTS / OR REPLACE)
    # make the repeated executions harmless.
    c.execute("SELECT pg_advisory_xact_lock(7387641)")   # arbitrary unique int

    # ── Extensions ────────────────────────────────────────────────────────────
    # citext: case-insensitive TEXT type (replaces COLLATE NOCASE)
    c.execute("CREATE EXTENSION IF NOT EXISTS citext")

    # ── Helper functions ──────────────────────────────────────────────────────
    # is_valid_json() — replaces SQLite json_valid()
    # Returns TRUE if the text is valid JSON, FALSE otherwise.
    c.execute("""
        CREATE OR REPLACE FUNCTION is_valid_json(p_text TEXT) RETURNS BOOLEAN AS $func$
        BEGIN
            IF p_text IS NULL OR p_text = '' THEN
                RETURN FALSE;
            END IF;
            PERFORM p_text::jsonb;
            RETURN TRUE;
        EXCEPTION WHEN OTHERS THEN
            RETURN FALSE;
        END;
        $func$ LANGUAGE plpgsql IMMUTABLE
    """)

    # json_extract_text() — replaces SQLite json_extract(col, '$.key')
    # Supports simple single-level paths: '$.url', '$.slug', etc.
    c.execute("""
        CREATE OR REPLACE FUNCTION json_extract_text(p_json TEXT, p_path TEXT)
        RETURNS TEXT AS $func$
        DECLARE
            v_key TEXT;
        BEGIN
            IF p_json IS NULL OR p_json = '' THEN
                RETURN NULL;
            END IF;
            -- Strip leading '$.' from path (e.g. '$.url' -> 'url')
            v_key := REGEXP_REPLACE(p_path, '^\\$\\.', '');
            RETURN (p_json::jsonb)->>v_key;
        EXCEPTION WHEN OTHERS THEN
            RETURN NULL;
        END;
        $func$ LANGUAGE plpgsql IMMUTABLE
    """)

    # ── Core pipeline tables ──────────────────────────────────────────────────

    # users — must be defined before any table that references it via FK
    c.execute("""
        CREATE TABLE IF NOT EXISTS users (
            id          SERIAL PRIMARY KEY,
            email       TEXT UNIQUE NOT NULL,
            name        TEXT NOT NULL,
            resume_path TEXT NOT NULL DEFAULT 'Resume.pdf',
            is_active   BOOLEAN DEFAULT TRUE,
            created_at  TIMESTAMPTZ DEFAULT NOW()
        )
    """)

    c.execute("""
        CREATE TABLE IF NOT EXISTS applications (
            id              BIGSERIAL PRIMARY KEY,
            company         TEXT NOT NULL,
            job_url         TEXT NOT NULL UNIQUE,
            job_title       TEXT,
            applied_date    DATE DEFAULT CURRENT_DATE,
            status          TEXT DEFAULT 'active',
            expected_domain TEXT,
            exhausted_at    TIMESTAMP,
            created_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)

    c.execute("""
        CREATE TABLE IF NOT EXISTS recruiters (
            id                BIGSERIAL PRIMARY KEY,
            company           TEXT NOT NULL,
            name              TEXT,
            position          TEXT,
            email             TEXT UNIQUE,
            confidence        TEXT,
            recruiter_status  TEXT DEFAULT 'active',
            last_scraped_at   TIMESTAMP,
            used_search_terms TEXT DEFAULT '[]',
            verified_at       TIMESTAMP,
            created_at        TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)

    c.execute("""
        CREATE TABLE IF NOT EXISTS application_recruiters (
            id             BIGSERIAL PRIMARY KEY,
            application_id BIGINT NOT NULL REFERENCES applications(id),
            recruiter_id   BIGINT NOT NULL REFERENCES recruiters(id),
            created_at     TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(application_id, recruiter_id)
        )
    """)

    c.execute("""
        CREATE TABLE IF NOT EXISTS outreach (
            id             BIGSERIAL PRIMARY KEY,
            recruiter_id   BIGINT NOT NULL REFERENCES recruiters(id),
            application_id BIGINT NOT NULL REFERENCES applications(id),
            stage          TEXT DEFAULT 'initial',
            status         TEXT DEFAULT 'pending',
            replied        INTEGER DEFAULT 0,
            scheduled_for  DATE,
            sent_at        TIMESTAMP,
            created_at     TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)

    c.execute("""
        CREATE TABLE IF NOT EXISTS careershift_quota (
            id          BIGSERIAL PRIMARY KEY,
            date        DATE NOT NULL UNIQUE DEFAULT CURRENT_DATE,
            total_limit INTEGER DEFAULT 50,
            used        INTEGER DEFAULT 0,
            remaining   INTEGER DEFAULT 50
        )
    """)

    c.execute("""
        CREATE TABLE IF NOT EXISTS ai_cache (
            id                BIGSERIAL PRIMARY KEY,
            cache_key         TEXT NOT NULL UNIQUE,
            company           TEXT NOT NULL,
            job_title         TEXT NOT NULL,
            subject_initial   TEXT,
            subject_followup1 TEXT,
            subject_followup2 TEXT,
            intro             TEXT,
            followup1         TEXT,
            followup2         TEXT,
            created_at        TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            expires_at        TIMESTAMP NOT NULL
        )
    """)

    c.execute("""
        CREATE TABLE IF NOT EXISTS jobs (
            url_hash   TEXT PRIMARY KEY,
            job_url    TEXT,
            content    BYTEA,
            created_at BIGINT
        )
    """)

    c.execute("""
        CREATE TABLE IF NOT EXISTS model_usage (
            model TEXT,
            date  TEXT,
            count INTEGER,
            PRIMARY KEY (model, date)
        )
    """)

    c.execute("""
        CREATE TABLE IF NOT EXISTS quota_alerts (
            id            BIGSERIAL PRIMARY KEY,
            alert_type    TEXT NOT NULL,
            quota_type    TEXT NOT NULL,
            start_date    DATE NOT NULL,
            end_date      DATE NOT NULL,
            avg_used      REAL,
            avg_remaining REAL,
            suggested_cap INTEGER,
            notified      INTEGER DEFAULT 0,
            created_at    TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)

    c.execute("""
        CREATE TABLE IF NOT EXISTS coverage_stats (
            id                  BIGSERIAL PRIMARY KEY,
            date                DATE NOT NULL UNIQUE,
            total_applications  INTEGER,
            companies_attempted INTEGER,
            auto_found          INTEGER,
            rejected_count      INTEGER,
            exhausted_count     INTEGER,
            metric1             REAL,
            metric2             REAL,
            created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)

    # prospective_companies uses CITEXT for case-insensitive company matching
    c.execute("""
        CREATE TABLE IF NOT EXISTS prospective_companies (
            id                   BIGSERIAL PRIMARY KEY,
            company              CITEXT NOT NULL UNIQUE,
            priority             INTEGER DEFAULT 0,
            status               TEXT DEFAULT 'pending',
            scraped_at           TIMESTAMP,
            converted_at         TIMESTAMP,
            created_at           TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            ats_platform         TEXT DEFAULT 'unknown',
            ats_slug             TEXT,
            ats_detected_at      TIMESTAMP,
            first_scanned_at     TIMESTAMP,
            last_checked_at      TIMESTAMP,
            consecutive_empty_days INTEGER DEFAULT 0,
            domain               TEXT,
            listing_curl_raw     TEXT,
            detail_curl_raw      TEXT
        )
    """)

    c.execute("""
        CREATE TABLE IF NOT EXISTS custom_ats_diagnostics (
            id            BIGSERIAL PRIMARY KEY,
            company       TEXT NOT NULL,
            step          TEXT NOT NULL,
            severity      TEXT NOT NULL,
            pattern_hint  TEXT,
            raw_response  TEXT,
            notes         TEXT,
            resolved      INTEGER DEFAULT 0,
            resolved_at   TIMESTAMP,
            created_at    TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)

    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_custom_ats_diag_company_resolved
        ON custom_ats_diagnostics(company, resolved)
    """)

    # Partial unique index — prevents duplicate open diagnostics.
    # LOWER(company) provides case-insensitive matching for the unique constraint.
    c.execute("""
        CREATE UNIQUE INDEX IF NOT EXISTS idx_diag_unique_open
        ON custom_ats_diagnostics(LOWER(company), step, COALESCE(pattern_hint, ''))
        WHERE resolved = 0
    """)

    c.execute("""
        CREATE TABLE IF NOT EXISTS job_postings (
            id                       BIGSERIAL PRIMARY KEY,
            company                  TEXT NOT NULL,
            title                    TEXT NOT NULL,
            job_url                  TEXT UNIQUE NOT NULL,
            content_hash             TEXT,
            location                 TEXT,
            posted_at                TIMESTAMP,
            description              TEXT,
            skill_score              INTEGER DEFAULT 0,
            status                   TEXT DEFAULT 'new',
            first_seen               DATE NOT NULL,
            consecutive_missing_days INTEGER DEFAULT 0,
            stale_since              DATE,
            created_at               TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            -- Phase 1 additions: incremental filter + observability
            job_id                   TEXT,
            ats_platform             TEXT,
            found_by                 TEXT
        )
    """)

    c.execute("""
        CREATE UNIQUE INDEX IF NOT EXISTS idx_job_postings_hash
        ON job_postings(content_hash)
        WHERE content_hash IS NOT NULL
    """)

    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_job_postings_status_seen
        ON job_postings(status, first_seen)
    """)

    c.execute("""
        CREATE TABLE IF NOT EXISTS monitor_stats (
            id                     BIGSERIAL PRIMARY KEY,
            date                   DATE NOT NULL UNIQUE,
            companies_monitored    INTEGER DEFAULT 0,
            companies_with_results INTEGER DEFAULT 0,
            companies_unknown_ats  INTEGER DEFAULT 0,
            api_failures           INTEGER DEFAULT 0,
            total_jobs_fetched     INTEGER DEFAULT 0,
            new_jobs_found         INTEGER DEFAULT 0,
            jobs_matched_filters   INTEGER DEFAULT 0,
            run_duration_seconds   INTEGER DEFAULT 0,
            pdf_generated          INTEGER DEFAULT 0,
            email_sent             INTEGER DEFAULT 0,
            created_at             TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)

    c.execute("""
        CREATE TABLE IF NOT EXISTS google_api_quota (
            date           DATE PRIMARY KEY,
            queries_used   INTEGER DEFAULT 0,
            queries_limit  INTEGER DEFAULT 100,
            last_updated   TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)

    c.execute("""
        CREATE TABLE IF NOT EXISTS serper_quota (
            id                    INTEGER PRIMARY KEY DEFAULT 1 CHECK (id = 1),
            credits_used          INTEGER DEFAULT 0,
            credits_limit         INTEGER DEFAULT 2500,
            low_credit_alert_sent INTEGER DEFAULT 0,
            last_updated          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)

    c.execute("""
        CREATE TABLE IF NOT EXISTS api_health (
            id              BIGSERIAL PRIMARY KEY,
            date            DATE    NOT NULL,
            platform        TEXT    NOT NULL,

            -- Request counts
            requests_made      INTEGER DEFAULT 0,
            requests_ok        INTEGER DEFAULT 0,
            requests_429       INTEGER DEFAULT 0,
            requests_404       INTEGER DEFAULT 0,
            requests_error     INTEGER DEFAULT 0,

            -- Error sub-type breakdown (Fix 1 — adaptive polling architecture)
            requests_timeout   INTEGER DEFAULT 0,
            requests_conn_err  INTEGER DEFAULT 0,
            requests_5xx       INTEGER DEFAULT 0,
            requests_other_err INTEGER DEFAULT 0,

            -- Timing (milliseconds)
            avg_response_ms INTEGER DEFAULT 0,
            max_response_ms INTEGER DEFAULT 0,
            total_ms        BIGINT  DEFAULT 0,

            -- Rate limit details
            first_429_at    TIMESTAMP,
            backoff_total_s INTEGER DEFAULT 0,

            created_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

            UNIQUE(date, platform)
        )
    """)

    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_api_health_date_platform
        ON api_health(date, platform)
    """)

    c.execute("""
        CREATE TABLE IF NOT EXISTS external_api_health (
            id              BIGSERIAL PRIMARY KEY,
            date            DATE    NOT NULL,
            service         TEXT    NOT NULL,   -- 'certspotter' | 'crtsh' | 'brave' | 'kg'

            -- Request counts
            requests_made       INTEGER DEFAULT 0,
            requests_ok         INTEGER DEFAULT 0,
            requests_429        INTEGER DEFAULT 0,
            requests_403        INTEGER DEFAULT 0,
            requests_404        INTEGER DEFAULT 0,
            requests_5xx        INTEGER DEFAULT 0,
            requests_other_err  INTEGER DEFAULT 0,

            -- Timing (milliseconds)
            avg_response_ms INTEGER DEFAULT 0,
            max_response_ms INTEGER DEFAULT 0,
            total_ms        BIGINT  DEFAULT 0,

            -- Rate limit details
            first_429_at    TIMESTAMP,
            backoff_total_s INTEGER DEFAULT 0,

            created_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

            UNIQUE(date, service)
        )
    """)

    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_external_api_health_date_service
        ON external_api_health(date, service)
    """)

    # scan_health: one row per company fetch — the completeness verdict of jobs/ats/fetch_report.py
    # (written by db/scan_health.py::record_scan from scan_worker / fullscan / job_monitor).
    # complete: TRUE = read to the end and distinct >= reported total (less tolerance);
    #           FALSE = ended abnormally or short of the total; NULL = unknown (no total to compare).
    c.execute("""
        CREATE TABLE IF NOT EXISTS scan_health (
            id               BIGSERIAL PRIMARY KEY,
            scanned_at       TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            company_key      TEXT    NOT NULL,
            platform         TEXT,
            source           TEXT,               -- 'scan' | 'fullscan' | 'monitor'
            stop_reason      TEXT,
            complete         BOOLEAN,
            server_short     BOOLEAN DEFAULT FALSE,
            pages            INTEGER DEFAULT 0,
            fetched_distinct INTEGER DEFAULT 0,
            unusable         INTEGER DEFAULT 0,
            reported_total   INTEGER,
            total_source     TEXT,
            raw_count        INTEGER DEFAULT 0,  -- rows the feeder returned
            valid_count      INTEGER DEFAULT 0,  -- rows with job_url and job_id
            matched_count    INTEGER,            -- rows passing the title filter (NULL when the caller does not filter)
            duration_ms      INTEGER DEFAULT 0,
            error            TEXT,
            note             TEXT,
            feed_status      TEXT                -- Jobvite XML feed cross-check verdict
        )
    """)

    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_scan_health_company_time
        ON scan_health(company_key, scanned_at DESC)
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_scan_health_time
        ON scan_health(scanned_at)
    """)
    # source-filtered reads of db/company_health.py: _own_rows (one company's recent rows of one source)
    # and _peer_spread (same-platform peers' recent rows)
    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_scan_health_company_source_time
        ON scan_health(company_key, source, scanned_at DESC, id DESC)
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_scan_health_source_platform
        ON scan_health(source, platform, company_key, scanned_at DESC)
    """)

    # company_health: one row per company — the verdict of jobs/health_verdict.py over its fullscan
    # scan_health rows (written by db/company_health.py::refresh after each fullscan). The daily digest
    # reads it; reported_state/reported_at record what the last digest already told the user.
    c.execute("""
        CREATE TABLE IF NOT EXISTS company_health (
            company_key    TEXT PRIMARY KEY,
            platform       TEXT,
            state          TEXT NOT NULL,       -- 'ok' | 'suspect' | 'failing'
            reason         TEXT,
            since          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,   -- when `state` last changed
            last_scan_at   TIMESTAMP,
            count          INTEGER,
            baseline       DOUBLE PRECISION,    -- median of the good fullscans used
            spread         DOUBLE PRECISION,
            flag_line      DOUBLE PRECISION,
            band_from      TEXT,                -- 'own' | 'peers'
            reported_state TEXT,
            reported_at    TIMESTAMP,
            expected_state TEXT,                -- state the user marked "expected" in Discover; silences the digest while state stays equal
            expected_at    TIMESTAMP
        )
    """)
    for _col in ("expected_state TEXT", "expected_at TIMESTAMP"):
        c.execute(f"ALTER TABLE company_health ADD COLUMN IF NOT EXISTS {_col}")
    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_company_health_state
        ON company_health(state)
    """)

    # discover_priority: the user's personal High/Maybe/Skip flag per employer FEIN, set from the
    # Discover page (frontend/pages/3_Discover.py). No row = unreviewed. Standalone table so it
    # cannot affect monitoring or the pipeline.
    c.execute("""
        CREATE TABLE IF NOT EXISTS discover_priority (
            employer_fein TEXT PRIMARY KEY,
            level         TEXT NOT NULL,
            updated_at    TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)

    # pd_probe_observation: latest public-domain probe result per domain — the evidence
    # behind each parked/challenge/ok verdict (jobs/pd_classify.py) plus the content
    # fingerprint (body_hash/title/body_len/ext_refs) that lets Rule 2/3 candidate mining
    # (scripts/pd_candidates.py) run on live data instead of a scan CSV. One upserted row
    # per domain; a standalone table (no FK, no ALTER on fein_domain_map) so a failed
    # write here can never block the main pd write path.
    c.execute("""
        CREATE TABLE IF NOT EXISTS pd_probe_observation (
            domain              TEXT        PRIMARY KEY,
            employer_fein       TEXT,

            -- decision
            final_verdict       TEXT        NOT NULL,   -- ok | parked | challenge | blocked | inconclusive | error
            final_reason        TEXT,
            resolved_by         TEXT,                   -- oci | worker | relay
            final_host          TEXT,
            cross_domain        BOOLEAN,

            -- direct (OCI) response
            status              INTEGER,
            final_url           TEXT,
            server              TEXT,
            fetch_via           TEXT,                   -- '' | www | http (TLS-alternate path)
            body_len            INTEGER,
            ext_refs            INTEGER,
            body_hash           TEXT,
            title               TEXT,
            snippet             TEXT,
            cookie_names        TEXT,
            header_names        TEXT,
            error_type          TEXT,

            -- other tiers
            worker_status       INTEGER,
            worker_verdict      TEXT,
            worker_body_len     INTEGER,
            worker_title        TEXT,
            relay_status        INTEGER,
            relay_verdict       TEXT,
            relay_body_len      INTEGER,
            relay_title         TEXT,

            -- provenance / change tracking
            impersonate         TEXT,
            prev_verdict        TEXT,
            verdict_changed_at  TIMESTAMPTZ,
            first_seen_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            probed_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
    """)
    # Per-tier hash + cookie evidence (2026-10-04): lets Rule 2/3 mining cluster each source separately
    # and records which vendor cookie fired Rule 1 when only the Worker/relay could read the page.
    for _col in ("worker_body_hash", "worker_cookie_names", "relay_body_hash", "relay_cookie_names"):
        c.execute(f"ALTER TABLE pd_probe_observation ADD COLUMN IF NOT EXISTS {_col} TEXT")
    c.execute("CREATE INDEX IF NOT EXISTS idx_pd_probe_body_hash ON pd_probe_observation(body_hash)")
    c.execute("CREATE INDEX IF NOT EXISTS idx_pd_probe_worker_body_hash ON pd_probe_observation(worker_body_hash)")
    c.execute("CREATE INDEX IF NOT EXISTS idx_pd_probe_relay_body_hash ON pd_probe_observation(relay_body_hash)")
    c.execute("CREATE INDEX IF NOT EXISTS idx_pd_probe_verdict   ON pd_probe_observation(final_verdict)")
    c.execute("CREATE INDEX IF NOT EXISTS idx_pd_probe_fein      ON pd_probe_observation(employer_fein)")
    c.execute("CREATE INDEX IF NOT EXISTS idx_pd_probe_probed_at ON pd_probe_observation(probed_at)")

    # pd_candidate_seen: memory of the Rule 2/3 clusters scripts/pd_candidates.py --notify already emailed,
    # so the weekly job only reports NEW ones. cluster_key = '<rule>:<source>:<body_hash|title>'. last_seen_at is
    # refreshed every run that still finds the cluster; rows not refreshed for PD_CANDIDATE_SEEN_RETENTION_DAYS
    # are pruned by that same job (db/pd_probe.py::prune_candidate_seen).
    c.execute("""
        CREATE TABLE IF NOT EXISTS pd_candidate_seen (
            cluster_key    TEXT        PRIMARY KEY,
            rule           SMALLINT    NOT NULL,
            source         TEXT        NOT NULL,           -- oci | worker | relay
            title          TEXT,
            domains        INTEGER,
            first_seen_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            last_seen_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            notified_at    TIMESTAMPTZ
        )
    """)
    c.execute("CREATE INDEX IF NOT EXISTS idx_pd_candidate_seen_last_seen ON pd_candidate_seen(last_seen_at)")

    # pd_redirect_review: cross-domain redirects (old -> new) whose employer name did not match the new domain
    # (jobs/pd_name_gate.py). Nothing is stored in fein_domain_map for a pending/rejected pair. Read by the live
    # resolvers (an 'approved' pair is accepted) and mailed weekly by scripts/pd_candidates.py --notify
    # (notified_at NULL = not yet emailed). NO retention: approved/rejected rows are decisions production reads,
    # pending rows stay until reviewed (scripts/pd_redirect_review.py approve|reject).
    c.execute("""
        CREATE TABLE IF NOT EXISTS pd_redirect_review (
            employer_fein  TEXT        NOT NULL,
            old_domain     TEXT        NOT NULL,
            new_domain     TEXT        NOT NULL,
            new_host       TEXT,
            employer_name  TEXT,
            hint           TEXT,                               -- acquisition-like | no-name-match
            source         TEXT,                               -- backfill | enrichment | relay | discover
            status         TEXT        NOT NULL DEFAULT 'pending',   -- pending | approved | rejected
            first_seen_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            last_seen_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            notified_at    TIMESTAMPTZ,
            decided_at     TIMESTAMPTZ,
            PRIMARY KEY (employer_fein, old_domain, new_domain)
        )
    """)
    c.execute("CREATE INDEX IF NOT EXISTS idx_pd_redirect_review_unnotified "
              "ON pd_redirect_review(status) WHERE notified_at IS NULL")

    # worker_scaling_events: append-only audit log for every worker pool
    # scaling decision (Phase 10 — Section 16).
    # Effectiveness is derived by querying adjacent events within a time
    # window — no row is ever updated.
    # Retention: managed by _cleanup_worker_scaling_events (RETENTION_WORKER_SCALING_EVENTS_DAYS).
    c.execute("""
        CREATE TABLE IF NOT EXISTS worker_scaling_events (
            id                    BIGSERIAL PRIMARY KEY,
            occurred_at           TIMESTAMP NOT NULL DEFAULT NOW(),
            event_type            TEXT NOT NULL,
            trigger_layer         TEXT,
            platform              TEXT,
            dc_key                TEXT,
            worker_type           TEXT,
            scan_workers_before   INTEGER,
            scan_workers_after    INTEGER,
            detail_workers_before INTEGER,
            detail_workers_after  INTEGER,
            error_rate            REAL,
            baseline_error_rate   REAL,
            spike_factor          REAL,
            scan_queue_depth      INTEGER,
            detail_queue_depth    INTEGER,
            inflight_count        INTEGER,
            learned_ceiling       INTEGER,
            consec_reductions     INTEGER,
            notes                 TEXT
        )
    """)

    c.execute("""
        CREATE INDEX IF NOT EXISTS wse_platform_ts
        ON worker_scaling_events(platform, occurred_at)
    """)

    c.execute("""
        CREATE INDEX IF NOT EXISTS wse_type_ts
        ON worker_scaling_events(event_type, occurred_at)
    """)

    c.execute("""
        CREATE TABLE IF NOT EXISTS pipeline_alerts (
            id           BIGSERIAL PRIMARY KEY,
            alert_type   TEXT    NOT NULL,
            severity     TEXT    NOT NULL,
            platform     TEXT,
            user_id      INT     REFERENCES users(id) ON DELETE SET NULL,
            value        REAL,
            threshold    REAL,
            message      TEXT,
            notified     INTEGER DEFAULT 0,
            notified_at  TIMESTAMP,
            created_at   TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)

    c.execute("""
        CREATE TABLE IF NOT EXISTS verify_filled_stats (
            id                         BIGSERIAL PRIMARY KEY,
            date                       DATE NOT NULL UNIQUE,
            verified                   INTEGER DEFAULT 0,
            filled                     INTEGER DEFAULT 0,
            active                     INTEGER DEFAULT 0,
            inconclusive               INTEGER DEFAULT 0,
            inconclusive_timeout       INTEGER DEFAULT 0,
            inconclusive_conn_error    INTEGER DEFAULT 0,
            inconclusive_other_status  INTEGER DEFAULT 0,
            inconclusive_exception     INTEGER DEFAULT 0,
            -- JSON map of status_code → count for inconclusive_other_status
            status_code_breakdown      TEXT DEFAULT '{}',
            remaining                  INTEGER DEFAULT 0,
            run_duration_secs          INTEGER DEFAULT 0,
            created_at                 TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)

    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_pipeline_alerts_type_platform
        ON pipeline_alerts(alert_type, platform, created_at)
    """)

    # custom_ats_inspection uses CITEXT for case-insensitive company name
    c.execute("""
        CREATE TABLE IF NOT EXISTS custom_ats_inspection (
            id                   BIGSERIAL PRIMARY KEY,
            company              CITEXT NOT NULL UNIQUE,
            listing_url          TEXT,
            format               TEXT,
            array_path           TEXT,
            total_jobs           INTEGER,
            total_field          TEXT,
            all_numeric_fields   TEXT,
            page_size            INTEGER,
            pagination           TEXT,
            session_strategy     TEXT,
            first_job_raw        TEXT,
            field_map            TEXT,
            field_map_override   TEXT,
            sample_normalized    TEXT,
            last_updated         TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)

    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_custom_ats_inspection_company
        ON custom_ats_inspection(company)
    """)

    # ── Email status tracking tables ─────────────────────────────────────────

    # gmail_tokens: one row per user — OAuth credentials and Gmail watch state.
    # refresh_token_enc is AES-256 encrypted (Fernet); never store the raw token.
    # last_history_id: last Gmail historyId processed for this user — required
    # to call history.list() correctly on each Pub/Sub notification and to
    # catch up on missed emails after a watch gap.
    c.execute("""
        CREATE TABLE IF NOT EXISTS gmail_tokens (
            user_id           INT PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
            gmail_email       TEXT NOT NULL UNIQUE,
            refresh_token_enc TEXT NOT NULL,
            watch_id          TEXT,
            watch_expires_at  TIMESTAMPTZ,
            last_history_id   TEXT,
            created_at        TIMESTAMPTZ DEFAULT NOW(),
            updated_at        TIMESTAMPTZ DEFAULT NOW()
        )
    """)
    # history_updated_at: when last_history_id last moved forward (updated_at also changes on re-authorization
    # and watch renewal, so it cannot say how far back mail may be missing). NULL = unknown.
    c.execute("ALTER TABLE gmail_tokens ADD COLUMN IF NOT EXISTS history_updated_at TIMESTAMPTZ")
    # connection_no: which connection of this account to a mailbox the row is. It goes up each time the account
    # connects a DIFFERENT mailbox, so work queued under an earlier connection (even to the same address, after
    # a switch away and back) can be told apart from the current one and refused.
    c.execute("ALTER TABLE gmail_tokens ADD COLUMN IF NOT EXISTS connection_no INT NOT NULL DEFAULT 1")

    # unmatched_emails: job-related emails where the matching funnel returned
    # 0 candidates. Surfaced in the daily digest so the user can manually act.
    # Cleaned up after 30 days by _cleanup_unmatched_emails.
    c.execute("""
        CREATE TABLE IF NOT EXISTS unmatched_emails (
            id                BIGSERIAL PRIMARY KEY,
            user_id           INT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            gmail_message_id  TEXT,
            email_from        TEXT,
            email_subject     TEXT,
            extracted_company TEXT,
            extracted_title   TEXT,
            extracted_status  TEXT,
            email_snippet     TEXT,
            received_at       TIMESTAMPTZ,
            dismissed         BOOLEAN DEFAULT FALSE,
            created_at        TIMESTAMPTZ DEFAULT NOW()
        )
    """)

    c.execute("""
        ALTER TABLE unmatched_emails
        ADD COLUMN IF NOT EXISTS gmail_message_id TEXT
    """)

    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_unmatched_emails_user_created
        ON unmatched_emails(user_id, created_at)
    """)

    c.execute("""
        CREATE UNIQUE INDEX IF NOT EXISTS idx_unmatched_emails_message_id
        ON unmatched_emails(gmail_message_id)
        WHERE gmail_message_id IS NOT NULL
    """)

    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_unmatched_emails_created_at
        ON unmatched_emails(created_at)
    """)

    # applied_emails: a mail message that already updated an application. A message delivered twice (a retry,
    # a recovery batch queued again) must not close a second application once the first has left the active
    # set. Written in the same statement as the update; cleaned up after 30 days (_cleanup_applied_emails).
    c.execute("""
        CREATE TABLE IF NOT EXISTS applied_emails (
            user_id           INT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            gmail_message_id  TEXT NOT NULL,
            applied_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY (user_id, gmail_message_id)
        )
    """)
    c.execute("CREATE INDEX IF NOT EXISTS idx_applied_emails_applied_at ON applied_emails(applied_at)")

    # ── Phase 1: Incremental dedup tables ────────────────────────────────────

    # seen_job_ids: one row per (company, job_id) pair.
    # On each poll, all fetched job_ids are upserted here.
    # New jobs = fetched_ids − seen_ids (set difference in Python).
    # This reduces detail-fetches from ~146k/day to ~500 (only new jobs).
    c.execute("""
        CREATE TABLE IF NOT EXISTS seen_job_ids (
            id           BIGSERIAL PRIMARY KEY,
            company      TEXT NOT NULL,
            job_id       TEXT NOT NULL,
            job_url      TEXT,
            ats_platform TEXT,
            first_seen   TIMESTAMP NOT NULL DEFAULT NOW(),
            last_updated TIMESTAMP NOT NULL DEFAULT NOW(),
            last_polled  TIMESTAMP NOT NULL DEFAULT NOW(),
            UNIQUE(company, job_id)
        )
    """)

    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_seen_job_ids_company
        ON seen_job_ids(company)
    """)

    # company_poll_stats: per-company adaptive polling state.
    # Scaffold for Phase 5 (adaptive interval engine).
    # current_interval_s: last computed poll interval in seconds.
    # next_poll_at: when to schedule the next poll.
    # adaptive_score: 0.0–1.0 velocity/recency/consistency score.
    c.execute("""
        CREATE TABLE IF NOT EXISTS company_poll_stats (
            id                    BIGSERIAL PRIMARY KEY,
            company               TEXT NOT NULL UNIQUE,
            ats_platform          TEXT,
            current_interval_s    INTEGER DEFAULT 86400,
            next_poll_at          TIMESTAMP,
            last_poll_at          TIMESTAMP,  -- last adaptive ATTEMPT (set on failure too, by design: LPF); success = last_success_at
            adaptive_score        REAL DEFAULT 0.0,
            consecutive_empty     INTEGER DEFAULT 0,
            total_polls           BIGINT DEFAULT 0,
            total_new_jobs        BIGINT DEFAULT 0,
            created_at            TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at            TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)

    # adaptive_poll_metrics: daily per-company observability snapshot.
    # Populated by Phase 8 to answer: "Is adaptive polling finding all jobs?"
    # See architecture doc Section 17 for metric definitions.
    c.execute("""
        CREATE TABLE IF NOT EXISTS adaptive_poll_metrics (
            id                   BIGSERIAL PRIMARY KEY,
            date                 DATE NOT NULL,
            company              TEXT NOT NULL,
            ats_platform         TEXT,
            total_polls          INTEGER DEFAULT 0,
            total_new_jobs       INTEGER DEFAULT 0,
            tier1_new_jobs       INTEGER DEFAULT 0,
            tier2_new_jobs       INTEGER DEFAULT 0,
            found_within_1hr     INTEGER DEFAULT 0,
            found_within_4hr     INTEGER DEFAULT 0,
            found_within_24hr    INTEGER DEFAULT 0,
            found_after_24hr     INTEGER DEFAULT 0,
            avg_detection_hrs    REAL,
            reactivation_lag_hr  REAL,
            wasted_polls         INTEGER DEFAULT 0,
            http_requests_made   INTEGER DEFAULT 0,
            cost_per_new_job     REAL,
            early_exit_triggered INTEGER DEFAULT 0,
            early_exit_missed    INTEGER DEFAULT 0,
            avg_poll_interval_s  INTEGER,
            score_oscillation    REAL,
            error_streak         INTEGER DEFAULT 0,
            tier_crossed         BOOLEAN DEFAULT FALSE,
            created_at           TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            UNIQUE (date, company)
        )
    """)

    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_adaptive_metrics_date
        ON adaptive_poll_metrics(date)
    """)

    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_adaptive_metrics_company
        ON adaptive_poll_metrics(company)
    """)

    # ── Migrations: add columns to existing tables ────────────────────────────
    # PostgreSQL supports ADD COLUMN IF NOT EXISTS — no try/except needed.

    # job_postings: adaptive polling columns (Phase 2 + 3)
    for col, defn in [
        ("job_id",          "TEXT"),
        ("ats_platform",    "TEXT"),
        ("found_by",        "TEXT"),
        ("first_published", "DATE"),
        ("last_updated",    "TIMESTAMP"),
        ("last_polled",     "TIMESTAMP"),
        ("_country_code",   "CHAR(2)"),
        ("detail_payload",  "JSONB"),
        # NULL on a pending_detail row = held at the detail token bucket (not yet
        # in a Redis detail queue); set by the drainer when it releases the row.
        ("pushed_at",       "TIMESTAMP"),
    ]:
        c.execute(f"ALTER TABLE job_postings ADD COLUMN IF NOT EXISTS {col} {defn}")

    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_job_postings_company_jobid
        ON job_postings (company, job_id)
    """)

    # One row per (company, ats_platform, job_id): save_pending_detail's NOT EXISTS check alone
    # lets two concurrent inserts both pass.  The index is created only when no duplicates
    # exist, so a database that already has some keeps starting; those must be resolved by hand
    # (the query below lists them) and the next init_db then adds the index.
    # Skip the full-table GROUP BY once the index exists (it already guarantees no dups).
    _idx_exists = c.execute(
        "SELECT 1 FROM pg_indexes WHERE indexname = 'idx_job_postings_company_platform_jobid'"
    ).fetchone()
    _dup_n = 0
    if not _idx_exists:
        _dups = c.execute("""
            SELECT COUNT(*) AS n FROM (
                SELECT 1 FROM job_postings
                WHERE job_id IS NOT NULL AND job_id <> '' AND ats_platform IS NOT NULL
                GROUP BY company, ats_platform, job_id
                HAVING COUNT(*) > 1
            ) d
        """).fetchone()
        _dup_n = _dups["n"] if _dups else 0
    if _dup_n:
        print(f"[WARN] job_postings has {_dup_n} duplicate (company, ats_platform, job_id) "
              f"groups — unique index idx_job_postings_company_platform_jobid NOT created; "
              f"resolve with: SELECT company, ats_platform, job_id, COUNT(*) FROM job_postings "
              f"WHERE job_id <> '' GROUP BY 1,2,3 HAVING COUNT(*) > 1")
    else:
        c.execute("""
            CREATE UNIQUE INDEX IF NOT EXISTS idx_job_postings_company_platform_jobid
            ON job_postings (company, ats_platform, job_id)
            WHERE job_id IS NOT NULL AND job_id <> ''
        """)

    # Held backlog, in release order (created_at, id): the drainer's SELECT and the
    # held count both use exactly this predicate.
    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_job_postings_held
        ON job_postings (created_at, id)
        WHERE status = 'pending_detail' AND pushed_at IS NULL
    """)

    # New jobs discovered per minute (scans + fullscans, counted at discovery);
    # the nightly detail ceiling is computed from this table.
    c.execute("""
        CREATE TABLE IF NOT EXISTS detail_arrivals (
            minute    TIMESTAMP PRIMARY KEY,
            arrivals  INTEGER NOT NULL
        )
    """)

    # prospective_companies: all ATS detection columns (safe to re-run)
    for col, defn in [
        ("ats_platform",           "TEXT DEFAULT 'unknown'"),
        ("ats_slug",               "TEXT"),
        ("ats_detected_at",        "TIMESTAMP"),
        ("first_scanned_at",       "TIMESTAMP"),
        ("last_checked_at",        "TIMESTAMP"),
        ("consecutive_empty_days", "INTEGER DEFAULT 0"),
        ("domain",                 "TEXT"),
        ("listing_curl_raw",       "TEXT"),
        ("detail_curl_raw",        "TEXT"),
        ("is_monitored",           "BOOLEAN NOT NULL DEFAULT TRUE"),
        ("last_empty_date",        "DATE"),   # consecutive_empty_days rises at most once per day
    ]:
        c.execute(
            f"ALTER TABLE prospective_companies ADD COLUMN IF NOT EXISTS {col} {defn}"
        )

    # company_poll_stats: full adaptive engine columns (Phase 4 + 5 + 6)
    for col, defn in [
        # Adaptive interval engine (Phase 5)
        ("recent_poll_counts",  "TEXT DEFAULT '[]'"),
        # Full scan state (Phase 6)
        ("next_full_scan_at",   "TIMESTAMP"),
        ("last_full_scan_at",   "TIMESTAMP"),
        ("full_scan_interval_s","INTEGER DEFAULT 86400"),
        ("full_scan_deferred",  "BOOLEAN DEFAULT FALSE"),
        ("full_scan_interrupted","BOOLEAN DEFAULT FALSE"),
        ("interrupted_at_page", "INTEGER"),
        ("interrupted_at",      "TIMESTAMP"),
        # Health tracking (Phase 10)
        ("consecutive_errors",  "INTEGER DEFAULT 0"),
        ("last_error_at",       "TIMESTAMP"),
        ("last_success_at",     "TIMESTAMP"),
        # WARMING lifecycle — new company onboarding (Section 25 redesign)
        # warming_polls_remaining: NULL=STABLE; 3/2/1=WARMING; decremented by
        #   on_adaptive_complete(). Set to WARMING_POLLS_COUNT by on_fullscan_complete()
        #   when last_poll_at IS NULL (first full scan done).
        # initial_slot_offset_s: slot_offset(batch_position) stored at registration.
        #   Used to schedule first adaptive poll at a deterministic daily slot so
        #   companies are spread evenly across the 24h window. Survives restarts.
        ("warming_polls_remaining", "SMALLINT DEFAULT NULL"),
        ("initial_slot_offset_s",   "INTEGER DEFAULT NULL"),
        # Phase 2 — fullscan duration EMA for thundering herd prevention.
        # _pick_schedule_time() uses avg_fullscan_duration_s to skip gap
        # midpoints where the scan cannot finish before the 7 AM digest:
        #     skip if midpoint + avg_fullscan_duration_s >= next_7am_deadline
        # EMA formula (a=0.3): new = 0.3 * last_duration + 0.7 * prev_avg
        ("last_fullscan_duration_s", "INTEGER"),
        ("avg_fullscan_duration_s",  "DOUBLE PRECISION DEFAULT 1800.0"),
        # Adaptive scan duration EMA — mirrors fullscan pattern.
        # Written by upsert_poll_stats() on every adaptive scan completion.
        # Read by manager.py to compute avg_fetch_s for the scaling formula.
        # EMA formula (a=0.3): new = 0.3 * last_duration + 0.7 * prev_avg
        # Seed 120s = conservative 2-min estimate; converges after a few real scans.
        ("last_scan_duration_s", "INTEGER"),
        ("avg_scan_duration_s",  "DOUBLE PRECISION DEFAULT 120.0"),
        # Running counters for the nightly adaptive_poll_metrics snapshot
        # (db/adaptive_metrics.py). empty_polls = completed scans with
        # new_jobs = 0; early_exit_polls = completed scans that stopped early.
        ("empty_polls",       "BIGINT DEFAULT 0"),
        ("early_exit_polls",  "BIGINT DEFAULT 0"),
    ]:
        c.execute(
            f"ALTER TABLE company_poll_stats ADD COLUMN IF NOT EXISTS {col} {defn}"
        )

    # adaptive_poll_metrics: cumulative counters at snapshot time (daily value =
    # now minus the previous row's *_cum) and the day's adaptive_score.
    for col, defn in [
        ("polls_cum",        "BIGINT"),
        ("empty_polls_cum",  "BIGINT"),
        ("early_exit_cum",   "BIGINT"),
        ("adaptive_score",   "REAL"),
    ]:
        c.execute(
            f"ALTER TABLE adaptive_poll_metrics ADD COLUMN IF NOT EXISTS {col} {defn}"
        )

    # monitor_stats: new per-run metrics (in_flight, fallback_scanned, enrichment_queued)
    for col, defn in [
        ("in_flight",          "INTEGER DEFAULT 0"),
        ("fallback_scanned",   "INTEGER DEFAULT 0"),
        ("enrichment_queued",  "INTEGER DEFAULT 0"),
    ]:
        c.execute(
            f"ALTER TABLE monitor_stats ADD COLUMN IF NOT EXISTS {col} {defn}"
        )

    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_company_poll_stats_next
        ON company_poll_stats (next_poll_at)
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_company_poll_stats_fullscan
        ON company_poll_stats (next_full_scan_at)
    """)

    # ── Backfill initial_slot_offset_s for any legacy rows that have NULL ────
    # This happens when company_poll_stats rows were created before the
    # initial_slot_offset_s column was introduced (ALTER TABLE gives them NULL).
    # upsert_poll_stats() uses COALESCE to backfill on next scan, but we also
    # do it here at startup so no company ever runs with a missing slot offset.
    null_rows = c.execute("""
        SELECT company FROM company_poll_stats
        WHERE initial_slot_offset_s IS NULL
    """).fetchall()
    if null_rows:
        from workers.slot import slot_offset
        for row in null_rows:
            co = row["company"] if hasattr(row, "keys") else row[0]
            offset_s = slot_offset(co)
            c.execute("""
                UPDATE company_poll_stats
                SET initial_slot_offset_s = %s
                WHERE company = %s AND initial_slot_offset_s IS NULL
            """, (offset_s, co))
        import logging
        logging.getLogger(__name__).info(
            "init_db: backfilled initial_slot_offset_s for %d legacy companies: %s",
            len(null_rows),
            [r["company"] if hasattr(r, "keys") else r[0] for r in null_rows],
        )

    # company_config: per-company overrides for adaptive engine (Phase 4)
    c.execute("""
        CREATE TABLE IF NOT EXISTS company_config (
            id                BIGSERIAL PRIMARY KEY,
            company           TEXT NOT NULL UNIQUE,
            sorted_by_recency BOOLEAN,
            refresh_window_hr INTEGER,
            min_interval      INTEGER,
            max_interval      INTEGER,
            force_interval    INTEGER,
            is_pinned         BOOLEAN DEFAULT FALSE,
            is_suspended      BOOLEAN DEFAULT FALSE,
            notes             TEXT,
            created_at        TIMESTAMP NOT NULL DEFAULT NOW()
        )
    """)

    # api_health: error sub-type columns (Fix 1 — adaptive polling architecture)
    for col in ["requests_timeout", "requests_conn_err",
                "requests_5xx", "requests_other_err"]:
        c.execute(
            f"ALTER TABLE api_health ADD COLUMN IF NOT EXISTS {col} INTEGER DEFAULT 0"
        )

    # api_health: context column (Phase 10 — baseline purity)
    # Values: 'normal' | 'backoff' | 'canary'
    # Baseline queries filter WHERE context='normal' so managed-error periods
    # do not distort the 30-day historical average.
    c.execute("""
        ALTER TABLE api_health
        ADD COLUMN IF NOT EXISTS context TEXT NOT NULL DEFAULT 'normal'
    """)

    # api_health: migrate unique constraint from (date, platform)
    #             to (date, platform, context) — Phase 10.
    # Uses a DO block so the migration is idempotent on repeated init_db() runs.
    c.execute("""
        DO $$
        BEGIN
            -- Drop the old (date, platform) unique constraint if it still exists.
            -- PostgreSQL auto-names it 'api_health_date_platform_key'.
            IF EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE conname = 'api_health_date_platform_key'
                  AND conrelid = 'api_health'::regclass
            ) THEN
                ALTER TABLE api_health
                DROP CONSTRAINT api_health_date_platform_key;
            END IF;

            -- Add the new (date, platform, context) unique constraint.
            IF NOT EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE conname = 'api_health_date_platform_context_key'
                  AND conrelid = 'api_health'::regclass
            ) THEN
                ALTER TABLE api_health
                ADD CONSTRAINT api_health_date_platform_context_key
                UNIQUE (date, platform, context);
            END IF;
        END $$
    """)

    # custom_ats_diagnostics: resolved_at for retention measurement
    c.execute("""
        ALTER TABLE custom_ats_diagnostics
        ADD COLUMN IF NOT EXISTS resolved_at TIMESTAMP
    """)

    # Back-fill resolved_at so COALESCE(resolved_at, created_at) is accurate
    c.execute("""
        UPDATE custom_ats_diagnostics
        SET resolved_at = created_at
        WHERE resolved = 1 AND resolved_at IS NULL
    """)

    # ── Misc index / constraint migrations ───────────────────────────────────

    c.execute("""
        CREATE UNIQUE INDEX IF NOT EXISTS idx_prospective_company_nocase
        ON prospective_companies(company)
    """)
    # Expression index: supports the NOT EXISTS anti-join in job_monitor.py and
    # the domain-lookup in 3_Discover.py _pipeline_status. The expression strips
    # the URL scheme (https?://) then the www. prefix, matching the query predicate.
    # Only dropped and recreated when the stored expression differs — avoids an index
    # rebuild on every init_db() call; IF NOT EXISTS would silently retain the old expression.
    _idx_pc_row = c.execute("""
        SELECT indexdef FROM pg_indexes
        WHERE indexname = 'idx_pc_domain_norm' AND tablename = 'prospective_companies'
    """).fetchone()
    if _idx_pc_row is None or "https?://" not in (_idx_pc_row["indexdef"] or ""):
        c.execute("DROP INDEX IF EXISTS idx_pc_domain_norm")
        c.execute("""
            CREATE INDEX idx_pc_domain_norm
            ON prospective_companies (regexp_replace(regexp_replace(LOWER(domain), '^https?://', ''), '^www\\.', ''))
            WHERE domain IS NOT NULL
        """)

    # ── Multi-user migrations (2026-07-15) ───────────────────────────────────
    # All statements are idempotent (IF NOT EXISTS / ON CONFLICT / IF EXISTS).
    # Safe to run repeatedly on an already-migrated database.

    # Seed operator (user 1) before FK backfills — required so the
    # user_id=1 FK reference in backfill UPDATEs below resolves.
    # Falls back to old GMAIL_EMAIL env var name if new name not set yet.
    _op_email = (
        os.environ.get("GMAIL_USER_1_EMAIL")
        or os.environ.get("GMAIL_EMAIL", "operator@localhost")
    )
    c.execute("""
        INSERT INTO users (id, email, name)
        VALUES (1, %s, 'Operator')
        ON CONFLICT (id) DO NOTHING
    """, (_op_email,))
    # Advance sequence past manual id=1 so next add_user.py INSERT gets id=2+
    c.execute(
        "SELECT setval('users_id_seq', GREATEST((SELECT MAX(id) FROM users), 1))"
    )

    # applications — add user_id; all existing rows → operator (user_id=1)
    # Drop the global UNIQUE(job_url) that prevents two users from applying to
    # the same URL, then replace with a per-user unique index.
    c.execute("""
        ALTER TABLE applications
          ADD COLUMN IF NOT EXISTS user_id INT REFERENCES users(id) ON DELETE RESTRICT
    """)
    c.execute("UPDATE applications SET user_id = 1 WHERE user_id IS NULL")
    c.execute("ALTER TABLE applications ALTER COLUMN user_id SET NOT NULL")
    c.execute("ALTER TABLE applications DROP CONSTRAINT IF EXISTS applications_job_url_key")
    c.execute("""
        CREATE UNIQUE INDEX IF NOT EXISTS applications_user_job_url_key
          ON applications(user_id, job_url)
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_applications_user_id ON applications(user_id)
    """)

    # outreach — add user_id; all existing rows → operator (user_id=1)
    c.execute("""
        ALTER TABLE outreach
          ADD COLUMN IF NOT EXISTS user_id INT REFERENCES users(id) ON DELETE RESTRICT
    """)
    c.execute("UPDATE outreach SET user_id = 1 WHERE user_id IS NULL")
    c.execute("ALTER TABLE outreach ALTER COLUMN user_id SET NOT NULL")
    c.execute("CREATE INDEX IF NOT EXISTS idx_outreach_user_id ON outreach(user_id)")

    # recruiters — add found_by_user_id (nullable; ON DELETE SET NULL by design)
    # Backfill to user_id=2 deferred to add_user.py — user 2 does not exist yet.
    c.execute("""
        ALTER TABLE recruiters
          ADD COLUMN IF NOT EXISTS found_by_user_id INT REFERENCES users(id) ON DELETE SET NULL
    """)

    # careershift_quota — add user_id (nullable until user 2 is seeded by add_user.py)
    # Drop the old single-column UNIQUE on date; add composite partial unique index.
    c.execute("""
        ALTER TABLE careershift_quota
          ADD COLUMN IF NOT EXISTS user_id INT REFERENCES users(id) ON DELETE RESTRICT
    """)
    c.execute("""
        ALTER TABLE careershift_quota
          DROP CONSTRAINT IF EXISTS careershift_quota_date_key
    """)
    c.execute("""
        CREATE UNIQUE INDEX IF NOT EXISTS careershift_quota_user_date_key
          ON careershift_quota(user_id, date)
          WHERE user_id IS NOT NULL
    """)

    # model_usage — add user_id, use_case, key_slot; replace (model, date) PK
    # with partial unique indexes that support both per-user and shared ATS rows.
    c.execute("""
        ALTER TABLE model_usage
          ADD COLUMN IF NOT EXISTS user_id  INT  REFERENCES users(id) ON DELETE RESTRICT,
          ADD COLUMN IF NOT EXISTS use_case TEXT NOT NULL DEFAULT 'email_content',
          ADD COLUMN IF NOT EXISTS key_slot TEXT
    """)
    c.execute("""
        UPDATE model_usage SET user_id = 1
        WHERE user_id IS NULL AND use_case = 'email_content'
    """)
    c.execute("ALTER TABLE model_usage DROP CONSTRAINT IF EXISTS model_usage_pkey")
    # Per-user rows: unique on (model, date, use_case, user_id)
    c.execute("""
        CREATE UNIQUE INDEX IF NOT EXISTS model_usage_per_user
          ON model_usage(model, date, use_case, user_id)
          WHERE user_id IS NOT NULL
    """)
    # Shared ATS-detection rows: unique on (model, date, use_case, key_slot)
    c.execute("""
        CREATE UNIQUE INDEX IF NOT EXISTS model_usage_shared
          ON model_usage(model, date, use_case, key_slot)
          WHERE user_id IS NULL
    """)

    # coverage_stats — add user_id; replace (date UNIQUE) with (user_id, date) index.
    # Old single-column unique index/constraint is dropped to allow per-user rows
    # with the same date (each user writes one row per day).
    c.execute("""
        ALTER TABLE coverage_stats
          ADD COLUMN IF NOT EXISTS user_id INT REFERENCES users(id) ON DELETE RESTRICT
    """)
    c.execute("UPDATE coverage_stats SET user_id = 1 WHERE user_id IS NULL")
    c.execute("ALTER TABLE coverage_stats ALTER COLUMN user_id SET NOT NULL")
    c.execute("""
        ALTER TABLE coverage_stats DROP CONSTRAINT IF EXISTS coverage_stats_date_key
    """)
    c.execute("DROP INDEX IF EXISTS idx_coverage_stats_date")
    c.execute("""
        CREATE UNIQUE INDEX IF NOT EXISTS idx_coverage_stats_user_date
          ON coverage_stats(user_id, date)
    """)

    # quota_alerts — add user_id; all existing rows → operator (user_id=1)
    c.execute("""
        ALTER TABLE quota_alerts
          ADD COLUMN IF NOT EXISTS user_id INT REFERENCES users(id) ON DELETE RESTRICT
    """)
    c.execute("UPDATE quota_alerts SET user_id = 1 WHERE user_id IS NULL")
    c.execute("ALTER TABLE quota_alerts ALTER COLUMN user_id SET NOT NULL")

    # prospective_companies — add added_by_user_id (nullable; attribution only)
    # No backfill: pre-multi-user rows have no submitter to attribute.
    c.execute("""
        ALTER TABLE prospective_companies
          ADD COLUMN IF NOT EXISTS added_by_user_id INT REFERENCES users(id) ON DELETE SET NULL
    """)

    # pipeline_alerts: add user_id so operators can identify which account
    # triggered an exhaustion-blocked (or other per-user) alert.
    # Nullable: most alert types are not user-specific.
    c.execute("""
        ALTER TABLE pipeline_alerts
          ADD COLUMN IF NOT EXISTS user_id INT REFERENCES users(id) ON DELETE SET NULL
    """)

    # ── Email status tracking migrations (2026-07-18) ─────────────────────────
    # New columns on applications for email-driven status tracking.
    # All nullable — existing rows are unaffected.
    for col, defn in [
        # email_status: hiring process dimension set exclusively by email_processor.
        # Values: phone_screen / interview / assessment / offer / rejected
        # NULL means no email received yet.
        ("email_status", "TEXT"),
        # ats_company: canonical company name as written by the ATS in their email.
        # e.g. user typed "stripe", ATS says "Stripe Inc." — stored here.
        # Matching funnel uses this over user-typed company when available.
        ("ats_company",  "TEXT"),
        # ats_title: canonical job title from the ATS email.
        ("ats_title",    "TEXT"),
    ]:
        c.execute(
            f"ALTER TABLE applications ADD COLUMN IF NOT EXISTS {col} {defn}"
        )

    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_applications_email_status
        ON applications(email_status)
        WHERE email_status IS NOT NULL
    """)

    # ── H1B sponsorship classification columns (2026-07-25) ──────────────────
    # h1b_sponsor:    NULL=unchecked | TRUE=verified sponsor | FALSE=confirmed non-sponsor
    # h1b_source:     'dol_lca' | 'manual' | 'negative_signal'
    # h1b_confidence: 0.0–1.0 fuzzy-match quality from DOL name matching
    for tbl in ("company_poll_stats", "prospective_companies"):
        for col, defn in [
            ("h1b_sponsor",    "BOOLEAN DEFAULT NULL"),
            ("h1b_checked_at", "TIMESTAMPTZ DEFAULT NULL"),
            ("h1b_source",     "TEXT DEFAULT NULL"),
            ("h1b_confidence", "REAL DEFAULT NULL"),
        ]:
            c.execute(f"ALTER TABLE {tbl} ADD COLUMN IF NOT EXISTS {col} {defn}")

    # ── DOL H-1B LCA discovery tables (2026-07-26) ───────────────────────────

    # dol_h1b_employers: one row per employer FEIN.
    # Aggregated across all processed quarterly files.
    # approval_rate is recomputed on every upsert (total_certified / total_filed).
    # top_job_titles is JSONB for display only — not used for SQL filtering.
    # quarters_processed guards against double-counting a re-run file.
    # employer_name_norm:  normalized legal name — used for USCIS join (legal name match).
    # trade_name_dba:      raw DBA/trade name from DOL LCA TRADE_NAME_DBA field.
    # trade_name_dba_norm: normalized DBA name — used for USCIS join (brand name match).
    c.execute("""
        CREATE TABLE IF NOT EXISTS dol_h1b_employers (
            employer_fein       TEXT PRIMARY KEY,
            employer_name       TEXT NOT NULL,
            employer_name_norm  TEXT,
            employer_city       TEXT,
            employer_state      TEXT,
            naics_code          TEXT,
            trade_name_dba      TEXT,
            trade_name_dba_norm TEXT,
            h1b_dependent       BOOLEAN,
            willful_violator    BOOLEAN,

            total_filed         INTEGER NOT NULL DEFAULT 0,
            total_certified     INTEGER NOT NULL DEFAULT 0,
            total_denied        INTEGER NOT NULL DEFAULT 0,
            total_withdrawn     INTEGER NOT NULL DEFAULT 0,
            total_positions     INTEGER NOT NULL DEFAULT 0,
            certified_positions INTEGER NOT NULL DEFAULT 0,
            approval_rate       REAL,

            top_job_titles      JSONB,

            quarters_processed  TEXT[]      NOT NULL DEFAULT '{}',
            last_updated        TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
    """)
    c.execute("ALTER TABLE dol_h1b_employers ADD COLUMN IF NOT EXISTS employer_name_norm TEXT")
    c.execute("ALTER TABLE dol_h1b_employers ADD COLUMN IF NOT EXISTS trade_name_dba TEXT")
    c.execute("ALTER TABLE dol_h1b_employers ADD COLUMN IF NOT EXISTS trade_name_dba_norm TEXT")
    c.execute("ALTER TABLE dol_h1b_employers ADD COLUMN IF NOT EXISTS poc_email_domain TEXT")

    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_dol_emp_name_norm
        ON dol_h1b_employers (employer_name_norm)
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_dol_emp_dba_norm
        ON dol_h1b_employers (trade_name_dba_norm)
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_dol_emp_state
        ON dol_h1b_employers (employer_state)
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_dol_emp_naics
        ON dol_h1b_employers (naics_code)
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_dol_emp_approval
        ON dol_h1b_employers (approval_rate DESC)
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_dol_emp_certified
        ON dol_h1b_employers (total_certified DESC)
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_dol_emp_h1b_dep
        ON dol_h1b_employers (h1b_dependent)
    """)

    # dol_h1b_soc_breakdown: certified counts per employer per SOC code.
    # Enables SQL filtering like "show employers with software role filings"
    # without JSONB traversal.
    c.execute("""
        CREATE TABLE IF NOT EXISTS dol_h1b_soc_breakdown (
            employer_fein   TEXT    NOT NULL REFERENCES dol_h1b_employers(employer_fein) ON DELETE CASCADE,
            soc_code        TEXT    NOT NULL,
            soc_title       TEXT,
            total_filed     INTEGER NOT NULL DEFAULT 0,
            total_certified INTEGER NOT NULL DEFAULT 0,
            total_positions INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (employer_fein, soc_code)
        )
    """)

    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_dol_soc_code
        ON dol_h1b_soc_breakdown (soc_code)
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_dol_soc_certified
        ON dol_h1b_soc_breakdown (soc_code, total_certified DESC)
    """)

    # dol_h1b_yearly: year-over-year breakdown per employer.
    # Year is derived from DECISION_DATE in the DOL file.
    c.execute("""
        CREATE TABLE IF NOT EXISTS dol_h1b_yearly (
            employer_fein   TEXT    NOT NULL REFERENCES dol_h1b_employers(employer_fein) ON DELETE CASCADE,
            year            INTEGER NOT NULL,
            filed           INTEGER NOT NULL DEFAULT 0,
            certified       INTEGER NOT NULL DEFAULT 0,
            denied          INTEGER NOT NULL DEFAULT 0,
            withdrawn       INTEGER NOT NULL DEFAULT 0,
            positions       INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (employer_fein, year)
        )
    """)

    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_dol_yearly_fein_year
        ON dol_h1b_yearly (employer_fein, year)
    """)

    # ── USCIS H-1B petition tables (2026-07-28) ──────────────────────────────

    # uscis_h1b_petitions: one row per (employer, tax_id, fiscal_year, naics, city, zip).
    # Sourced from USCIS H-1B Employer Data Hub (FY2024-FY2026 downloaded via Tableau).
    # employer_name_norm:  full normalized name (uppercase, & → AND, punctuation → space).
    # employer_legal_norm: same but D/B/A suffix stripped — used for DOL join.
    #   "FIDELITY TECHNOLOGY GROUP LLC D B A FIDELITY INVESTMENTS" → "FIDELITY TECHNOLOGY GROUP LLC"
    #   For non-DBA names employer_legal_norm == employer_name_norm.
    c.execute("""
        CREATE TABLE IF NOT EXISTS uscis_h1b_petitions (
            id                              BIGSERIAL PRIMARY KEY,
            employer_name                   TEXT    NOT NULL,
            employer_name_norm              TEXT    NOT NULL,
            employer_legal_norm             TEXT    NOT NULL DEFAULT '',
            tax_id                          TEXT    NOT NULL,
            fiscal_year                     INTEGER NOT NULL,
            naics_code                      TEXT,
            city                            TEXT,
            state                           TEXT,
            zip                             TEXT,
            new_employment_approval         INTEGER NOT NULL DEFAULT 0,
            new_employment_denial           INTEGER NOT NULL DEFAULT 0,
            continuation_approval           INTEGER NOT NULL DEFAULT 0,
            continuation_denial             INTEGER NOT NULL DEFAULT 0,
            change_same_employer_approval   INTEGER NOT NULL DEFAULT 0,
            change_same_employer_denial     INTEGER NOT NULL DEFAULT 0,
            new_concurrent_approval         INTEGER NOT NULL DEFAULT 0,
            new_concurrent_denial           INTEGER NOT NULL DEFAULT 0,
            change_of_employer_approval     INTEGER NOT NULL DEFAULT 0,
            change_of_employer_denial       INTEGER NOT NULL DEFAULT 0,
            amended_approval                INTEGER NOT NULL DEFAULT 0,
            amended_denial                  INTEGER NOT NULL DEFAULT 0,
            ingested_at                     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            UNIQUE (employer_name, tax_id, fiscal_year, naics_code, city, zip)
        )
    """)

    c.execute("ALTER TABLE uscis_h1b_petitions ADD COLUMN IF NOT EXISTS employer_legal_norm TEXT NOT NULL DEFAULT ''")

    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_uscis_petitions_year
        ON uscis_h1b_petitions (fiscal_year)
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_uscis_petitions_norm_taxid
        ON uscis_h1b_petitions (employer_name_norm, tax_id)
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_uscis_petitions_legal_norm_taxid
        ON uscis_h1b_petitions (employer_legal_norm, tax_id)
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_uscis_petitions_state
        ON uscis_h1b_petitions (state)
    """)

    # uscis_dol_unmatched: diagnostic table — USCIS rows with no DOL LCA match.
    # Populated (TRUNCATE + INSERT) by process_uscis_h1b.py after every ingest.
    # Ideally 0 rows; any row means the composite join key (norm_name + tax_id)
    # failed for that employer. Sorted by total_approvals DESC for triage priority.
    c.execute("""
        CREATE TABLE IF NOT EXISTS uscis_dol_unmatched (
            id                  BIGSERIAL PRIMARY KEY,
            employer_name       TEXT    NOT NULL,
            employer_name_norm  TEXT    NOT NULL,
            tax_id              TEXT    NOT NULL,
            fiscal_year         INTEGER NOT NULL,
            state               TEXT,
            total_approvals     INTEGER NOT NULL DEFAULT 0,
            refreshed_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            queued_for_llm      BOOLEAN NOT NULL DEFAULT FALSE
        )
    """)

    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_uscis_unmatched_approvals
        ON uscis_dol_unmatched (total_approvals DESC)
    """)
    c.execute("ALTER TABLE uscis_dol_unmatched ADD COLUMN IF NOT EXISTS employer_legal_norm TEXT")
    c.execute("ALTER TABLE uscis_dol_unmatched ADD COLUMN IF NOT EXISTS refreshed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()")
    c.execute("ALTER TABLE uscis_dol_unmatched ADD COLUMN IF NOT EXISTS queued_for_llm BOOLEAN NOT NULL DEFAULT FALSE")
    c.execute("ALTER TABLE uscis_dol_unmatched ADD COLUMN IF NOT EXISTS candidates_json JSONB")
    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_uscis_unmatched_employer
        ON uscis_dol_unmatched (employer_legal_norm, tax_id)
        WHERE employer_legal_norm IS NOT NULL
    """)

    # uscis_dol_fuzzy_map: audit trail for fuzzy/LLM-derived USCIS → DOL matches.
    # Populated by scripts/fuzzy_match_uscis_dol.py after every ingest.
    # Each row = one USCIS employer (employer_legal_norm + tax_id) confirmed to map to a
    # specific DOL FEIN by rapidfuzz pre-filter + Gemini LLM decision.
    # Used as a fallback in populate_unmatched() and load_uscis_petitions().
    c.execute("""
        CREATE TABLE IF NOT EXISTS uscis_dol_fuzzy_map (
            id                   BIGSERIAL PRIMARY KEY,
            employer_legal_norm  TEXT    NOT NULL,
            tax_id               TEXT    NOT NULL,
            dol_fein             TEXT    NOT NULL,
            match_score          REAL,
            match_stage          TEXT    NOT NULL DEFAULT 'llm',
            created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            UNIQUE (employer_legal_norm, tax_id)
        )
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_fuzzy_map_lookup
        ON uscis_dol_fuzzy_map (employer_legal_norm, tax_id)
    """)
    # Upgrade existing databases — safe no-op on fresh installs that already have the column
    c.execute("""
        ALTER TABLE uscis_dol_fuzzy_map
        ADD COLUMN IF NOT EXISTS candidates_json JSONB
    """)

    # ── H-1B ATS discovery table (2026-07-30) ────────────────────────────────
    # Populated by scripts/discover_h1b_ats.py.
    # One row per FEIN — stores Wikidata/Wikipedia canonical enrichment result
    # plus career-page ATS fingerprint.  Drives the Discover page UI section.
    c.execute("""
        CREATE TABLE IF NOT EXISTS h1b_ats_discovery (
            id                BIGSERIAL PRIMARY KEY,
            employer_fein     TEXT        NOT NULL UNIQUE,
            employer_name     TEXT        NOT NULL,
            canonical_name    TEXT,
            canonical_source  TEXT,
            wikidata_qid      TEXT,
            website_url       TEXT,
            careers_url       TEXT,
            detected_platform TEXT,
            detected_slug     TEXT,
            is_monitored      BOOLEAN     NOT NULL DEFAULT FALSE,
            last_checked      TIMESTAMPTZ,
            brave_checked_at  TIMESTAMPTZ,
            created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_h1b_ats_disc_platform
        ON h1b_ats_discovery (detected_platform)
        WHERE detected_platform IS NOT NULL
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_h1b_ats_disc_monitored
        ON h1b_ats_discovery (is_monitored)
    """)
    # Upgrade existing databases — safe no-op on fresh installs that already have the column
    c.execute("""
        ALTER TABLE h1b_ats_discovery
        ADD COLUMN IF NOT EXISTS wikidata_qid TEXT
    """)
    c.execute("""
        ALTER TABLE h1b_ats_discovery
        ADD COLUMN IF NOT EXISTS kg_mid TEXT
    """)
    c.execute("""
        ALTER TABLE h1b_ats_discovery
        ADD COLUMN IF NOT EXISTS jobs_url TEXT
    """)
    c.execute("""
        ALTER TABLE h1b_ats_discovery
        ADD COLUMN IF NOT EXISTS brave_checked_at TIMESTAMPTZ
    """)
    c.execute("""
        ALTER TABLE h1b_ats_discovery
        ADD COLUMN IF NOT EXISTS glassdoor_id TEXT
    """)
    c.execute("""
        ALTER TABLE h1b_ats_discovery
        ADD COLUMN IF NOT EXISTS crunchbase_id TEXT
    """)
    c.execute("""
        ALTER TABLE h1b_ats_discovery
        ADD COLUMN IF NOT EXISTS sample_apply_url TEXT
    """)
    c.execute("""
        ALTER TABLE h1b_ats_discovery
        ADD COLUMN IF NOT EXISTS ats_source TEXT
    """)
    c.execute("""
        ALTER TABLE h1b_ats_discovery
        ADD COLUMN IF NOT EXISTS careers_source TEXT
    """)
    # ── KG quality events — low-confidence / no-match companies for review ────
    c.execute("""
        CREATE TABLE IF NOT EXISTS h1b_ats_quality_events (
            id              BIGSERIAL    PRIMARY KEY,
            fein            TEXT         NOT NULL,
            legal_name      TEXT         NOT NULL,
            event_type      TEXT         NOT NULL,
            kg_score        INTEGER,
            selected_name   TEXT,
            selected_kg_mid TEXT,
            all_candidates  JSONB        NOT NULL DEFAULT '[]',
            resolved        BOOLEAN      NOT NULL DEFAULT FALSE,
            resolved_url    TEXT,
            resolved_at     TIMESTAMPTZ,
            created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
            CONSTRAINT uq_quality_event_fein UNIQUE (fein)
        )
    """)

    # ── LCA email inference tables (2026-08-10) ──────────────────────────────

    # fein_domain_map: one row per FEIN — domain frequency map + probed website/careers URL.
    # Populated by process_dol_lca.py during ingest.
    # assigned_domain is the LCA email-first source of truth for domain resolution;
    # replaces KG/Wikidata P856 as the primary website_url source.
    c.execute("""
        CREATE TABLE IF NOT EXISTS fein_domain_map (
            employer_fein   TEXT        PRIMARY KEY REFERENCES dol_h1b_employers(employer_fein) ON DELETE CASCADE,
            domain_counts   JSONB       NOT NULL DEFAULT '{}',
            total_emails    INTEGER     NOT NULL DEFAULT 0,
            assigned_domain TEXT,
            confidence      REAL,
            low_confidence  BOOLEAN     NOT NULL DEFAULT FALSE,
            website_url     TEXT,
            careers_url     TEXT,
            updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_fein_domain_assigned
        ON fein_domain_map (assigned_domain)
        WHERE assigned_domain IS NOT NULL
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_fein_domain_low_conf
        ON fein_domain_map (low_confidence)
    """)
    # Enrichment worker columns — safe no-op on fresh installs
    c.execute("ALTER TABLE fein_domain_map ADD COLUMN IF NOT EXISTS public_domain TEXT")
    c.execute("ALTER TABLE fein_domain_map ADD COLUMN IF NOT EXISTS public_domain_method TEXT")
    # Exact host that answered the pd probe (e.g. www.worldfuel.com). Invariant: its registrable
    # root equals public_domain (enforced in workers/domain_enrichment_worker.py::_write_domain).
    # Used ONLY to fetch the company website; identity/KG-gate checks keep using public_domain.
    c.execute("ALTER TABLE fein_domain_map ADD COLUMN IF NOT EXISTS public_domain_host TEXT")
    c.execute("ALTER TABLE fein_domain_map ADD COLUMN IF NOT EXISTS last_enriched_at TIMESTAMPTZ")
    c.execute("ALTER TABLE fein_domain_map ADD COLUMN IF NOT EXISTS last_discovered_at TIMESTAMPTZ")
    c.execute("ALTER TABLE fein_domain_map ADD COLUMN IF NOT EXISTS kg_checked BOOLEAN NOT NULL DEFAULT FALSE")
    c.execute("ALTER TABLE fein_domain_map ADD COLUMN IF NOT EXISTS careers_url_verified_at TIMESTAMPTZ")
    c.execute("ALTER TABLE fein_domain_map ADD COLUMN IF NOT EXISTS careers_source TEXT")
    # Public-domain confirmation gate fix (docs/discovery-pipeline-hardening.md Part 1) —
    # last_status records the numeric status seen on the last INCONCLUSIVE pd resolution
    # attempt (NULL on a clean 2xx confirmation or a non-HTTP error); retry_count tracks
    # consecutive transient (429/503) plain-retries, reset to 0 on any 2xx confirmation.
    c.execute("ALTER TABLE fein_domain_map ADD COLUMN IF NOT EXISTS public_domain_last_status INT")
    c.execute("ALTER TABLE fein_domain_map ADD COLUMN IF NOT EXISTS public_domain_retry_count INT NOT NULL DEFAULT 0")
    # Dedicated retry-age timestamp (not updated_at — updated_at is touched by every
    # write to this row, including unrelated ones like careers_url resolution or
    # mobile_relay_drain_worker.py's _clear_careers_url_last_status, so gating Pass 1c
    # on updated_at let those unrelated writes silently reset the pd-retry backoff
    # clock and delay legitimate retries indefinitely). Set only by
    # workers/domain_enrichment_worker.py::_write_domain's failure branch — never by
    # a successful resolution (which clears it) or by any other write path.
    c.execute("ALTER TABLE fein_domain_map ADD COLUMN IF NOT EXISTS public_domain_last_attempt_at TIMESTAMPTZ")
    # One-time backfill: existing rows already sitting in a transient (429/503) retry
    # state were tracked via updated_at under the old gate. Seed the new column from
    # updated_at so they don't silently fall out of Pass 1c (NULL < interval is NULL/
    # false in SQL) and lose their retry eligibility on this migration alone.
    # _SkipNoopColumnDDL only skips the ADD COLUMN above when already applied — it
    # does not skip this UPDATE, so scope it to rows the column hasn't been set on yet.
    c.execute("""
        UPDATE fein_domain_map
        SET public_domain_last_attempt_at = updated_at
        WHERE public_domain_last_status IN (429, 503)
          AND public_domain_last_attempt_at IS NULL
    """)
    # Chrome-impersonated fetching (docs/discovery-pipeline-hardening.md Part 2) —
    # most block-like HTTP status seen across Phase 3's ~19 probed career-URL patterns
    # in scripts/discover_h1b_ats.py. Gates whether Phase 4 (Brave) runs immediately
    # (404/NULL — no block, just nothing there) or is deferred until after a mobile
    # relay attempt (403/429/503 — looks like a WAF/bot-management block).
    c.execute("ALTER TABLE fein_domain_map ADD COLUMN IF NOT EXISTS careers_url_last_status INT")
    # Per-phase, per-origin request metrics (docs/discovery-pipeline-hardening.md Part 4) —
    # same error-subtype split api_health already has (line ~1125), added here so pd/career
    # curl_cffi/CF-Worker/relay failure modes (timeout vs. conn-refused vs. other) stay
    # distinguishable per origin instead of all folding into requests_other_err. Existing
    # services (certspotter/crtsh/brave/kg/cf_worker) keep writing 0 into both — see
    # db/external_api_health.py::record_external_request's new optional error_kind param.
    c.execute("ALTER TABLE external_api_health ADD COLUMN IF NOT EXISTS requests_timeout  INTEGER DEFAULT 0")
    c.execute("ALTER TABLE external_api_health ADD COLUMN IF NOT EXISTS requests_conn_err INTEGER DEFAULT 0")
    # Expression index: supports the LATERAL join in job_monitor.py that matches
    # assigned_domain to prospective_companies.domain (scheme then www stripped, lowercased).
    # Pass 49 added scheme-stripping to the query; index must match or PostgreSQL ignores it.
    # Only dropped and recreated when the stored expression is stale (lacks https?://).
    _idx_fdm_row = c.execute("""
        SELECT indexdef FROM pg_indexes
        WHERE indexname = 'idx_fdm_assigned_domain_norm' AND tablename = 'fein_domain_map'
    """).fetchone()
    if _idx_fdm_row is None or "https?://" not in (_idx_fdm_row["indexdef"] or ""):
        c.execute("DROP INDEX IF EXISTS idx_fdm_assigned_domain_norm")
        c.execute("""
            CREATE INDEX idx_fdm_assigned_domain_norm
            ON fein_domain_map (regexp_replace(regexp_replace(LOWER(assigned_domain), '^https?://', ''), '^www\\.', ''))
            WHERE assigned_domain IS NOT NULL
        """)

    # Backfill: careers_url moved from h1b_ats_discovery to fein_domain_map.
    # Guard with column-existence check: if the column was already dropped by a
    # previous migration run the UPDATE would fail; ALTER has IF EXISTS so is safe.
    _had_careers_col = c.execute("""
        SELECT 1 FROM information_schema.columns
        WHERE table_name = 'h1b_ats_discovery' AND column_name = 'careers_url'
    """).fetchone()
    if _had_careers_col:
        # INSERT...SELECT (not plain UPDATE) so feins present in h1b_ats_discovery
        # but missing from fein_domain_map still get their careers_url carried
        # over instead of being silently dropped when the column is removed below.
        # EXISTS guard satisfies fein_domain_map's FK to dol_h1b_employers, since
        # h1b_ats_discovery.employer_fein has no such FK itself.
        c.execute("""
            INSERT INTO fein_domain_map (employer_fein, careers_url, updated_at)
            SELECT d.employer_fein, d.careers_url, NOW()
            FROM h1b_ats_discovery d
            WHERE d.careers_url IS NOT NULL
              AND EXISTS (
                  SELECT 1 FROM dol_h1b_employers e WHERE e.employer_fein = d.employer_fein
              )
            ON CONFLICT (employer_fein) DO UPDATE
            SET careers_url = EXCLUDED.careers_url,
                updated_at  = NOW()
            WHERE fein_domain_map.careers_url IS NULL
        """)
    c.execute("ALTER TABLE h1b_ats_discovery DROP COLUMN IF EXISTS careers_url")

    # Pipeline performance metrics — one row per company per worker run.
    # Tracks which phase found public_domain / careers_url / ATS so regressions
    # are visible without log diving.
    c.execute("""
        CREATE TABLE IF NOT EXISTS h1b_enrichment_metrics (
            id                   BIGSERIAL    PRIMARY KEY,
            employer_fein        TEXT         NOT NULL,
            run_at               TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
            worker               TEXT         NOT NULL,
            trigger              TEXT,
            public_domain_method TEXT,
            public_domain        TEXT,
            careers_source       TEXT,
            careers_url          TEXT,
            ats_source           TEXT,
            ats_platform         TEXT,
            ats_slug             TEXT,
            duration_ms          INT
        )
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_h1b_enrichment_metrics_fein
        ON h1b_enrichment_metrics (employer_fein)
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_h1b_enrichment_metrics_run_at
        ON h1b_enrichment_metrics (run_at DESC)
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_h1b_enrichment_metrics_worker
        ON h1b_enrichment_metrics (worker, run_at DESC)
    """)

    # lca_contacts: one row per unique POC email — deduplicated across all quarterly files.
    # email is PK — same HR contact across 50 filings = 1 row (last filing wins).
    # is_generic=TRUE for hr@, immigration@ etc. — no pattern derivable, still useful as direct contact.
    # middle_name stored for {mn}/{mi}/{mn[:N]} pattern tokens — dedicated LCA column, no parsing needed.
    c.execute("""
        CREATE TABLE IF NOT EXISTS lca_contacts (
            email           TEXT        PRIMARY KEY,
            domain          TEXT        NOT NULL,
            first_name      TEXT,
            middle_name     TEXT,
            last_name       TEXT,
            job_title       TEXT,
            employer_fein   TEXT        REFERENCES dol_h1b_employers(employer_fein) ON DELETE SET NULL,
            employer_name   TEXT,
            lca_case_number TEXT,
            lca_quarter     TEXT,
            decision_date   DATE,
            is_generic      BOOLEAN     NOT NULL DEFAULT FALSE
        )
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_lca_contacts_domain
        ON lca_contacts (domain)
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_lca_contacts_fein
        ON lca_contacts (employer_fein)
        WHERE employer_fein IS NOT NULL
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_lca_contacts_generic
        ON lca_contacts (is_generic)
    """)

    # email_patterns: one row per domain — JSONB patterns array built by build_email_patterns.py.
    # patterns = [{pattern_id, count, probability, example_local, last_seen, has_digit}]
    # Only patterns with probability >= 5% are stored (count/total_unique_personal).
    # total_unique_personal: unique non-generic emails used — exposed as raw count (no low_sample flag).
    c.execute("""
        CREATE TABLE IF NOT EXISTS email_patterns (
            domain                  TEXT        PRIMARY KEY,
            patterns                JSONB       NOT NULL DEFAULT '[]',
            total_unique_personal   INTEGER     NOT NULL DEFAULT 0,
            updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
    """)

    # company_ats: ATS detection results from the H1B discovery pipeline.
    # UNIQUE(domain, platform) — enables multi-ATS per company (e.g. Nomura: SF + Taleo rows).
    # is_monitored=FALSE by default — requires manual review before job monitor picks it up.
    # source tracks which detector found it: "career_page" | "career_detector" | "manual".
    # priority is derived from USCIS approval count — top H1B sponsors processed first.
    c.execute("""
        CREATE TABLE IF NOT EXISTS company_ats (
            id                      BIGSERIAL   PRIMARY KEY,
            employer_fein           TEXT        REFERENCES dol_h1b_employers(employer_fein) ON DELETE SET NULL,
            domain                  TEXT        NOT NULL,
            company_name            TEXT,
            platform                TEXT        NOT NULL,
            slug                    TEXT        NOT NULL,
            source                  TEXT        NOT NULL,
            trigger_source          TEXT,
            is_monitored            BOOLEAN     NOT NULL DEFAULT FALSE,
            status                  TEXT        NOT NULL DEFAULT 'pending',
            priority                INTEGER     NOT NULL DEFAULT 0,
            detected_at             TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            reviewed_at             TIMESTAMPTZ,
            scraped_at              TIMESTAMPTZ,
            converted_at            TIMESTAMPTZ,
            first_scanned_at        TIMESTAMPTZ,
            last_checked_at         TIMESTAMPTZ,
            consecutive_empty_days  INTEGER     NOT NULL DEFAULT 0,
            UNIQUE (domain, platform)
        )
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_company_ats_monitored
        ON company_ats (is_monitored)
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_company_ats_platform
        ON company_ats (platform)
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_company_ats_priority
        ON company_ats (priority DESC)
        WHERE is_monitored = FALSE
    """)
    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_company_ats_fein
        ON company_ats (employer_fein)
        WHERE employer_fein IS NOT NULL
    """)
    # Safe no-op on fresh installs (column already in CREATE TABLE above)
    c.execute("ALTER TABLE company_ats ADD COLUMN IF NOT EXISTS trigger_source TEXT")
    c.execute("ALTER TABLE company_ats ADD COLUMN IF NOT EXISTS stale_since TIMESTAMPTZ")
    c.execute("ALTER TABLE company_ats ADD COLUMN IF NOT EXISTS last_empty_date DATE")
    # ats_switch: every ATS change re-detection proposed for a monitored company (db/ats_switch.py)
    c.execute("""
        CREATE TABLE IF NOT EXISTS ats_switch (
            id            BIGSERIAL   PRIMARY KEY,
            source_table  TEXT        NOT NULL,
            row_key       TEXT        NOT NULL,
            company       TEXT,
            old_platform  TEXT,
            old_slug      TEXT,
            new_platform  TEXT        NOT NULL,
            new_slug      TEXT        NOT NULL,
            status        TEXT        NOT NULL,
            old_result    TEXT,
            new_result    TEXT,
            new_jobs      INTEGER,
            created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            last_seen_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            applied_at    TIMESTAMPTZ,
            reported_at   TIMESTAMPTZ,
            UNIQUE (source_table, row_key, new_platform, new_slug)
        )
    """)
    # Expression index on company_ats.domain: strips the www. prefix so bare-domain
    # lookups match www-prefixed stored values. company_ats.domain stores bare domains
    # (no scheme), so no scheme-stripping is needed here.
    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_ca_domain_norm
        ON company_ats (regexp_replace(LOWER(domain), '^www\\.', ''))
        WHERE domain IS NOT NULL
    """)

    # ── Wage aggregates on existing tables (2026-08-10) ───────────────────────
    # Wages normalized to annual equivalent at ingest time:
    #   Hour × 2080 | Week × 52 | Bi-Weekly × 26 | Month × 12 | Year × 1
    # wage_count = filings with non-NULL wage data (NULL wages excluded from aggregation).
    # wage_*_sum / wage_count = avg wage. LEAST/GREATEST used in upsert for running min/max.

    for col, typ in [
        ("wage_from_min",  "REAL"),
        ("wage_from_max",  "REAL"),
        ("wage_from_sum",  "REAL"),
        ("wage_to_min",    "REAL"),
        ("wage_to_max",    "REAL"),
        ("wage_to_sum",    "REAL"),
        ("wage_count",     "INTEGER"),
        ("wage_to_count",  "INTEGER"),
    ]:
        c.execute(f"ALTER TABLE dol_h1b_soc_breakdown ADD COLUMN IF NOT EXISTS {col} {typ}")

    # Rollup columns on dol_h1b_employers — computed from soc_breakdown at upsert time.
    # Fast single-company wage lookup without aggregating soc_breakdown.
    for col, typ in [
        ("wage_from_min",   "REAL"),
        ("wage_from_max",   "REAL"),
        ("wage_from_avg",   "REAL"),
        ("wage_from_count", "INTEGER"),
        ("wage_to_min",     "REAL"),
        ("wage_to_max",     "REAL"),
        ("wage_to_avg",     "REAL"),
        ("wage_to_count",   "INTEGER"),
    ]:
        c.execute(f"ALTER TABLE dol_h1b_employers ADD COLUMN IF NOT EXISTS {col} {typ}")

    # ── Autofill question matching tables (design doc section 11 and 14.4) ────
    create_auth_tables(c)
    create_autofill_tables(c)

    # ── Cleanup pass ─────────────────────────────────────────────────────────
    _cleanup_auto_close_applications(c)
    _cleanup_closed_application_recruiters(c)
    _cleanup_expired_ai_cache(c)
    _cleanup_expired_jobs(c)
    _cleanup_old_model_usage(c)
    _cleanup_outreach(c)
    _cleanup_job_postings(c)
    _cleanup_careershift_quota(c)
    _cleanup_quota_alerts(c)
    _cleanup_monitor_stats(c)
    _cleanup_verify_filled_stats(c)
    _cleanup_coverage_stats(c)
    _cleanup_api_health(c)
    _cleanup_external_api_health(c)
    _cleanup_scan_health(c)
    _cleanup_adaptive_poll_metrics(c)
    _cleanup_ats_switch(c)
    _cleanup_worker_scaling_events(c)
    _cleanup_pipeline_alerts(c)
    _cleanup_mark_resolved_diagnostics(c)
    _cleanup_resolved_diagnostics(c)
    _cleanup_custom_ats_inspection(c)
    _cleanup_seen_job_ids(c)
    _cleanup_unmatched_emails(c)
    _cleanup_applied_emails(c)
    _cleanup_h1b_enrichment_metrics(c)

    # Two disjoint sets of USCIS petitions contribute to each DOL FEIN:
    #   1. Fuzzy/LLM-matched rows (in uscis_dol_fuzzy_map)
    #   2. Direct-matched rows (employer_legal_norm = employer_name_norm + last-4 FEIN match)
    #      — populate_unmatched() excludes these from uscis_dol_unmatched, so they never
    #        enter uscis_dol_fuzzy_map. Without the UNION they contribute 0 to the view.
    # The two sets are mutually exclusive by construction (populate_unmatched filters both),
    # so UNION ALL is safe — no (employer_legal_norm, tax_id) pair can appear in both.
    c.execute("""
        CREATE OR REPLACE VIEW uscis_petition_counts AS
            SELECT employer_fein, SUM(petition_count)::bigint AS petition_count FROM (
                -- Fuzzy/LLM matched USCIS → DOL (via uscis_dol_fuzzy_map)
                -- NOT EXISTS guard: if DOL data was re-ingested after fuzzy matching ran,
                -- a fuzzy_map entry might now satisfy the direct-match criteria too.
                -- Exclude those petitions from this branch so they're only counted once (below).
                SELECT um.dol_fein AS employer_fein,
                       COALESCE(SUM(
                           p.new_employment_approval + p.continuation_approval +
                           p.change_same_employer_approval + p.new_concurrent_approval +
                           p.change_of_employer_approval + p.amended_approval
                       ), 0) AS petition_count
                FROM uscis_dol_fuzzy_map um
                LEFT JOIN uscis_h1b_petitions p
                    ON p.employer_legal_norm = um.employer_legal_norm
                    AND p.tax_id = um.tax_id
                    AND NOT EXISTS (
                        SELECT 1 FROM dol_h1b_employers d2
                        WHERE (um.employer_legal_norm = d2.employer_name_norm
                            OR p.employer_name_norm   = d2.trade_name_dba_norm)
                          AND right(d2.employer_fein, 4) = um.tax_id
                    )
                GROUP BY um.dol_fein

                UNION ALL

                -- Direct matches (norm name + last-4 FEIN) — never inserted into fuzzy_map
                SELECT d.employer_fein,
                       COALESCE(SUM(
                           p.new_employment_approval + p.continuation_approval +
                           p.change_same_employer_approval + p.new_concurrent_approval +
                           p.change_of_employer_approval + p.amended_approval
                       ), 0) AS petition_count
                FROM dol_h1b_employers d
                JOIN uscis_h1b_petitions p
                    ON (
                        p.employer_legal_norm = d.employer_name_norm
                     OR p.employer_name_norm  = d.trade_name_dba_norm
                    )
                   AND right(d.employer_fein, 4) = p.tax_id
                GROUP BY d.employer_fein
            ) sub
            GROUP BY employer_fein
    """)

    conn.commit()
    conn.close()
    print("[OK] Database initialized: PostgreSQL recruiter_pipeline")
