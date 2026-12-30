"""
workers/email_processor.py — Gmail email classification and status tracking daemon.

Reads from queue:email:push (written by api.py /email-push webhook). For each
Pub/Sub notification, calls history.list to find new message IDs, then for each:

  1. Fetches subject + sender metadata (no body, cheap API call)
  2. Runs gate LLM  (subject+sender → yes/no/not_sure)
  3. Fetches full body only if gate passes (yes or not_sure)
  4. Runs extraction LLM  (body → {company, title, status} JSON)
  5. 4-layer matching funnel: ATS domain filter → fuzzy match → LLM disambiguation
  6. Updates applications.email_status + ats_company + ats_title, or writes to
     unmatched_emails when no application can be identified.

Model: configured via EMAIL_LLM_PROVIDER in config.py ("gemini" default → gemma-4-26b-a4b-it
via Google AI API; "local" → llama-server at LLM_BASE_URL). Single worker — email
volume (~5-10/day) does not justify parallelism.

At-least-once delivery (same pattern as detail_worker):
  LMOVE queue:email:push → queue:email:push:inflight:{worker_id}   (atomic)
  LREM inflight on success; requeue on transient failure (up to 3 attempts); DLQ after.

Recovery: _recover_stuck_jobs() on startup scans inflight keys from dead workers
(no heartbeat) and pushes their items back to the source queue.

Usage:
  python -m workers.email_processor          # run forever
  python -m workers.email_processor --once   # process one notification then exit
"""

import base64
import json
import os
import re
import socket
import sys
import time
from datetime import date, datetime, timezone
from email.utils import parsedate_to_datetime

import google.auth.exceptions
from google.auth.transport.requests import Request
from config import EMAIL_LLM_GEMINI_MODEL, EMAIL_LLM_PROVIDER, LLM_BASE_URL
from google.oauth2.credentials import Credentials
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError
from rapidfuzz import fuzz

from config import REDIS_EMAIL_PUSH, REDIS_EMAIL_DLQ, REDIS_DB_MAINTENANCE, REDIS_GEMINI_LOCK
from db.connection import DAILY_LIMITS, get_conn
from db.gmail_tokens import get_token_by_email, mailbox_is_bound, update_history_id
from logger import get_logger, init_logging
from workers.gmail_recovery import reconcile_expired_cursor
from workers.heartbeat import Heartbeat
import redis.exceptions
from workers.redis_client import get_redis

logger = get_logger(__name__)

WORKER_ID = f"{socket.gethostname()}:{os.getpid()}"


def _is_maintenance(r) -> bool:
    try:
        return bool(r.exists(REDIS_DB_MAINTENANCE))
    except Exception as exc:
        logger.warning("Redis maintenance check failed (%s) — assuming not in maintenance", exc)
        return False


def _is_ats_discover_active(r) -> bool:
    try:
        return bool(r.exists(REDIS_GEMINI_LOCK))
    except redis.exceptions.RedisError as exc:
        logger.warning("Redis ATS discover check failed (%s) — assuming not active", exc)
        return False

# set in run_worker() after forking so WORKER_ID uses the real child PID
_INFLIGHT_KEY: str = ""

_CLIENT_ID     = os.environ.get("GMAIL_CLIENT_ID", "")
_CLIENT_SECRET = os.environ.get("GMAIL_CLIENT_SECRET", "")

_MAX_ATTEMPTS    = 3            # total attempts before DLQ (1 original + 2 retries)
_RETRY_DELAYS    = [30, 300]    # seconds to wait before attempt 2 and 3
_DLQ_MAX_ENTRIES = 200

# ATS email sender domain → platform name used for Layer 1 filtering
_SENDER_TO_PLATFORM = {
    "greenhouse.io":       "greenhouse",
    "hire.lever.co":       "lever",
    "lever.co":            "lever",
    "ashbyhq.com":         "ashby",
    "myworkday.com":       "workday",
    "workday.com":         "workday",
    "smartrecruiters.com": "smartrecruiters",
    "successfactors.com":  "successfactors",
    "sap.com":             "successfactors",
    "icims.com":           "icims",
    "jobvite.com":         "jobvite",
}

# Platform → substrings to match in applications.job_url for Layer 1 DB filter
_PLATFORM_URL_HINTS: dict[str, list[str]] = {
    "greenhouse":      ["greenhouse.io"],
    "lever":           ["lever.co"],
    "ashby":           ["ashbyhq.com"],
    "workday":         ["myworkdayjobs.com", "workday.com"],
    "smartrecruiters": ["smartrecruiters.com"],
    "successfactors":  ["successfactors.com", "sap.com"],
    "icims":           ["icims.com"],
    "jobvite":         ["jobvite.com"],
}

# Atomic: remove the held entry (ARGV[1], exactly as it sits in the list) from inflight and push the entry to
# queue (ARGV[2]: the same value, or the same payload with its retry fields updated) to the source queue.
_ATOMIC_REQUEUE_LUA = """
local removed = redis.call('LREM', KEYS[1], 1, ARGV[1])
if removed > 0 then redis.call('RPUSH', KEYS[2], ARGV[2]) end
return removed
"""

# ── Model ─────────────────────────────────────────────────────────────────────

from workers.llm_client import call_llm as _call_llm


# ── Gmail helpers ──────────────────────────────────────────────────────────────

def _build_gmail_service(token_row: dict):
    """Build an authenticated Gmail API client from a stored refresh token."""
    creds = Credentials(
        token=None,
        refresh_token=token_row["refresh_token"],
        token_uri="https://oauth2.googleapis.com/token",
        client_id=_CLIENT_ID,
        client_secret=_CLIENT_SECRET,
    )
    creds.refresh(Request())   # exchange refresh token for a fresh access token
    return build("gmail", "v1", credentials=creds, cache_discovery=False)


def _extract_body(payload: dict) -> str:
    """
    Extract plain text from a Gmail message payload.

    Preference order:
      1. text/plain part
      2. text/html part (tags stripped)
      3. Single-part body.data
    """
    def _decode(data: str) -> str:
        return base64.urlsafe_b64decode(data + "==").decode("utf-8", errors="replace")

    parts = payload.get("parts", [])
    for part in parts:
        if part.get("mimeType") == "text/plain" and part.get("body", {}).get("data"):
            return _decode(part["body"]["data"])
    for part in parts:
        if part.get("mimeType") == "text/html" and part.get("body", {}).get("data"):
            html = _decode(part["body"]["data"])
            return re.sub(r"<[^>]+>", " ", html)
    body_data = payload.get("body", {}).get("data", "")
    if body_data:
        return _decode(body_data)
    return ""


def _truncate_body(text: str, max_words: int = 2000) -> str:
    """Trim body so llama-cpp's context window isn't silently truncated."""
    words = text.split()
    return " ".join(words[:max_words]) if len(words) > max_words else text


# ── Qwen inference ─────────────────────────────────────────────────────────────

_GATE_PROMPT = """/no_think
Classify this email.

Sender: {sender}
Subject: {subject}

Is this email a status update about a job application that was submitted? Examples: rejection notice, interview invitation, phone screen request, online assessment invitation, offer letter.

Output exactly one word — yes, no, or not_sure.
Never output "no" unless you are completely certain this is not about a submitted job application.
Output:"""

_EXTRACT_PROMPT = """/no_think
Extract structured information from this job application email. Output JSON only, no other text.

{body}

Output:
{{
  "company": "<company name exactly as written in the email>",
  "title": "<job title exactly as written in the email, or null if not mentioned>",
  "status": "<one of: rejected, interview, phone_screen, assessment, offer — or null if unclear>"
}}"""

_DISAMBIGUATE_PROMPT = """/think
A job application status email has arrived. I need to identify which application it belongs to.

Email:
  Company: {company}
  Job title: {title}
  Status update: {status}

Candidate applications (company names may contain typos or informal abbreviations):
{candidates}

Which application ID does this email refer to? Consider that the email company name and the stored company name may not match exactly.
Output JSON: {{"application_id": <one of the IDs listed above>}}"""


def _gate(subject: str, sender: str) -> str:
    """Call 1: classify subject+sender. Returns 'yes', 'no', or 'not_sure'."""
    prompt = _GATE_PROMPT.format(sender=sender, subject=subject)
    raw = _call_llm(prompt).lower()
    for token in ("yes", "not_sure", "no"):
        if token in raw:
            return token
    return "not_sure"  # safe default — a false not_sure costs one extra call; a false no loses a real update


def _extract(body: str) -> dict:
    """Call 2: extract company, title, status from full email body."""
    prompt = _EXTRACT_PROMPT.format(body=_truncate_body(body))
    text = _call_llm(prompt)
    m = re.search(r"\{[^}]+\}", text, re.DOTALL)
    if not m:
        return {}
    try:
        return json.loads(m.group())
    except json.JSONDecodeError:
        return {}


def _disambiguate(extracted: dict, candidates: list) -> "int | None":
    """
    Layer 4: given 2-3 matching candidates, use /think mode to pick one.
    Returns the chosen application ID, or None if model cannot decide.
    """
    lines = "\n".join(
        f"  ID {c['id']}: {c['company']}"
        + (f" — {c['job_title']}" if c.get("job_title") else "")
        + (f" (applied {c['applied_date']})" if c.get("applied_date") else "")
        for c in candidates
    )
    prompt = _DISAMBIGUATE_PROMPT.format(
        company=extracted.get("company", "unknown"),
        title=extracted.get("title") or "not mentioned",
        status=extracted.get("status") or "unknown",
        candidates=lines,
    )
    text = _call_llm(prompt)
    m = re.search(r"\{[^}]+\}", text, re.DOTALL)
    if not m:
        return None
    try:
        chosen_id = int(json.loads(m.group()).get("application_id", 0))
        if any(c["id"] == chosen_id for c in candidates):
            return chosen_id
    except (json.JSONDecodeError, ValueError, TypeError):
        pass
    return None


# ── Matching funnel ────────────────────────────────────────────────────────────

def _sender_domain(email_from: str) -> str:
    if "@" in email_from:
        return email_from.split("@")[-1].rstrip("> \t").lower()
    return ""


def _get_candidates(user_id: int, platform: "str | None") -> list:
    """Layer 1 + DB fetch: return active applications for this user, optionally
    filtered by ATS platform (matched via job_url substring)."""
    with get_conn() as conn:
        if platform:
            hints = _PLATFORM_URL_HINTS.get(platform, [])
            if hints:
                where = " OR ".join(["job_url ILIKE %s"] * len(hints))
                rows = conn.execute(
                    f"""SELECT id, company, job_title, ats_company, applied_date
                          FROM applications
                         WHERE user_id = %s AND status = 'active'
                           AND ({where})""",
                    (user_id, *[f"%{h}%" for h in hints]),
                ).fetchall()
                return [dict(r) for r in rows]
        rows = conn.execute(
            """SELECT id, company, job_title, ats_company, applied_date
                 FROM applications
                WHERE user_id = %s AND status = 'active'""",
            (user_id,),
        ).fetchall()
        return [dict(r) for r in rows]


def _sent_before_application(app: dict, sent: "date | None") -> bool:
    """True when the message predates the application (one day of slack for time zones): an old
    rejection or offer cannot be about an application made after it, e.g. a re-application to the same company."""
    applied = app.get("applied_date")
    return bool(sent and applied and (applied - sent).days > 1)   # a difference, so date.min cannot overflow


def _message_time(date_header: "str | None", internal_date_ms: "str | int | None") -> "datetime | None":
    """When the message was sent: the earlier of its Date header and Gmail's own receive time (internalDate,
    milliseconds since the epoch), whichever can be read. The earlier one, because the check this feeds
    refuses a message that predates the application: a header dated in the future must not make an old
    message look new. None when neither can be read."""
    times = []
    try:
        sent = parsedate_to_datetime(date_header) if date_header else None
        if sent is not None:
            sent.date()   # a year or offset beyond what date can hold raises here, not later
            # In UTC, the same calendar the Gmail time is read in: a header's local date can differ from it
            times.append((sent if sent.tzinfo else sent.replace(tzinfo=timezone.utc)).astimezone(timezone.utc))
    except (TypeError, ValueError, OverflowError):
        pass
    try:
        times.append(datetime.fromtimestamp(int(internal_date_ms) / 1000, tz=timezone.utc))
    except (TypeError, ValueError, OverflowError, OSError):
        pass
    return min(times) if times else None


def _match_candidates(user_id: int, company: str, title: "str | None", email_from: str,
                      sent: "date | None" = None) -> list:
    """
    Run Layers 1-3 of the matching funnel.

    Layer 1 — ATS domain filter (DB query scoped to platform)
    Layer 2 — Qwen extraction already done (company + title passed in as args)
    Layer 3 — rapidfuzz: WRatio ≥ 80 on company (required); token_sort_ratio ≥ 70
               on title (optional — skipped when Qwen didn't extract a title).
    """
    platform = _SENDER_TO_PLATFORM.get(_sender_domain(email_from))
    candidates = _get_candidates(user_id, platform)

    matched = []
    for app in candidates:
        if _sent_before_application(app, sent):
            continue
        db_company = (app.get("ats_company") or app.get("company") or "").strip()
        if not db_company:
            continue
        if fuzz.WRatio(company.lower(), db_company.lower()) < 80:
            continue
        if title and app.get("job_title"):
            if fuzz.token_sort_ratio(title.lower(), app["job_title"].lower()) < 70:
                continue
        matched.append(app)
    return matched


# ── DB writes ──────────────────────────────────────────────────────────────────

_TERMINAL_STATUSES = frozenset({"rejected", "offer"})


def _update_application(app_id: int, email_status: str, ats_company: "str | None", ats_title: "str | None",
                        user_id: int, gmail_email: str, connection_no: int, gmail_message_id: str) -> bool:
    """
    Set email_status (and optionally ats_company/ats_title) on an application, only while the user's
    connection to `gmail_email` (the one the message was read from) is still the same connection_no
    (checked in the same statement as the write, with the token row locked FOR SHARE so a replacement of the
    mailbox waits for this write to commit, or is seen by it), and only the first time this message is applied: the
    message is recorded in applied_emails in that same statement, so a message delivered again (a retry, a
    recovery batch sent twice) cannot close a second application once the first has left the active set.
    Returns False when the mailbox was replaced or reconnected meanwhile, or the message was applied before:
    nothing is written.
    Also flips status → 'closed' for terminal email statuses (rejected, offer).
    Uses COALESCE so we never overwrite an already-set ats_company/ats_title with NULL.
    """
    close = "status = 'closed'," if email_status in _TERMINAL_STATUSES else ""
    with get_conn() as conn:
        changed = conn.execute(f"""
            WITH bound AS (SELECT 1 FROM gmail_tokens
                            WHERE user_id = %s AND lower(gmail_email) = lower(%s) AND connection_no = %s
                              FOR SHARE),
                 claimed AS (INSERT INTO applied_emails (user_id, gmail_message_id)
                             SELECT %s, %s FROM bound
                             ON CONFLICT DO NOTHING
                             RETURNING 1)
            UPDATE applications
               SET {close}
                   email_status = %s,
                   ats_company  = COALESCE(%s, ats_company),
                   ats_title    = COALESCE(%s, ats_title)
             WHERE id = %s AND EXISTS (SELECT 1 FROM claimed)
        """, (user_id, gmail_email, connection_no, user_id, gmail_message_id,
              email_status, ats_company, ats_title, app_id))
        return changed.rowcount == 1


def _write_unmatched(
    user_id: int,
    gmail_email: str,
    connection_no: int,
    email_from: str,
    subject: str,
    company: "str | None",
    title: "str | None",
    status: "str | None",
    body: str,
    received_at: "str | None",
    gmail_message_id: "str | None" = None,
) -> bool:
    """Keep a message no application matched, only while the user's connection to `gmail_email` (the one it
    was read from) is still the same connection_no (checked in the same statement as the write). Returns False
    when the mailbox was replaced or reconnected meanwhile: nothing is written, so the old connection's sender,
    subject and text do not stay under the account."""
    with get_conn() as conn:
        written = conn.execute("""
            INSERT INTO unmatched_emails
                (user_id, gmail_message_id, email_from, email_subject,
                 extracted_company, extracted_title, extracted_status,
                 email_snippet, received_at)
            SELECT %s, %s, %s, %s, %s, %s, %s, %s, %s
             WHERE EXISTS (SELECT 1 FROM gmail_tokens
                            WHERE user_id = %s AND lower(gmail_email) = lower(%s)
                              AND connection_no = %s
                              FOR SHARE)
            ON CONFLICT (gmail_message_id)
            WHERE gmail_message_id IS NOT NULL
            DO NOTHING
        """, (user_id, gmail_message_id, email_from, subject, company,
              title, status, body[:300] if body else None,
              received_at or None, user_id, gmail_email, connection_no))
        return written.rowcount == 1


def _already_applied(user_id: int, gmail_message_id: "str | None") -> bool:
    """True when this message already updated an application (its row in applied_emails)."""
    if not gmail_message_id:
        return False
    with get_conn() as conn:
        return conn.execute(
            "SELECT 1 FROM applied_emails WHERE user_id = %s AND gmail_message_id = %s",
            (user_id, gmail_message_id),
        ).fetchone() is not None


def _keep_unmatched(user_id: int, gmail_email: str, connection_no: int, *fields) -> None:
    """_write_unmatched, logging when nothing was written (the mailbox was replaced, or the message was kept before).
    A message that already updated an application is not kept: its application has left the active set, so
    a delivery again finds no candidate, and it is not an unmatched message."""
    message_id = fields[7] if len(fields) > 7 else None   # same order as _write_unmatched's remaining arguments
    if _already_applied(user_id, message_id):
        logger.info("unmatched message not written: message_id=%s was applied before", message_id)
        return
    if not _write_unmatched(user_id, gmail_email, connection_no, *fields):
        logger.info("unmatched message not written: user_id=%s no longer has mailbox %s, or it was kept already",
                    user_id, gmail_email)


# ── DLQ ───────────────────────────────────────────────────────────────────────

def _push_to_dlq(r, payload: dict) -> bool:
    """Store the payload in the dead-letter list. True only when it is stored: the caller may then let go of
    its own copy; on False that copy is the last one and must be kept."""
    try:
        entry = json.dumps({
            "_dlq_added_at": datetime.now(timezone.utc).isoformat(),
            "payload": payload,
        })
        pipe = r.pipeline()
        pipe.lpush(REDIS_EMAIL_DLQ, entry)
        pipe.ltrim(REDIS_EMAIL_DLQ, 0, _DLQ_MAX_ENTRIES - 1)
        pipe.execute()
        logger.warning("dlq: email=%s attempts=%s", payload.get("email"), payload.get("_attempts"))
        return True
    except Exception as exc:
        logger.error("dlq push failed, the entry is kept in the queue: %s", exc)
        return False


# ── Recovery ───────────────────────────────────────────────────────────────────

def _recover_stuck_jobs(r) -> None:
    """
    On startup: find inflight keys from dead workers, drain them back to the
    source queue so those notifications are retried.

    A worker is considered dead when its heartbeat key
    (worker:alive:email_processor:{hostname}:{pid}) is absent.
    We never drain our own inflight key — WORKER_ID is skipped.
    """
    prefix = "queue:email:push:inflight:"
    cursor = 0
    recovered = 0
    while True:
        cursor, keys = r.scan(cursor, match=f"{prefix}*", count=100)
        for key in keys:
            key_str = key.decode() if isinstance(key, bytes) else key
            peer_id = key_str[len(prefix):]
            if peer_id == WORKER_ID:
                continue
            heartbeat_key = f"worker:alive:email_processor:{peer_id}"
            if r.exists(heartbeat_key):
                continue  # peer is still alive
            # drain tail → source, one item at a time
            while True:
                raw = r.lindex(key_str, -1)
                if raw is None:
                    break
                raw_str = raw.decode() if isinstance(raw, bytes) else raw
                r.rpush(REDIS_EMAIL_PUSH, raw_str)
                r.lrem(key_str, 1, raw_str)
                recovered += 1
        if cursor == 0:
            break
    if recovered:
        logger.info("recovered %d stuck jobs from dead workers", recovered)


# ── Per-message processing ─────────────────────────────────────────────────────

def _bound_or_log(user_id: int, gmail_email: str, connection_no: int, message_id: str, step: str) -> bool:
    """Checked right before mail content goes to the classifier: the account must still have this mailbox
    under the same connection.
    The Gmail client was built earlier, so a replaced mailbox's old credential can still read mail;
    this check is what stops that mail from being sent on."""
    if mailbox_is_bound(user_id, gmail_email, connection_no):
        return True
    logger.warning("not sent to %s: user_id=%s no longer has mailbox %s message_id=%s",
                   step, user_id, gmail_email, message_id)
    return False


def _process_message(gmail, user_id: int, gmail_email: str, connection_no: int, message_id: str) -> None:
    """
    Process one Gmail message through the full pipeline:
      gate → (if yes/not_sure) fetch body → extract → match funnel → DB update.

    Raises on transient failures (API errors, inference errors) so the caller
    can decide whether to retry the whole notification batch.
    Does NOT raise on logical non-matches — those are written to unmatched_emails.
    """
    # A message already applied (a retried batch, a recovery batch sent twice) needs no classifier calls;
    # _update_application still claims it atomically against two workers racing.
    if _already_applied(user_id, message_id):
        logger.info("message_id=%s was applied before — skipped", message_id)
        return
    # Fetch metadata only — no body, no quota cost for full messages yet
    meta = gmail.users().messages().get(
        userId="me",
        id=message_id,
        format="metadata",
        metadataHeaders=["Subject", "From", "Date"],
    ).execute()

    headers  = {h["name"]: h["value"] for h in meta.get("payload", {}).get("headers", [])}
    subject  = headers.get("Subject", "")
    sender   = headers.get("From", "")
    sent_at  = _message_time(headers.get("Date"), meta.get("internalDate"))

    # Gate — subject + sender only (~5-6s warm)
    if not _bound_or_log(user_id, gmail_email, connection_no, message_id, "gate"):
        return
    gate = _gate(subject, sender)
    logger.debug("gate=%s message_id=%s subject=%r", gate, message_id, subject[:80])

    if gate == "no":
        logger.debug("gate=no — discarding message_id=%s", message_id)
        return

    # Fetch full body (only when gate says yes or not_sure)
    full    =gmail.users().messages().get(userId="me", id=message_id, format="full").execute()
    body    = _extract_body(full.get("payload", {}))
    snippet = body[:300]

    # Extraction — company, title, status (~25-30s). The mailbox check sits after the fetch, right before the call.
    if not _bound_or_log(user_id, gmail_email, connection_no, message_id, "extraction"):
        return
    extracted = _extract(body)
    company   = (extracted.get("company") or "").strip()
    title     = extracted.get("title") or None
    status    = extracted.get("status") or None

    if not company or not status:
        logger.debug("extraction incomplete for message_id=%s: %s", message_id, extracted)
        return  # not enough signal to act

    logger.info("extracted company=%r title=%r status=%r message_id=%s", company, title, status, message_id)

    # Layers 1-3: ATS domain filter + fuzzy match
    # A message with no usable time cannot be checked against the application date: it is kept for you to
    # look at, never applied automatically.
    if sent_at is None:
        logger.warning("no usable date on message_id=%s: kept as unmatched, not applied", message_id)
        _keep_unmatched(user_id, gmail_email, connection_no, sender, subject, company, title, status, snippet, None, message_id)
        return
    candidates = _match_candidates(user_id, company, title, sender, sent_at.date())

    if not candidates:
        _keep_unmatched(user_id, gmail_email, connection_no, sender, subject, company, title, status, snippet, sent_at, message_id)
        logger.info("unmatched: 0 candidates for company=%r user_id=%s message_id=%s", company, user_id, message_id)
        return

    if len(candidates) == 1:
        app_id = candidates[0]["id"]
    else:
        # Layer 4: Qwen disambiguation with /think (~30-60s)
        top3 = candidates[:3]
        if not _bound_or_log(user_id, gmail_email, connection_no, message_id, "disambiguation"):
            return
        app_id = _disambiguate(extracted, top3)
        if app_id is None:
            logger.warning(
                "disambiguation failed company=%r candidates=%s message_id=%s",
                company, [c["id"] for c in top3], message_id,
            )
            _keep_unmatched(user_id, gmail_email, connection_no, sender, subject, company, title, status, snippet, sent_at, message_id)
            return

    if not _update_application(app_id, status, company, title, user_id, gmail_email, connection_no, message_id):
        logger.warning("not applied: user_id=%s no longer has mailbox %s, app_id=%s is gone, or message_id=%s "
                       "was applied before", user_id, gmail_email, app_id, message_id)
        return
    logger.info(
        "updated app_id=%s email_status=%s company=%r user_id=%s message_id=%s",
        app_id, status, company, user_id, message_id,
    )


# ── Notification processing ────────────────────────────────────────────────────

def _parse_time(value) -> "datetime | None":
    """An ISO time written by renew_gmail_watch, or None when absent or unreadable."""
    try:
        return datetime.fromisoformat(value) if value else None
    except (TypeError, ValueError):
        return None


def _recover_expired_cursor(gmail, token_row: dict, observed_at: datetime) -> str:
    """The saved cursor is gone (history.list 404). Same recovery as the daily renewal, so it does not
    matter which of the two meets the 404 first: queue the INBOX mail since the outage began, move the
    cursor to Gmail's current one. This notification is then done; the recovered messages are queued apart."""
    try:
        profile = gmail.users().getProfile(userId="me").execute()
        recovered = reconcile_expired_cursor(gmail, token_row["user_id"], token_row["gmail_email"],
                                             str(profile["historyId"]), token_row.get("history_updated_at"),
                                             observed_at, token_row["connection_no"])
    except Exception as exc:
        logger.error("recovery after expired cursor failed user_id=%s: %s", token_row["user_id"], exc, exc_info=True)
        return "retry"
    return "discard" if recovered else "retry"


def _process_notification(raw_str: str, r) -> str:
    """
    Expand one Pub/Sub notification into individual Gmail messages and process each.

    Returns:
      "done"    — notification fully handled; remove from inflight
      "retry"   — transient failure; caller will requeue with incremented _attempts
      "discard" — permanent failure (bad payload, unknown user, revoked OAuth); drop
    """
    try:
        payload = json.loads(raw_str)
    except json.JSONDecodeError:
        logger.warning("malformed notification payload: %r", raw_str[:200])
        return "discard"

    email_address = payload.get("email", "")
    history_id    = payload.get("history_id", "")
    direct_msg_id = payload.get("msg_id")  # set by catch-up path; skip history.list

    if not email_address or not history_id:
        logger.warning("notification missing email or history_id: %s", payload)
        return "discard"

    try:
        token_row = get_token_by_email(email_address)
    except Exception as exc:
        logger.error("DB lookup failed for email=%s: %s", email_address, exc, exc_info=True)
        return "retry"

    if token_row is None:
        logger.warning("no token found for email=%s — discarding", email_address)
        return "discard"

    user_id = token_row["user_id"]

    # Recovery work names the account that queued it. If the mailbox belongs to another account now,
    # this work must not run with that account's applications and credentials.
    queued_by = payload.get("user_id")
    if queued_by is not None and queued_by != user_id:
        logger.warning("mailbox %s moved from user_id=%s to user_id=%s since this was queued — discarding",
                       email_address, queued_by, user_id)
        return "discard"
    # The same account may have connected another mailbox since, and later this address again: that is a
    # new connection, and work queued under the earlier one is not for it.
    queued_under = payload.get("connection_no")
    if queued_under is not None and queued_under != token_row["connection_no"]:
        logger.warning("mailbox %s of user_id=%s was reconnected since this was queued (connection %s, now %s) "
                       "— discarding", email_address, user_id, queued_under, token_row["connection_no"])
        return "discard"

    # Build an authenticated Gmail service
    try:
        gmail = _build_gmail_service(token_row)
    except google.auth.exceptions.RefreshError as exc:
        logger.error(
            "OAuth revoked for user_id=%s email=%s — "
            "user_id=%s must sign in and link Gmail again (POST /oauth/start): %s",
            user_id, email_address, user_id, exc,
        )
        return "discard"
    except HttpError as exc:
        if "invalid_grant" in str(exc):
            logger.error(
                "OAuth revoked for user_id=%s email=%s — "
                "user_id=%s must sign in and link Gmail again (POST /oauth/start)",
                user_id, email_address, user_id,
            )
            return "discard"
        logger.error("Gmail auth failed user_id=%s: %s", user_id, exc, exc_info=True)
        return "retry"
    except Exception as exc:
        logger.error("Gmail service build failed user_id=%s: %s", user_id, exc, exc_info=True)
        return "retry"

    # history.list: expand notification → individual message IDs (paginated)
    # Catch-up payloads include msg_id directly — skip history.list entirely.
    if direct_msg_id:
        message_ids = [direct_msg_id]
        new_history_id = history_id
        observed_at = _parse_time(payload.get("observed_at"))   # when the sender read that cursor
    else:
        observed_at = datetime.now(timezone.utc)   # before history.list reads the new cursor
        start_id = token_row.get("last_history_id") or history_id
        message_ids = []
        new_history_id = history_id
        page_token = None
        while True:
            kwargs = dict(userId="me", startHistoryId=start_id, historyTypes=["messageAdded"])
            if page_token:
                kwargs["pageToken"] = page_token
            try:
                history_resp = gmail.users().history().list(**kwargs).execute()
            except HttpError as exc:
                if exc.resp.status == 404:
                    logger.warning("history.list: startHistoryId=%s expired for user_id=%s — recovering missed mail",
                                   start_id, user_id)
                    return _recover_expired_cursor(gmail, token_row, observed_at)
                logger.error("history.list failed user_id=%s: %s", user_id, exc, exc_info=True)
                return "retry"
            except Exception as exc:
                logger.error("history.list failed user_id=%s: %s", user_id, exc, exc_info=True)
                return "retry"
            new_history_id = history_resp.get("historyId", new_history_id)
            message_ids.extend(
                added["message"]["id"]
                for record in history_resp.get("history", [])
                for added in record.get("messagesAdded", [])
                if added.get("message", {}).get("id")
            )
            page_token = history_resp.get("nextPageToken")
            if not page_token:
                break

    logger.info(
        "history.list returned %d message(s) for user_id=%s email=%s",
        len(message_ids), user_id, email_address,
    )

    # Process each message; track failures so the cursor is not advanced on error
    any_failed = False
    for message_id in message_ids:
        try:
            _process_message(gmail, user_id, token_row["gmail_email"], token_row["connection_no"], message_id)
        except RuntimeError as exc:
            logger.error("inference error message_id=%s: %s", message_id, exc, exc_info=True)
            any_failed = True
        except HttpError as exc:
            logger.error("Gmail API error message_id=%s: %s", message_id, exc, exc_info=True)
            any_failed = True
        except Exception as exc:
            logger.error("unexpected error message_id=%s: %s", message_id, exc, exc_info=True)
            any_failed = True

    if any_failed:
        return "retry"

    # A recovered message carries the cursor of the whole batch it came from. Only the producer moves the
    # cursor, after it has queued the whole batch (gmail_recovery.reconcile_expired_cursor): if the worker
    # moved it on one item, a batch the producer failed to finish queueing would never be listed again.
    if direct_msg_id:
        return "done"

    # Advance the cursor only after all messages processed successfully
    try:
        update_history_id(user_id, new_history_id, token_row["gmail_email"], observed_at, token_row["connection_no"])
    except Exception as exc:
        logger.error("failed to update last_history_id user_id=%s: %s", user_id, exc)
        # Non-fatal: worst case we reprocess the same messages on the next notification
        # (idempotent — email_status just gets overwritten with the same value)

    return "done"


# ── Main loop ──────────────────────────────────────────────────────────────────

def run_worker(once: bool = False) -> None:
    global _INFLIGHT_KEY
    _VALID_PROVIDERS = {"gemini", "local"}
    if EMAIL_LLM_PROVIDER not in _VALID_PROVIDERS:
        raise RuntimeError(
            f"EMAIL_LLM_PROVIDER must be 'gemini' or 'local', got {EMAIL_LLM_PROVIDER!r}"
        )
    if EMAIL_LLM_PROVIDER == "gemini" and not (os.environ.get("GEMINI_API_KEY_USER_1") or os.environ.get("GOOGLE_API_KEY")):
        raise RuntimeError("GEMINI_API_KEY_USER_1 (or GOOGLE_API_KEY) not set — required when EMAIL_LLM_PROVIDER=gemini")
    if EMAIL_LLM_PROVIDER == "gemini" and EMAIL_LLM_GEMINI_MODEL not in DAILY_LIMITS:
        # Without a quota entry every classification is refused, so each mail would be retried and then
        # dead-lettered while the worker looks healthy: refuse to start instead.
        raise RuntimeError(
            f"EMAIL_LLM_GEMINI_MODEL {EMAIL_LLM_GEMINI_MODEL!r} has no entry in DAILY_LIMITS (db/connection.py)"
        )
    if EMAIL_LLM_PROVIDER == "local" and not LLM_BASE_URL:
        logger.error(
            "LLM_BASE_URL is not set — start llama-server and set LLM_BASE_URL in .env "
            "(e.g. http://localhost:8080/v1)"
        )
        raise RuntimeError("LLM_BASE_URL not configured")
    _INFLIGHT_KEY = f"queue:email:push:inflight:{WORKER_ID}"

    r = get_redis()
    _recover_stuck_jobs(r)

    _hw = {"count": 0}
    _hb = Heartbeat(r, "email_processor", lambda: _hw["count"], interval_s=30).start()

    logger.info(
        "email-processor started worker_id=%s inflight=%s",
        WORKER_ID, _INFLIGHT_KEY,
    )

    while True:
        while _is_maintenance(r):
            logger.info("Maintenance window active — pausing for 30s")
            time.sleep(30)

        if not once:
            while _is_ats_discover_active(r):
                logger.info("ATS discover batch active — pausing email processing for 30s")
                time.sleep(30)

        # LMOVE: atomically pop from source tail → push to inflight head
        # Producers lpush (left); we consume from right → FIFO order
        raw = r.lmove(REDIS_EMAIL_PUSH, _INFLIGHT_KEY, "RIGHT", "LEFT")
        if raw is None:
            # Queue empty — block for up to 5s waiting for a new item
            raw = r.blmove(REDIS_EMAIL_PUSH, _INFLIGHT_KEY, 5, "RIGHT", "LEFT")
        if raw is None:
            if once:
                break
            continue

        raw_str = raw.decode() if isinstance(raw, bytes) else raw

        # Check retry deferral: if this item has a _retry_after timestamp that
        # hasn't elapsed yet, put it back and move on
        try:
            check = json.loads(raw_str)
            retry_after = check.get("_retry_after", 0)
            if retry_after and time.time() < retry_after:
                r.eval(_ATOMIC_REQUEUE_LUA, 2, _INFLIGHT_KEY, REDIS_EMAIL_PUSH, raw_str, raw_str)
                time.sleep(1)
                if once:
                    break
                continue
        except (json.JSONDecodeError, TypeError):
            pass

        result = _process_notification(raw_str, r)

        if result == "done" or result == "discard":
            r.lrem(_INFLIGHT_KEY, 1, raw_str)

        elif result == "retry":
            try:
                payload = json.loads(raw_str)
            except json.JSONDecodeError:
                payload = {}
            attempts = payload.get("_attempts", 0)

            if attempts >= _MAX_ATTEMPTS - 1 and _push_to_dlq(r, payload):
                r.lrem(_INFLIGHT_KEY, 1, raw_str)
                logger.warning(
                    "max attempts reached — moved to DLQ email=%s", payload.get("email")
                )
            else:
                # Below the limit: try again later. At the limit with the dead-letter list unreachable: the
                # same, so the entry is not lost (it goes back with the same attempt count and a delay).
                attempts = min(attempts, _MAX_ATTEMPTS - 2)
                delay = _RETRY_DELAYS[attempts] if attempts < len(_RETRY_DELAYS) else _RETRY_DELAYS[-1]
                payload["_attempts"]    = attempts + 1
                payload["_retry_after"] = time.time() + delay
                new_raw = json.dumps(payload)
                r.eval(_ATOMIC_REQUEUE_LUA, 2, _INFLIGHT_KEY, REDIS_EMAIL_PUSH, raw_str, new_raw)
                logger.info(
                    "retry attempt=%d delay=%ds email=%s",
                    attempts + 1, delay, payload.get("email"),
                )

        _hw["count"] += 1

        if once:
            break

    _hb.stop()
    logger.info("email-processor stopped")


if __name__ == "__main__":
    init_logging("email_processor")
    once = "--once" in sys.argv
    run_worker(once=once)
