"""
workers/gmail_recovery.py — recover mail that arrived while a Gmail history cursor was lost.

Gmail keeps a history cursor for only about a week. Once it is gone (404 from history.list) the missed
interval cannot be replayed from it. Two places meet that 404: the daily watch renewal and the
email_processor worker, whichever reads the cursor first. Both recover the same way, so the rule
lives here once: queue the INBOX messages that arrived since the outage began, then move the cursor
to Gmail's current one.
"""

import json
from datetime import datetime, timedelta, timezone

from googleapiclient.errors import HttpError

from config import (GMAIL_RECONCILE_MAX_AGE_DAYS, GMAIL_RECONCILE_MAX_MESSAGES, GMAIL_RECOVERY_AOF_WAIT_MS,
                    REDIS_EMAIL_PUSH)
from db.gmail_tokens import update_history_id
from logger import get_logger
from workers.redis_client import get_redis

logger = get_logger(__name__)

# What a Gmail call can raise that means "this attempt failed, try again later" (HttpError, or a timeout
# or dropped connection, which are OSError).
GMAIL_CALL_ERRORS = (HttpError, OSError)


def enqueue_message(email_address: str, history_id: str, msg_id: str, user_id: int,
                    observed_at: datetime, connection_no: int) -> None:
    """Hand one message to email_processor like a Pub/Sub notification, plus who queued it (user_id: the
    worker drops it if the mailbox belongs to another account by then), under which connection of that
    account to the mailbox (connection_no: the worker drops it if the account has connected a different
    mailbox since, even if it later came back to this address) and when the cursor was read
    (observed_at: saved with the cursor)."""
    get_redis().lpush(REDIS_EMAIL_PUSH, json.dumps({
        "email": email_address, "history_id": history_id, "msg_id": msg_id,
        "user_id": user_id, "connection_no": connection_no, "observed_at": observed_at.isoformat(),
    }))


def queued_on_disk() -> bool:
    """True once Redis has written everything queued so far to its append-only log (WAITAOF, Redis 7.2+).
    Redis flushes that log only once a second, so without this a crash could lose queued entries after the
    cursor in Postgres had already moved past them. False when it did not confirm in time or AOF is off."""
    try:
        local_synced = get_redis().execute_command("WAITAOF", 1, 0, GMAIL_RECOVERY_AOF_WAIT_MS)[0]
    except Exception as exc:   # an older Redis, AOF turned off, or a lost connection: do not move the cursor
        logger.error("could not confirm the recovery queue is on disk: %s", exc)
        return False
    return int(local_synced) >= 1


def outage_start(since: "datetime | None") -> datetime:
    """Earliest message time worth recovering: when the cursor last moved forward, but never older than the
    configured maximum age. Mail from before the outage was already seen (or is not ours to re-read)."""
    floor = datetime.now(timezone.utc) - timedelta(days=GMAIL_RECONCILE_MAX_AGE_DAYS)
    if since is None:
        return floor
    if since.tzinfo is None:
        since = since.replace(tzinfo=timezone.utc)
    return max(since, floor)


def reconcile_expired_cursor(gmail, user_id: int, email_address: str, current_history_id: str,
                             since: "datetime | None", observed_at: datetime, connection_no: int) -> bool:
    """Gmail no longer keeps the saved cursor (404), so the missed interval cannot be replayed from it.
    Do what is still possible: queue the INBOX messages that arrived since the outage began (newest
    GMAIL_RECONCILE_MAX_MESSAGES of them), then move the cursor to Gmail's current one.
    The processor drops a message dated before the application it matches (see _match_candidates).
    connection_no is the connection the caller read the cursor under; work and checkpoint both carry it.
    Returns False on any error or when the mailbox was replaced meanwhile, leaving the cursor untouched."""
    after = int(outage_start(since).timestamp())
    try:
        listed = gmail.users().messages().list(
            userId="me", labelIds=["INBOX"], q=f"after:{after}",
            maxResults=GMAIL_RECONCILE_MAX_MESSAGES).execute()
    except GMAIL_CALL_ERRORS as exc:
        logger.warning("messages.list failed during reconcile user_id=%s: %s", user_id, exc)
        return False
    ids = [m["id"] for m in listed.get("messages", []) if m.get("id")]
    try:
        for msg_id in reversed(ids):   # Gmail lists newest first; the worker is FIFO, so queue oldest first
            enqueue_message(email_address, current_history_id, msg_id, user_id, observed_at, connection_no)
    except Exception as exc:
        logger.error("could not queue recovered messages user_id=%s: %s", user_id, exc)
        return False
    if ids and not queued_on_disk():
        logger.error("recovered messages for user_id=%s are not confirmed on disk: cursor left untouched, "
                     "recovery will be repeated", user_id)
        return False
    try:
        written = update_history_id(user_id, current_history_id, email_address, observed_at, connection_no)
    except Exception as exc:
        logger.error("failed to reset last_history_id user_id=%s: %s", user_id, exc)
        return False
    if not written:
        logger.warning("mailbox of user_id=%s was replaced during reconcile: leaving it to the new connection",
                       user_id)
        return False
    logger.warning("history cursor expired for user_id=%s: queued the newest %d INBOX message(s), "
                   "cursor reset to %s; older messages from the outage are not recoverable",
                   user_id, len(ids), current_history_id)
    return True
