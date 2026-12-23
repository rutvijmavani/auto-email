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

import httplib2
from googleapiclient.errors import HttpError

from config import (GMAIL_RECONCILE_MAX_AGE_DAYS, GMAIL_RECONCILE_MAX_MESSAGES, GMAIL_RECOVERY_AOF_WAIT_MS,
                    REDIS_EMAIL_PUSH)
from db.gmail_tokens import update_history_id
from logger import get_logger
from workers.redis_client import get_redis

logger = get_logger(__name__)

# What a Gmail call can raise that means "this attempt failed, try again later": HttpError, a timeout or
# dropped connection (OSError), or the HTTP client's own failures such as a DNS error (HttpLib2Error).
GMAIL_CALL_ERRORS = (HttpError, OSError, httplib2.HttpLib2Error)


def queue_durably(email_address: str, history_id: str, msg_ids: "list[str]", user_id: int,
                  observed_at: datetime, connection_no: int) -> bool:
    """Hand messages (oldest first) to email_processor like Pub/Sub notifications, and return True only once
    Redis has them in its append-only log on disk.
    Each payload says who queued it (user_id: the worker drops it if the mailbox belongs to another account by
    then), under which connection of that account to the mailbox (connection_no: dropped if the account has
    connected a different mailbox since, even if it later came back to this address) and when the cursor was
    read (observed_at).
    Redis flushes its log only once a second, so without the wait a crash could lose queued entries after the
    cursor in Postgres had already moved past them. WAITAOF covers only writes made on its own connection, so
    the pushes and the wait go out as one pipeline on one connection; if that connection drops, the whole
    batch is sent again (duplicates are harmless: processing is idempotent). False when Redis did not confirm
    in time, AOF is off, it is older than 7.2 or the call failed: the caller must then leave the cursor."""
    if not msg_ids:
        return True
    pipe = get_redis().pipeline(transaction=False)
    for msg_id in msg_ids:
        pipe.lpush(REDIS_EMAIL_PUSH, json.dumps({
            "email": email_address, "history_id": history_id, "msg_id": msg_id,
            "user_id": user_id, "connection_no": connection_no, "observed_at": observed_at.isoformat(),
        }))
    pipe.execute_command("WAITAOF", 1, 0, GMAIL_RECOVERY_AOF_WAIT_MS)
    try:
        local_synced = pipe.execute()[-1][0]
    except Exception as exc:
        logger.error("could not queue the recovery batch durably user_id=%s: %s", user_id, exc)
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
    # Gmail lists newest first; the worker is FIFO, so queue oldest first
    if not queue_durably(email_address, current_history_id, list(reversed(ids)), user_id, observed_at, connection_no):
        logger.error("recovered messages for user_id=%s are not safely queued: cursor left untouched, "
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
