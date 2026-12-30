"""
db/gmail_tokens.py — DB operations for gmail_tokens table.

One row per user. Stores encrypted OAuth refresh token and Gmail watch state.
All callers work with plaintext tokens — encryption/decryption is handled here.
"""

import os
from datetime import datetime

from cryptography.fernet import Fernet

from db.connection import get_conn
from logger import get_logger

logger = get_logger(__name__)

_fernet: "Fernet | None" = None


def _get_fernet() -> Fernet:
    global _fernet
    if _fernet is None:
        key = os.environ.get("GMAIL_TOKEN_ENCRYPTION_KEY", "")
        if not key:
            raise RuntimeError("GMAIL_TOKEN_ENCRYPTION_KEY is not set")
        _fernet = Fernet(key.encode())
    return _fernet


def _encrypt(plaintext: str) -> str:
    return _get_fernet().encrypt(plaintext.encode()).decode()


def _decrypt(ciphertext: str) -> str:
    return _get_fernet().decrypt(ciphertext.encode()).decode()


def upsert_token(user_id: int, gmail_email: str, refresh_token: str, watch_id: str, watch_expires_at: str,
                 session_key: str) -> bool:
    """Store (or replace) the OAuth refresh token for a user, together with the Gmail watch just set up for it:
    one statement, so a connection never exists without its watch (nor a watch without its connection).
    Written only while the sign-in that started the authorization (`session_key`) still belongs to this active
    user; that row is locked for the write, so a password reset or sign-out cannot land between the check and
    the write. Returns False, writing nothing, when that sign-in has ended.
    The history cursor belongs to one mailbox: re-authorizing the same mailbox keeps it, connecting a
    different one clears it (and its timestamp), so the new mailbox starts its own instead of being
    compared with the old mailbox's numbers. (In an UPDATE, gmail_tokens.gmail_email is the old value.)"""
    token_enc = _encrypt(refresh_token)
    with get_conn() as conn:
        written = conn.execute("""
            INSERT INTO gmail_tokens (user_id, gmail_email, refresh_token_enc, watch_id, watch_expires_at, updated_at)
            SELECT s.user_id, %s, %s, %s, %s, NOW()
            FROM auth_session s JOIN users u ON u.id = s.user_id
            WHERE s.token_hash = %s AND s.user_id = %s AND s.expires_at > NOW() AND u.is_active
            FOR SHARE OF s
            ON CONFLICT (user_id) DO UPDATE
                SET last_history_id    = CASE WHEN lower(gmail_tokens.gmail_email) = lower(EXCLUDED.gmail_email)
                                              THEN gmail_tokens.last_history_id END,
                    history_updated_at = CASE WHEN lower(gmail_tokens.gmail_email) = lower(EXCLUDED.gmail_email)
                                              THEN gmail_tokens.history_updated_at END,
                    connection_no      = CASE WHEN lower(gmail_tokens.gmail_email) = lower(EXCLUDED.gmail_email)
                                              THEN gmail_tokens.connection_no ELSE gmail_tokens.connection_no + 1 END,
                    gmail_email        = EXCLUDED.gmail_email,
                    refresh_token_enc  = EXCLUDED.refresh_token_enc,
                    watch_id           = EXCLUDED.watch_id,
                    watch_expires_at   = EXCLUDED.watch_expires_at,
                    updated_at         = NOW()
        """, (gmail_email, token_enc, watch_id, watch_expires_at, session_key, user_id)).rowcount == 1
    if written:
        logger.info("upserted gmail token for user_id=%s email=%s", user_id, gmail_email)
    else:
        logger.warning("gmail token for user_id=%s not stored: the sign-in that started it has ended", user_id)
    return written


def update_watch(user_id: int, watch_id: str, expires_at: str, gmail_email: str) -> bool:
    """Store the Gmail watch ID and expiry after calling gmail.users.watch() for `gmail_email`.
    Only while the row still holds that mailbox: if the user connected another one meanwhile, this watch
    belongs to the old mailbox and must not stand as the new one's. Returns False when nothing was written."""
    with get_conn() as conn:
        return conn.execute("""
            UPDATE gmail_tokens
            SET watch_id         = %s,
                watch_expires_at = %s,
                updated_at       = NOW()
            WHERE user_id = %s AND lower(gmail_email) = lower(%s)
        """, (watch_id, expires_at, user_id, gmail_email)).rowcount == 1


# True when the stored cursor is absent, not a number, or older than the new one. CASE keeps the cast
# from running on a value that is not numeric.
_CURSOR_ADVANCES = ("CASE WHEN last_history_id IS NULL OR last_history_id !~ '^[0-9]+$' THEN TRUE "
                    "ELSE last_history_id::numeric < %s::numeric END")


def update_history_id(user_id: int, history_id: str, gmail_email: str,
                      observed_at: "datetime | None" = None, connection_no: "int | None" = None) -> bool:
    """Move the saved historyId forward after handling a Pub/Sub notification or a recovery.
    The cursor never moves backward: a delayed item that carries an older snapshot than live
    processing has already saved leaves the cursor (and history_updated_at) as they are.
    Only for the mailbox the work came from: if the user authorized another mailbox meanwhile,
    the row now belongs to that one and this cursor must not overwrite its cursor.
    observed_at: a time taken BEFORE the cursor value was read from Gmail. It is saved as history_updated_at
    (recovery lists mail from that time on), so mail that arrived between the read and the save is not skipped.
    None means "now", which is only right when the cursor was read at this moment.
    connection_no: the connection the work was queued under (see upsert_token). When given, a cursor from a
    retired connection is refused even if the account has since reconnected the same address.
    Returns False when nothing was written (that is, the mailbox was replaced)."""
    history_id = str(history_id)
    if not history_id.isdigit():
        raise ValueError(f"Gmail historyId is not a number: {history_id!r}")
    with get_conn() as conn:
        return conn.execute(f"""
            UPDATE gmail_tokens
            SET last_history_id    = CASE WHEN {_CURSOR_ADVANCES} THEN %s ELSE last_history_id END,
                history_updated_at = CASE WHEN {_CURSOR_ADVANCES} THEN COALESCE(%s, NOW()) ELSE history_updated_at END,
                updated_at         = NOW()
            WHERE user_id = %s AND lower(gmail_email) = lower(%s)
              AND (%s::int IS NULL OR connection_no = %s::int)
        """, (history_id, history_id, history_id, observed_at, user_id, gmail_email,
              connection_no, connection_no)).rowcount == 1


def mailbox_is_bound(user_id: int, gmail_email: str, connection_no: int) -> bool:
    """True while this account still has this mailbox under this connection (a replaced mailbox no longer
    matches, nor does one the account left and came back to: that is a newer connection)."""
    with get_conn() as conn:
        return conn.execute("""
            SELECT 1 FROM gmail_tokens
            WHERE user_id = %s AND lower(gmail_email) = lower(%s) AND connection_no = %s
        """, (user_id, gmail_email, connection_no)).fetchone() is not None


def get_binding_by_email(gmail_email: str) -> "dict | None":
    """Who holds this mailbox right now: {"user_id", "connection_no"}, or None when nobody does.
    Stamped on a notification when it is queued, so it is later delivered only to the connection it was for."""
    with get_conn() as conn:
        row = conn.execute("""
            SELECT user_id, connection_no FROM gmail_tokens WHERE gmail_email = %s
        """, (gmail_email,)).fetchone()
    return dict(row) if row else None


def get_token(user_id: int) -> "dict | None":
    """
    Return the token row for a user with refresh_token decrypted.
    Returns None if the user has no token stored.
    """
    with get_conn() as conn:
        row = conn.execute("""
            SELECT user_id, gmail_email, refresh_token_enc,
                   watch_id, watch_expires_at, last_history_id
            FROM gmail_tokens
            WHERE user_id = %s
        """, (user_id,)).fetchone()
    if row is None:
        return None
    result = dict(row)
    result["refresh_token"] = _decrypt(result.pop("refresh_token_enc"))
    return result


def get_token_by_email(gmail_email: str) -> "dict | None":
    """
    Return the token row for a user identified by their Gmail address.
    Used by email_processor to look up the right user from a Pub/Sub notification.
    """
    with get_conn() as conn:
        row = conn.execute("""
            SELECT user_id, gmail_email, refresh_token_enc,
                   watch_id, watch_expires_at, last_history_id, history_updated_at, connection_no
            FROM gmail_tokens
            WHERE gmail_email = %s
        """, (gmail_email,)).fetchone()
    if row is None:
        return None
    result = dict(row)
    result["refresh_token"] = _decrypt(result.pop("refresh_token_enc"))
    return result


def get_all_tokens() -> list:
    """
    Return all token rows (refresh tokens decrypted).
    Used by renew_gmail_watch.py to check expiry for all users.
    """
    with get_conn() as conn:
        rows = conn.execute("""
            SELECT user_id, gmail_email, refresh_token_enc,
                   watch_id, watch_expires_at, last_history_id, history_updated_at, connection_no
            FROM gmail_tokens
        """).fetchall()
    result = []
    for row in rows:
        r = dict(row)
        r["refresh_token"] = _decrypt(r.pop("refresh_token_enc"))
        result.append(r)
    return result
