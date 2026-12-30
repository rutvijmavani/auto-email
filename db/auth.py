"""Database reads and writes for sign-in. No rules here: auth/service.py decides, this file stores."""
from config import RESERVED_USER_IDS
from db.connection import get_conn

USER_COLUMNS = "id, email, name, role, is_active"


def find_user_by_email(email):
    with get_conn() as conn:
        return conn.execute("SELECT id, email, name, role, is_active, password_hash FROM users "
                            "WHERE lower(email) = lower(%s)", (email,)).fetchone()


def _next_unreserved_id(conn):
    """The next account number that Form Sync's USER_NAME_MAP does not name. Reserved numbers are passed over
    (left free for the operator), so a stranger who signs up can never become the person a form name maps to."""
    while True:
        uid = conn.execute("SELECT nextval(pg_get_serial_sequence('users', 'id')) AS id").fetchone()["id"]
        if uid not in RESERVED_USER_IDS:
            return uid


def _insert_user(conn, email, name, password_hash):
    """The new row is always a normal user. Returns the row, or None if the email is taken."""
    return conn.execute(
        "INSERT INTO users (id, email, name, password_hash) SELECT %s, %s, %s, %s "
        "WHERE NOT EXISTS (SELECT 1 FROM users WHERE lower(email) = lower(%s)) "
        "ON CONFLICT DO NOTHING RETURNING " + USER_COLUMNS,
        (_next_unreserved_id(conn), email, name, password_hash, email)).fetchone()


def create_user(email, name, password_hash):
    """Makes the account alone. Returns the row, or None if the email is taken."""
    with get_conn() as conn:
        return _insert_user(conn, email, name, password_hash)


def create_user_with_session(email, name, password_hash, token_hash, days):
    """Sign-up: the account and its first sign-in are written in ONE transaction, so a failure on the
    second leaves no account behind. Returns the user row, or None if the email is taken."""
    with get_conn() as conn:
        user = _insert_user(conn, email, name, password_hash)
        if user is None:
            return None
        conn.execute("INSERT INTO auth_session (token_hash, user_id, expires_at) "
                     "VALUES (%s, %s, NOW() + make_interval(days => %s))", (token_hash, user["id"], days))
        return user


def find_user_ids_by_email(email):
    """Ids of every account whose email matches apart from case. Normally one; more only when old data
    holds two rows that differ by case alone (the unique index on lower(email) could not be created)."""
    with get_conn() as conn:
        rows = conn.execute("SELECT id FROM users WHERE lower(email) = lower(%s) ORDER BY id", (email,)).fetchall()
    return [row["id"] for row in rows]


def set_role(user_id, role):
    """Changes the role of ONE account (by id, so it is the account the caller resolved). Making someone an
    admin ends every sign-in of theirs in the SAME transaction, decided from the role the row holds at that
    moment (locked), so a concurrent change cannot slip between the check and the write; a failure leaves
    both undone. Returns False when the account does not exist."""
    with get_conn() as conn:
        user = conn.execute("SELECT id, role FROM users WHERE id = %s FOR UPDATE", (user_id,)).fetchone()
        if user is None:
            return False
        conn.execute("UPDATE users SET role = %s WHERE id = %s", (role, user_id))
        if role == "admin" and user["role"] != "admin":
            conn.execute("DELETE FROM auth_session WHERE user_id = %s", (user_id,))
        return True


def insert_session(token_hash, user_id, days, password_hash, role):
    """Starts a sign-in only while the user still has the password AND the role it was checked with.
    Also requires the account to still be active, so a disable that lands mid sign-in issues no token.
    Returns False when any of these changed meanwhile (a reset, a grant of admin, a disable), so no session outlives them."""
    with get_conn() as conn:
        return conn.execute(
            "INSERT INTO auth_session (token_hash, user_id, expires_at) "
            "SELECT %s, id, NOW() + make_interval(days => %s) FROM users "
            "WHERE id = %s AND password_hash = %s AND role = %s AND is_active FOR SHARE",
            (token_hash, days, user_id, password_hash, role)).rowcount == 1


def replace_password(user_id, password_hash):
    """Sets the new password and ends every sign-in of the user in ONE transaction."""
    with get_conn() as conn:
        conn.execute("UPDATE users SET password_hash = %s WHERE id = %s", (password_hash, user_id))
        conn.execute("DELETE FROM auth_session WHERE user_id = %s", (user_id,))


def find_user_by_token_hash(token_hash):
    """The user of a sign-in that has not expired, or None."""
    with get_conn() as conn:
        return conn.execute(
            "SELECT u.id, u.email, u.name, u.role, u.is_active FROM auth_session s "
            "JOIN users u ON u.id = s.user_id WHERE s.token_hash = %s AND s.expires_at > NOW()",
            (token_hash,)).fetchone()


def delete_session(token_hash):
    with get_conn() as conn:
        conn.execute("DELETE FROM auth_session WHERE token_hash = %s", (token_hash,))


def record_failed_signin(email):
    with get_conn() as conn:
        conn.execute("INSERT INTO auth_failed_signin (email) VALUES (lower(%s))", (email,))


def record_signup_attempt(minutes):
    """Counts this sign-up and returns how many were made in the last `minutes`, this one included.
    Written first and counted after, so concurrent requests cannot all slip under the limit."""
    with get_conn() as conn:
        conn.execute("INSERT INTO auth_signup_attempt DEFAULT VALUES")
        return conn.execute("SELECT COUNT(*) AS n FROM auth_signup_attempt "
                            "WHERE attempted_at > NOW() - make_interval(mins => %s)", (minutes,)).fetchone()["n"]


def count_recent_failed_signins(email, minutes):
    with get_conn() as conn:
        return conn.execute(
            "SELECT COUNT(*) AS n FROM auth_failed_signin WHERE email = lower(%s) "
            "AND failed_at > NOW() - make_interval(mins => %s)", (email, minutes)).fetchone()["n"]


def purge_stale_auth_rows(failed_window_minutes, signup_window_minutes):
    """Housekeeping: expired sign-ins, and failed attempts / sign-up attempts older than their windows (they no longer count)."""
    with get_conn() as conn:
        conn.execute("DELETE FROM auth_session WHERE expires_at <= NOW()")
        conn.execute("DELETE FROM auth_failed_signin WHERE failed_at <= NOW() - make_interval(mins => %s)",
                     (failed_window_minutes,))
        conn.execute("DELETE FROM auth_signup_attempt WHERE attempted_at <= NOW() - make_interval(mins => %s)",
                     (signup_window_minutes,))


def clear_failed_signins(email):
    with get_conn() as conn:
        conn.execute("DELETE FROM auth_failed_signin WHERE email = lower(%s)", (email,))
