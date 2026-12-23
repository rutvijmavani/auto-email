"""Data access for autofill_resume: one resume file per user. No rules here (see user_profile/service.py)."""
from db.connection import get_conn


def save(user_id, filename, content_type, data):
    with get_conn() as conn:
        conn.execute(
            """INSERT INTO autofill_resume (user_id, filename, content_type, size_bytes, data)
               VALUES (%s, %s, %s, %s, %s)
               ON CONFLICT (user_id) DO UPDATE SET filename = EXCLUDED.filename,
                   content_type = EXCLUDED.content_type, size_bytes = EXCLUDED.size_bytes,
                   data = EXCLUDED.data, uploaded_at = now()""",
            (user_id, filename, content_type, len(data), data))


def info(user_id):
    """{filename, content_type, size_bytes, uploaded_at} without the file itself, or None."""
    with get_conn() as conn:
        return conn.execute(
            "SELECT filename, content_type, size_bytes, uploaded_at FROM autofill_resume WHERE user_id = %s",
            (user_id,)).fetchone()


def read(user_id):
    """{filename, content_type, size_bytes, uploaded_at, data (bytes)} or None: the facts and the file from one
    read, so they always describe the same resume."""
    with get_conn() as conn:
        row = conn.execute("SELECT filename, content_type, size_bytes, uploaded_at, data FROM autofill_resume "
                           "WHERE user_id = %s", (user_id,)).fetchone()
    return None if row is None else {**row, "data": bytes(row["data"])}
