"""Data access for the application log (autofill_fill_log). No rules here
(see autofill_fill_log/service.py): the rows come in already checked."""
from db.connection import get_conn


def save_many(user_id, rows):
    """Write the rows of one user. A (user, fill_id) already stored is skipped, so a repeated send does
    not count twice. Returns how many rows were new."""
    new = 0
    with get_conn() as conn:
        for row in rows:
            new += conn.execute(
                """INSERT INTO autofill_fill_log (user_id, fill_id, created_at, fill_ms, server_ms,
                       total_questions, required_questions, filled, filled_required, changed, left_blank)
                   VALUES (%(user_id)s, %(fill_id)s, to_timestamp(%(created_ms)s / 1000.0), %(fill_ms)s,
                       %(server_ms)s, %(total_questions)s, %(required_questions)s, %(filled)s,
                       %(filled_required)s, %(changed)s, %(left_blank)s)
                   ON CONFLICT (user_id, fill_id) DO NOTHING""", {**row, "user_id": user_id}).rowcount
    return new
