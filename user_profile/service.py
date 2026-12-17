"""The profile page's rules: read and save one user's answers, and keep their resume.

Saving changes only the keys the page shows. Every other saved answer (the q.. ones the autofill learned)
stays as it is unless the page passes a new value for it.
"""
from autofill_prototype.pg_storage import PostgresStorage
from config import AUTOFILL_RESUME_MAX_MB, AUTOFILL_RESUME_TYPES
from db import autofill_resume
from db.connection import get_conn


class ProfileError(Exception):
    """Something the user can fix; the message is shown to them."""


def read(user_id):
    return PostgresStorage(user_id).read_profile()


def save(user_id, changes):
    """Merge {key: value} into the saved profile. Returns True if anything changed."""
    storage = PostgresStorage(user_id)
    profile = storage.read_profile()
    merged = {**profile, **changes}
    if merged == profile:
        return False
    storage.write_profile(merged)
    return True


def question_texts(roots):
    """{root_id: one question wording} for the saved answers named q7, q9 ... so the page can show the question."""
    if not roots:
        return {}
    with get_conn() as conn:
        rows = conn.execute("SELECT root_id, min(text) AS text FROM autofill_wording WHERE root_id = ANY(%s) "
                            "GROUP BY root_id", (list(roots),)).fetchall()
    return {r["root_id"]: r["text"] for r in rows}


def is_question_key(key):
    return len(key) > 1 and key[0] == "q" and key[1:].isdigit()


def save_resume(user_id, filename, content_type, data):
    allowed = [t.strip().lower() for t in AUTOFILL_RESUME_TYPES.split(",") if t.strip()]
    extension = filename.rsplit(".", 1)[-1].lower() if "." in filename else ""
    if extension not in allowed:
        raise ProfileError("Upload a %s file." % " / ".join(allowed))
    if not data:
        raise ProfileError("That file is empty.")
    if len(data) > AUTOFILL_RESUME_MAX_MB * 1024 * 1024:
        raise ProfileError("The file is bigger than %d MB." % AUTOFILL_RESUME_MAX_MB)
    autofill_resume.save(user_id, filename, content_type or "application/octet-stream", data)


resume_info = autofill_resume.info
read_resume = autofill_resume.read
