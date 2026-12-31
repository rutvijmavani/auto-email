"""Cleanup of the training table (autofill_training, design 6). The rows themselves are written by
the storage (autofill_prototype/pg_storage.py); this file only deletes old ones."""
from db.connection import get_conn


def clean_old(keep_days, candidate_stamp):
    """Delete pairs older than keep_days that a live model has already trained on. A pair whose learned
    flag is not set, or is only the candidate's mark (candidate_stamp: the model is not live yet), is never
    deleted, so a rolled-back night's pairs still train later. Returns rows deleted."""
    with get_conn() as conn:
        return conn.execute(
            """DELETE FROM autofill_training
               WHERE created_at < now() - make_interval(days => %s) AND COALESCE(learned, '') NOT IN ('', %s)""",
            (keep_days, candidate_stamp)).rowcount
