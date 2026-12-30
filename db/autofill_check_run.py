"""Data access for the check run table (autofill_check_run, design 11.5). No rules here: the row comes in
already worked out (see autofill_prototype/check_run.py)."""
from db.connection import get_conn


def save(row):
    """Write one night's check run row; returns its run_id."""
    with get_conn() as conn:
        return conn.execute(
            """INSERT INTO autofill_check_run (old_model, new_model, pairs_tested, wrong_fills_old, wrong_fills_new,
                   misses_old, misses_new, same_score_change, different_score_change, decision, reason)
               VALUES (%(old_model)s, %(new_model)s, %(pairs_tested)s, %(wrong_fills_old)s, %(wrong_fills_new)s,
                   %(misses_old)s, %(misses_new)s, %(same_score_change)s, %(different_score_change)s,
                   %(decision)s, %(reason)s)
               RETURNING run_id""", row).fetchone()["run_id"]


def save_results(run_id, results):
    """Write the per-pair rows (11.6) of one run. A row is {text_1, text_2, graph_relation, old_verdict,
    new_verdict, gemma_label}. A question not stored in autofill_wording cannot be referred to: that pair is
    left out. Returns (rows written, pairs left out)."""
    with get_conn() as conn:
        ids = {r["text"]: r["wording_id"] for r in conn.execute("SELECT text, wording_id FROM autofill_wording")}
        written = 0
        for r in results:
            first, second = ids.get(r["text_1"]), ids.get(r["text_2"])
            if first is None or second is None or first == second:
                continue
            written += conn.execute(
                """INSERT INTO autofill_check_result (run_id, wording_id_1, wording_id_2, graph_relation,
                       old_verdict, new_verdict, gemma_label)
                   VALUES (%s, %s, %s, %s, %s, %s, %s) ON CONFLICT DO NOTHING""",
                (run_id, min(first, second), max(first, second), r["graph_relation"], r["old_verdict"],
                 r["new_verdict"], r["gemma_label"] or None)).rowcount
    return written, len(results) - written


def clean_old(keep_days):
    """Delete the per-pair rows of runs older than keep_days; the run rows stay. Returns rows deleted."""
    with get_conn() as conn:
        return conn.execute(
            """DELETE FROM autofill_check_result WHERE run_id IN
                   (SELECT run_id FROM autofill_check_run WHERE run_date < now() - make_interval(days => %s))""",
            (keep_days,)).rowcount


def results_of(run_id):
    """The per-pair rows of one run, as dicts."""
    with get_conn() as conn:
        return conn.execute("SELECT * FROM autofill_check_result WHERE run_id = %s ORDER BY wording_id_1, wording_id_2",
                            (run_id,)).fetchall()


def get(run_id):
    """One run's row as a dict, or None."""
    with get_conn() as conn:
        return conn.execute("SELECT * FROM autofill_check_run WHERE run_id = %s", (run_id,)).fetchone()
