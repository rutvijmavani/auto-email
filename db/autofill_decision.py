"""Data access for the decision log (autofill_decision, autofill_decision_candidate). No rules here
(see autofill_decision/service.py): the rows come in already checked."""
from db.connection import get_conn


def save(decision_row, candidate_rows):
    """Write one application's decision row and its candidate rows in one transaction.
    Returns False, writing nothing, when the application already has a decision row."""
    with get_conn() as conn:
        written = conn.execute(
            """INSERT INTO autofill_decision (application_id, company_guess, company_final, company_changed,
                   company_decided_by, title_guess, title_final, title_changed, title_source, model_version)
               VALUES (%(application_id)s, %(company_guess)s, %(company_final)s, %(company_changed)s,
                   %(company_decided_by)s, %(title_guess)s, %(title_final)s, %(title_changed)s,
                   %(title_source)s, %(model_version)s)
               ON CONFLICT (application_id) DO NOTHING""", decision_row).rowcount
        if not written:
            return False
        for row in candidate_rows:
            conn.execute(
                """INSERT INTO autofill_decision_candidate (application_id, field, name, from_rule,
                       rule_count, model_count, was_picked)
                   VALUES (%(application_id)s, %(field)s, %(name)s, %(from_rule)s,
                       %(rule_count)s, %(model_count)s, %(was_picked)s)""", row)
    return True
