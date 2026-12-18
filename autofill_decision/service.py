"""The decision log's rules (docs/autofill-question-matching-design.md, section 14.4).

When the Submit popup adds a job, the extension also sends what it guessed for the company and the
title, who decided, and every candidate. This turns that into the rows of the two tables. The message
comes from a browser, so every part is checked and cut to size; a bad part never fails the application.
Any difference at all between the guess and what the user left in the popup counts as "changed".
"""
from config import AUTOFILL_DECISION_MAX_CANDIDATES, AUTOFILL_DECISION_NAME_MAX
from db import autofill_decision
from logger import get_logger

logger = get_logger(__name__)

COMPANY_DECIDED_BY = ("rules", "model", "model_top", "none")
NOTHING_GUESSED = "none"


def _storable(value):
    """The text as sent when the database can hold it, else "". A NUL or a lone surrogate (both valid in
    JSON) would fail the whole decision transaction; the part is dropped instead."""
    if not isinstance(value, str) or "\x00" in value:
        return ""
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        return ""
    return value


def _text(value, limit=AUTOFILL_DECISION_NAME_MAX):
    return _storable(value).strip()[:limit]


INTEGER_MAX = 2_147_483_647   # the largest value the database's integer column holds


def _count(value):
    return value if isinstance(value, int) and not isinstance(value, bool) and 0 <= value <= INTEGER_MAX else None


def _differs(guess, final):
    """True when the user changed the guess. Compared whole: only the stored copy is cut to size."""
    return (guess.strip() if isinstance(guess, str) else "") != final


def _whole_text(value):
    """The text as sent, trimmed but not cut: names are compared whole, only the stored copy is cut."""
    return _storable(value).strip()


def _candidates(raw, field, guess):
    """`guess` is the guess as sent (not cut), so two long names that differ only past the limit stay apart."""
    guess = _whole_text(guess)
    rows = []
    for item in (raw if isinstance(raw, list) else [])[:AUTOFILL_DECISION_MAX_CANDIDATES]:
        whole = _whole_text(item.get("name")) if isinstance(item, dict) else ""
        if whole:
            rows.append({"field": field, "name": whole[:AUTOFILL_DECISION_NAME_MAX],
                         "from_rule": _text(item.get("from_rule")) or None,
                         "rule_count": _count(item.get("rule_count")), "model_count": _count(item.get("model_count")),
                         "was_picked": bool(guess) and whole == guess})
    return rows


def build_rows(application_id, raw, company_final, title_final):
    """(decision row, candidate rows) for one application, or None when the message is no decision."""
    if not isinstance(raw, dict):
        return None
    company = raw.get("company") if isinstance(raw.get("company"), dict) else {}
    title = raw.get("title") if isinstance(raw.get("title"), dict) else {}
    company_guess, title_guess = _text(company.get("guess")), _text(title.get("guess"))
    decided_by = company.get("decided_by")
    decision = {
        "application_id": application_id,
        "company_guess": company_guess,
        "company_final": company_final,
        "company_changed": _differs(company.get("guess"), company_final),
        "company_decided_by": decided_by if decided_by in COMPANY_DECIDED_BY else NOTHING_GUESSED,
        "title_guess": title_guess,
        "title_final": title_final,
        "title_changed": _differs(title.get("guess"), title_final),
        "title_source": _text(title.get("source")) or NOTHING_GUESSED,
        "model_version": _text(company.get("model_version")) or None,
    }
    candidates = _candidates(company.get("candidates"), "company", company.get("guess")) \
        + _candidates(title.get("candidates"), "title", title.get("guess"))
    return decision, [{**row, "application_id": application_id} for row in candidates]


def record(application_id, raw, company_final, title_final):
    """Write the decision log for a just-added application. Never raises: the application is already
    saved, and a log that cannot be written must not make the user think it was not."""
    try:
        rows = build_rows(application_id, raw, company_final, title_final or "")
        written = autofill_decision.save(*rows) if rows else False
        if written:
            logger.info("decision log written for application id=%s (company changed=%s, title changed=%s)",
                        application_id, rows[0]["company_changed"], rows[0]["title_changed"])
        return written
    except Exception:
        logger.error("decision log not written for application id=%s", application_id, exc_info=True)
        return False
