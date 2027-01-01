"""The check run table (design 6 and 11.5): one row per night that trained a model, kept for good.

night.py does the checking; this file holds the counting rules and the table, so each is written once.
A pair is (wording, wording, should_be_same); a score at or above the threshold means "same".
"""
import sys
import os

import numpy as np

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))


def errors(scores, pairs, threshold):
    """(wrong fills, misses): a "same" for a pair that should differ, and a "different" for one that should be same."""
    # A score that is not a finite number (NaN, infinity) is a broken model, not a result: it must not be
    # counted as "no error" on its way to the promotion decision.
    if not all(np.isfinite(s) for s in scores):
        raise ValueError("the model gave a score that is not a finite number")
    # int(): the scores are NumPy values, and the database driver cannot store a NumPy integer.
    return (int(sum(s >= threshold and not same for s, (_, _, same) in zip(scores, pairs))),
            int(sum(same and s < threshold for s, (_, _, same) in zip(scores, pairs))))


def mean_change(after, before, pairs, wanted):
    """(mean score change, how many pairs) for the pairs that should be same (wanted True) or different."""
    moved = [a - b for a, b, (_, _, same) in zip(after, before, pairs) if same == wanted]
    return (float(np.mean(moved)) if moved else 0.0), len(moved)


def decide(old, new):
    """(may the new model fill, why). Worse than the live one means any wrong fill or more misses."""
    if new[0]:
        return False, "the new model has %d wrong fill(s)" % new[0]
    if new[1] > old[1]:
        return False, "more misses than the current model (%d against %d)" % (new[1], old[1])
    return True, "no wrong fill and no more misses (%d against %d)" % (new[1], old[1])


def make_row(old_model, new_model, pairs, old, new, same_change, different_change, used, reason):
    """The row for autofill_check_run; the database adds run_id and run_date."""
    return {"old_model": old_model, "new_model": new_model if used else "(not used)", "pairs_tested": len(pairs),
            "wrong_fills_old": old[0], "wrong_fills_new": new[0], "misses_old": old[1], "misses_new": new[1],
            "same_score_change": round(same_change, 3), "different_score_change": round(different_change, 3),
            "decision": "went live" if used else "rolled back", "reason": reason}


def result_rows(pairs, before, after, threshold, details):
    """One row per pair tested (11.6). details(a, b) gives (graph relation, Gemma's label or "")."""
    verdict = lambda score: "same" if score >= threshold else "different"
    rows = []
    for (a, b, _), old, new in zip(pairs, before, after):
        relation, label = details(a, b)
        rows.append({"text_1": a, "text_2": b, "graph_relation": relation, "old_verdict": verdict(old),
                     "new_verdict": verdict(new), "gemma_label": label})
    return rows


def save(row, results):
    """Keeps the run row and its per-pair rows in the database; gives back (run number, pairs left out).
    Old per-pair rows are cleaned after the keep time (config.AUTOFILL_CHECK_RESULT_KEEP_DAYS), and so are
    old training pairs a model has learned (config.AUTOFILL_TRAINING_KEEP_DAYS)."""
    import config
    from model_store import CANDIDATE_STAMP
    from db import autofill_check_run, autofill_training
    run = autofill_check_run.save(row)
    _, left_out = autofill_check_run.save_results(run, results)
    autofill_check_run.clean_old(config.AUTOFILL_CHECK_RESULT_KEEP_DAYS)
    autofill_training.clean_old(config.AUTOFILL_TRAINING_KEEP_DAYS, CANDIDATE_STAMP)
    return run, left_out
