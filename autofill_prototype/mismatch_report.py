"""What the admin is emailed each night about pairs that wait for an answer (design 6, "The admin email").

Two lists, in one email, before the admin is asked anything:
  - Quora and Gemma disagree about a pair (before training, 5.1)
  - the newly trained model and the saved questions disagree about a pair (after training)
Used by night.py, which prints it, emails it and then asks.
"""


def text(mismatches, failed):
    """mismatches: pair-table rows. failed: check-result rows with the graph relation and Gemma's label."""
    lines = []
    if mismatches:
        lines.append("Quora and Gemma disagree (%d):" % len(mismatches))
        for r in mismatches:
            lines += ['  A: %s' % r["new"], '  B: %s' % r["saved"],
                      "  Quora: %s    Gemma: %s" % (r["quora_says"], r["gemma"]), ""]
    if failed:
        lines.append("The last check got these wrong (%d):" % len(failed))
        for f in failed:
            lines += ['  A: %s' % f["a"], '  B: %s' % f["b"],
                      "  Should be: %s    Model said: %s    Now: %s    Gemma: %s"
                      % (f["should_be"], f["model_says"], f["graph"] or "?", f.get("gemma") or "no label"), ""]
    return "\n".join(lines)
