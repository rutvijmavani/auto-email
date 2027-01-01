"""Seeded wordings (design 4, settled 2026-12-08): a few common wordings are linked to the profile
facts they ask for, so "Email" or "Full name" fills from the saved answer instead of getting an empty
root of its own. The list is in the environment as "root=wording|wording,root=wording|wording".
"""
import os
import re

SPEC = os.environ.get(
    "AUTOFILL_SEED_WORDINGS",
    "email=Email|Email address|E-mail|E-mail address,"
    "first_name=First name|Given name,"
    "last_name=Last name|Family name|Surname,"
    "phone=Phone|Phone number|Mobile number,"
    "linkedin=LinkedIn URL|LinkedIn profile,"
    "derived_full_name=Full name|Your name|Name",
)

QUESTION_ROOT = re.compile(r"^q\d+$")


def seeds():
    """[(wording, root)] from the settings."""
    out = []
    for part in SPEC.split(","):
        root, _, wordings = part.partition("=")
        out += [(w.strip(), root.strip()) for w in wordings.split("|") if w.strip() and root.strip()]
    return out


def is_seeded(wording):
    """True when the wording is on the seed list."""
    return wording.lower() in {w.lower() for w, _ in seeds()}


def owners_of(root):
    """The wordings (lower case) seeded to this root."""
    return {w.lower() for w, r in seeds() if r == root}


def seeded_together(a, b):
    """True when both wordings are on the seed list under one root: that is why they share an answer."""
    roots = {}
    for wording, root in seeds():
        roots.setdefault(wording.lower(), root)
    return bool(roots.get(a.lower())) and roots.get(a.lower()) == roots.get(b.lower())


def apply(learned, answered, has_value):
    """Link each seeded wording to its root, in `learned` (rows of wording and root).
    A wording with no row gets one. A wording whose row is an empty question root of its own (the
    model made it before seeding) is moved to the seeded root. Any other row is left as it is.
    answered(root): the root exists. has_value(root): the root holds an answer.
    Returns True when `learned` changed."""
    rows = {r["wording"].lower(): r for r in learned}
    sharing = {}   # how many wordings use each root: a shared root is not moved for one wording alone
    for r in learned:
        sharing[r["root"]] = sharing.get(r["root"], 0) + 1
    changed = False
    for wording, root in seeds():
        if not answered(root):
            continue
        row = rows.get(wording.lower())
        if row is None:
            row = {"wording": wording, "root": root}
            learned.append(row)
            rows[wording.lower()] = row
            changed = True
        elif (row["root"] != root and QUESTION_ROOT.match(row["root"]) and sharing[row["root"]] == 1
              and not has_value(row["root"])):
            row["root"] = root
            changed = True
    return changed
