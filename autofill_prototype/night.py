"""Learning step. Run it when you are done applying (not while filling a form).

1. Gemma labels the pairs Quora compared (question text only goes to Google, never your answers).
1b. Every pair that waits for you (Quora against Gemma, and the last check's wrong pairs) is emailed in one email.
2. Where Quora and Gemma disagree, you are asked. Such a pair is trained only with your answer.
3. The candidate Quora (the live one the first time, then the candidate of the last run) is trained on
   the new labels and kept in the one candidate slot (model_store.py).
4. The candidate is checked against the LIVE model on the questions you saved: wrong fills, misses and
   score change. It goes live only if it has no wrong fill and no more misses than the live one; if not,
   the live model stays and the next run trains on from the candidate.
   The result is one row in the autofill_check_run table (check_run.py), kept for good.
0. First, wordings the wording monitor suspended (most users changed what they filled) are
   emailed to you and you decide each: same restores the link, different gives it its own answer.
5. You are asked about the pairs the check got wrong. Your answer joins or separates the two
   questions and is trained the next run. Gemma's label is shown beside the pair if there is
   one. Pairs you skipped are asked again at the start of the next run.
Two questions that each have their own profile field are never joined: a "same" for them
(yours or Gemma's) is warned about and trained as "different".
Restart server.py afterwards to use a new model.

Run:  <venv python> autofill_prototype/night.py
"""
import json
import os
import re
import time
import urllib.error
import urllib.request

import numpy as np
import torch

import check_run
import link_groups
import matching
import mismatch_report
import model_store
import monitor
import monitor_report
import notify
import seed_wordings
import tables

GEMMA_MODEL = os.environ.get("AUTOFILL_GEMMA", "gemma-4-26b-a4b-it")
GEMMA_PAUSE = float(os.environ.get("AUTOFILL_GEMMA_PAUSE", "3"))
ENV_FILE = os.environ.get("AUTOFILL_ENV_FILE", os.path.join(tables.HERE, "..", ".env"))
LR = float(os.environ.get("AUTOFILL_LR", "5e-6"))
EPOCHS = int(os.environ.get("AUTOFILL_EPOCHS", "2"))
BATCH = int(os.environ.get("AUTOFILL_BATCH", "8"))
CHECK_K = int(os.environ.get("AUTOFILL_CHECK_K", "3"))
FAILED = os.path.join(tables.DATA, "check_failed.csv")
FAILED_COLS = ["should_be", "a", "b", "current", "new", "gemma", "graph", "admin"]

PROMPT = """You compare questions from job application forms.

New question: "%s"

Saved questions:
%s

For each saved question decide whether one stored answer can serve both:
- "same": for every applicant, the correct answer to the two questions is always identical.
- "opposite": both are yes/no questions and the correct answers are always the reverse of each other.
- "different": anything else, including a different company relationship (worked, applied,
  interviewed), current versus ever, a different country, place or skill, an extra condition,
  or any doubt. A wrong "same" is much worse than "different".
"This company" means the company being applied to.

Reply with only a JSON list with one entry per saved question, in order, e.g. ["same", "different"]."""


def api_key():
    with open(ENV_FILE, encoding="utf-8") as f:
        env = dict(line.strip().split("=", 1) for line in f if "=" in line and not line.startswith("#"))
    for name in ("GEMINI_API_KEY_USER_1", "GOOGLE_API_KEY", "GEMINI_API_KEY"):
        if env.get(name):
            return env[name].strip().strip("\"'")
    raise SystemExit("no Gemini key in %s" % ENV_FILE)


def gemma(key, new, saved):
    listing = "\n".join('%d. "%s"' % (i, s) for i, s in enumerate(saved, 1))
    body = {"contents": [{"parts": [{"text": PROMPT % (new, listing)}]}], "generationConfig": {"temperature": 0}}
    request = urllib.request.Request(
        "https://generativelanguage.googleapis.com/v1beta/models/%s:generateContent" % GEMMA_MODEL,
        json.dumps(body).encode(), {"Content-Type": "application/json", "x-goog-api-key": key})
    with urllib.request.urlopen(request, timeout=90) as response:
        parts = json.load(response)["candidates"][0]["content"]["parts"]
    text = "".join(p.get("text", "") for p in parts if not p.get("thought"))
    for found in reversed(re.findall(r"\[[^\[\]]*\]", text)):
        try:
            reply = json.loads(found)
        except ValueError:
            continue
        if len(reply) == len(saved) and all(v in ("same", "opposite", "different") for v in reply):
            return reply
    return None


def label(rows):
    todo = {}
    for r in rows:
        if not r["gemma"] and not r.get("admin"):
            todo.setdefault(r["new"], []).append(r)
    if not todo:
        return
    key = api_key()
    print("Gemma: %d questions to label" % len(todo))
    for i, (new, group) in enumerate(todo.items(), 1):
        try:
            reply = gemma(key, new, [r["saved"] for r in group])
        except urllib.error.HTTPError as e:
            if e.code == 429:
                print("Gemma quota reached; the rest will be labelled next time")
                return
            print("  Gemma error %d, skipped one" % e.code)
            continue
        except (OSError, KeyError, IndexError, ValueError) as e:
            print("  Gemma failed (%s), skipped one" % type(e).__name__)
            continue
        if reply:
            for r, verdict in zip(group, reply):
                r["gemma"] = verdict
            tables.save_pair_columns(group, "gemma")
        print("  %d / %d" % (i, len(todo)), flush=True)
        time.sleep(GEMMA_PAUSE)


def quora_verdict(row):
    """What Quora decided when it judged the pair."""
    if row.get("quora"):
        return row["quora"]
    scores = (row["score_new_first"], row["score_saved_first"])
    return "same" if all(x and float(x) >= matching.THRESHOLD for x in scores) else "different"


def mismatch(row):
    return (quora_verdict(row) == "same") != (row["gemma"] == "same")


def pair_rows(rows, a, b):
    """The training-table rows of two questions, in either order."""
    wanted = {a.lower(), b.lower()}
    return [r for r in rows if {r["new"].lower(), r["saved"].lower()} == wanted]


def first_of(rows, column):
    return next((r[column] for r in rows if r.get(column)), "")


def graph_relation(store, a, b, found):
    root = store.root_of.get(a.lower())
    if not root or root != store.root_of.get(b.lower()):
        return "different roots"
    if link_groups.link_between(a, b, store.storage.read_links()):
        return "same root, direct link"
    if seed_wordings.seeded_together(a, b):
        return "same root, through the seed list (a Different needs a manual fix)"
    return "same root, no direct link"


def ask(question="One answer fits both?"):
    """s, d, q (stop the whole run), or "" to skip. "eof" when nobody can answer (no keyboard): the questions are
    left for a run you attend, and the training goes on."""
    answer = None
    while answer not in ("s", "d", "q", ""):
        try:
            answer = input("  %s s = yes, d = no, Enter = skip, q = stop: " % question).strip().lower()
        except EOFError:
            return "eof"
    return answer


def review_suspended():
    """Returns True when you typed q: the run stops. 4.3: wordings the monitor stopped because most users changed what they filled. The table is
    emailed, then you decide each one: same = the link is restored, different = its own answer."""
    store = tables.Store()
    found = monitor_report.entries(store)
    if not found:
        return False
    body = monitor_report.text(found)
    print("\n%d wordings are suspended: most users changed what they filled.\n\n%s" % (len(found), body))
    notify.send("Autofill: %d suspended wording(s)" % len(found), body)
    for e in found:
        print('\n"%s"' % e["wording"])
        answer = ask("Is its link to the answer right?")
        if answer in ("q", "eof"):
            return answer == "q"
        if not answer:
            continue
        verdict = "same" if answer == "s" else "different"
        store.load()   # you may have taken minutes to answer: the server has saved and filled meanwhile
        print("  " + monitor.decide(store, e["wording"], verdict))   # a "different" also trains the pairs as not same
    return False


def settle(store, a, b, verdict):
    """"same" can't join two profile fields: you are warned, and the pair counts as "different"."""
    ra, rb = store.root_of.get(a.lower()), store.root_of.get(b.lower())
    if verdict != "same" or ra == rb or ra not in store.fields or rb not in store.fields:
        return verdict
    print('\n  WARNING: "%s" and "%s" have separate answers (%s, %s), so they are not joined.\n'
          '  The pair is trained as "different".' % (a, b, ra, rb))
    return "different"


def fix_old_marks():
    """Pairs you marked "same" earlier although each question has its own profile field."""
    store, rows = tables.Store(), tables.read_pairs()
    changed = [r for r in rows if r.get("admin") == "same" and settle(store, r["new"], r["saved"], "same") != "same"]
    for r in changed:
        r["admin"], r["learned"] = "different", ""
    if changed:
        tables.save_pair_columns(changed, "admin", "learned")   # only these two columns, in one write under the
        # lock: a pair the server adds meanwhile is not lost


def judged_same(row, apart):
    """The one rule for "this pair is joined": you said same, or Quora said same and Gemma does not
    disagree. A pair you answered "different" (its key is in `apart`) is never joined."""
    if pair_key(row["new"], row["saved"]) in apart:
        return False
    return row.get("admin") == "same" or (quora_verdict(row) == "same" and row.get("gemma") in ("", None, "same"))


def join_judged_same():
    """Quora said "same" means one shared answer. Matching does it now, so this catches the pairs
    judged before that: it joins them. A pair you answered "different" (in either order), a pair Gemma
    disagrees on that still waits for you, and a suspended wording are left alone. Two different saved
    answers merge as they do when filling: the shared answer goes blank and you answer once."""
    store, rows = tables.Store(), tables.read_pairs()
    apart = tables.rejected_pairs(rows)
    joined = 0
    blanked = set()   # wordings whose shared answer was left blank: a later join keeps it blank
    for r in rows:
        if not judged_same(r, apart) or {r["new"].lower(), r["saved"].lower()} & store.suspended:
            continue
        if not store.can_join(r["new"], r["saved"], apart):   # a "different" anywhere between the two groups
            continue
        note = store.join(r["new"], r["saved"])   # the same merge rule as when filling (design 3)
        if note.startswith("joined"):
            joined += 1
            store.stay_blank([r["new"], r["saved"]], blanked, "differ" in note)
            if "differ" in note:
                print('  "%s" and "%s": %s' % (r["new"][:60], r["saved"][:60], note))
    if joined:
        print("%d judged-same pairs were joined" % joined)


def blocked_by_earlier_answer(store, a, b):
    """True (and said) when joining a and b would break a "different" you answered for another pair of their
    two groups. The pair's own earlier answer does not block: the new one replaces it."""
    apart = tables.rejected_pairs(tables.read_pairs()) - {pair_key(a, b)}
    if store.can_join(a, b, apart):
        return False
    print('\n  Not joined: you answered "different" for another pair of these two groups. Change that answer first.')
    return True


def decide(store, a, b, verdict):
    """Applies your answer to the saved questions."""
    store.load()
    if verdict == "same":
        return store.join(a, b)
    return store.split(a, b)


def wrong_in_check(row):
    """The new model of that check disagreed with the saved questions."""
    return (float(row["new"]) >= matching.THRESHOLD) != (row["should_be"] == "same")


def model_verdict(f):
    """What the new model of that check said about the pair."""
    return "same" if float(f["new"]) >= matching.THRESHOLD else "different"


def failed_waiting(failed, rows):
    """The pairs the last check got wrong that you have not answered yet."""
    return [f for f in failed if wrong_in_check(f) and not f.get("admin")
            and not first_of(pair_rows(rows, f["a"], f["b"]), "admin")]


pair_key = tables.pair_key


def inherit_answers(rows):
    """A pair is one question to you, in either order: a row without your answer takes the answer the other
    order has, and is trained again with it (a new row would otherwise be trained on its own Gemma label)."""
    decided = {}
    for r in rows:
        if r.get("admin"):
            decided.setdefault(pair_key(r["new"], r["saved"]), r["admin"])
    changed = [r for r in rows if not r.get("admin") and pair_key(r["new"], r["saved"]) in decided]
    for r in changed:
        r["admin"], r["learned"] = decided[pair_key(r["new"], r["saved"])], ""
    if changed:
        tables.save_pair_columns(changed, "admin", "learned")


def mismatch_waiting(rows):
    """The pairs Quora and Gemma disagree on that you have not answered yet. A pair is one question
    to you, not two: an answer in either order settles it, and it is asked once."""
    answered = {pair_key(r["new"], r["saved"]) for r in rows if r.get("admin")}
    waiting = []
    for r in rows:
        key = pair_key(r["new"], r["saved"])
        if key in answered or not (r["gemma"] and not r["learned"] and mismatch(r)):
            continue
        answered.add(key)
        waiting.append(r)
    return waiting


def email_waiting(rows):
    """One email with every pair that waits for you (design 6, "The admin email"); also printed."""
    mismatches, failed = mismatch_waiting(rows), failed_waiting(tables.read(FAILED), rows)
    if not mismatches and not failed:
        return
    body = mismatch_report.text([dict(r, quora_says=quora_verdict(r)) for r in mismatches],
                                [dict(f, model_says=model_verdict(f)) for f in failed])
    print("\n%s" % body)
    notify.send("Autofill: %d pair(s) wait for your answer" % (len(mismatches) + len(failed)), body)


def failed_keys(rows):
    """The pairs the last check got wrong that still wait for you, as pair keys."""
    return {pair_key(f["a"], f["b"]) for f in failed_waiting(tables.read(FAILED), rows)}


def email_new_failed(rows, emailed):
    """After the check of this run: the wrong pairs it found, which the first email could not list (`emailed`:
    the keys that email had)."""
    failed = [f for f in failed_waiting(tables.read(FAILED), rows) if pair_key(f["a"], f["b"]) not in emailed]
    if not failed:
        return
    body = mismatch_report.text([], [dict(f, model_says=model_verdict(f)) for f in failed])
    print("\n%s" % body)
    notify.send("Autofill: %d new wrong pair(s) wait for your answer" % len(failed), body)


def review_failed():
    """Ask about the pairs the last check got wrong. Returns True when you typed q: the run stops."""
    failed = tables.read(FAILED)
    rows = tables.read_pairs()
    waiting = failed_waiting(failed, rows)
    if not waiting:
        return False
    print("\n%d pairs the last check got wrong. Your answer is the one trained." % len(waiting))
    store = tables.Store()
    for i, f in enumerate(waiting, 1):
        a, b = f["a"], f["b"]
        found = pair_rows(tables.read_pairs(), a, b)
        store.load()
        model = model_verdict(f)
        print("\n[%d / %d]\n  A: %s\n  B: %s" % (i, len(waiting), a, b))
        print("  Model: %s    Now: %s    Gemma: %s"
              % (model, graph_relation(store, a, b, found), first_of(found, "gemma") or "no label"))
        answer = ask()
        if answer in ("q", "eof"):
            return answer == "q"
        if not answer:
            continue
        store.load()
        verdict = settle(store, a, b, "same" if answer == "s" else "different")
        if verdict == "same" and blocked_by_earlier_answer(store, a, b):
            continue
        found = pair_rows(tables.read_pairs(), a, b)  # the server may have added pairs while you were reading
        note = decide(store, a, b, verdict)
        if found:
            for r in found:
                r["admin"], r["learned"] = verdict, ""
            tables.save_pair_columns(found, "admin", "learned")
        else:
            tables.add_pairs([{"new": a, "saved": b, "quora": model, "model": "check",
                               "admin": verdict, "learned": ""}])
        f["admin"] = verdict
        tables.write(FAILED, FAILED_COLS,failed)
        if note:
            print("  " + note)
    return False


def review(rows):
    """Ask about every pair Quora and Gemma disagree on that you have not answered yet.
    Returns True when you typed q: the run stops."""
    waiting = mismatch_waiting(rows)
    if not waiting:
        return False
    print("\n%d pairs where Quora and Gemma disagree. Your answer is the one trained." % len(waiting))
    store = tables.Store()
    for i, r in enumerate(waiting, 1):
        print("\n[%d / %d]\n  A: %s\n  B: %s" % (i, len(waiting), r["new"], r["saved"]))
        print("  Quora: %s    Gemma: %s" % (quora_verdict(r), r["gemma"]))
        answer = ask()
        if answer in ("q", "eof"):
            return answer == "q"
        if not answer:
            continue
        store.load()
        verdict = settle(store, r["new"], r["saved"], "same" if answer == "s" else "different")
        if verdict == "same" and blocked_by_earlier_answer(store, r["new"], r["saved"]):
            continue
        found = pair_rows(rows, r["new"], r["saved"])   # both orders carry the one answer
        note = decide(store, r["new"], r["saved"], verdict)
        for f in found:
            f["admin"] = verdict
        tables.save_pair_columns(found, "admin")
        if note:
            print("  " + note)
    return False


def check_pairs(m):
    """(wording, wording, should be same): farthest pair inside an answer, nearest pairs across answers."""
    texts = [t for t in m.store.texts.values() if t.lower() not in m.store.suspended]   # no link to check
    root = [m.store.root_of[t.lower()] for t in texts]
    e = m.embed(texts)
    sims = e @ e.T
    pairs = {}
    for r in set(root):
        mine = [i for i, x in enumerate(root) if x == r]
        if len(mine) > 1:
            pairs[min(((a, b) for a in mine for b in mine if a < b), key=lambda p: sims[p])] = True
    for a in range(len(texts)):
        others = [b for b in range(len(texts)) if root[b] != root[a]]
        for b in sorted(others, key=lambda b: -sims[a, b])[:CHECK_K]:
            pairs.setdefault((min(a, b), max(a, b)), False)
    index = {t.lower(): i for i, t in enumerate(texts)}
    for r in tables.read_pairs():  # a pair you decided is tested every time
        a, b = index.get(r["new"].lower()), index.get(r["saved"].lower())
        if r.get("admin") and a is not None and b is not None and a != b:
            pairs.setdefault((min(a, b), max(a, b)), root[a] == root[b])
    for f in tables.read(FAILED):   # a wrong pair you have not answered stays in every check until you do
        a, b = index.get(f["a"].lower()), index.get(f["b"].lower())
        if not f.get("admin") and a is not None and b is not None and a != b:
            pairs.setdefault((min(a, b), max(a, b)), root[a] == root[b])
    return [(texts[a], texts[b], same) for (a, b), same in pairs.items()]


def judge(m, pairs):
    """The score of each pair: the lower of the two orders, which is what decides."""
    one = m.quora.predict([(a, b) for a, b, _ in pairs], batch_size=BATCH, show_progress_bar=False)
    two = m.quora.predict([(b, a) for a, b, _ in pairs], batch_size=BATCH, show_progress_bar=False)
    return np.minimum(one, two).astype(float)


def show_failed(before, after, pairs):
    """Prints every pair the current or the new model gets wrong, and saves the list."""
    rows = []
    previous = tables.read(FAILED)
    table = tables.read_pairs()
    store = tables.Store()
    for title, wanted in (("WRONG FILLS (should be different)", False), ("MISSES (should be same)", True)):
        failed = [(a, b, old, new) for (a, b, same), old, new in zip(pairs, before, after)
                  if same == wanted and any((s >= matching.THRESHOLD) != same for s in (old, new))]
        if not failed:
            continue
        print("\n%s    same from %.2f" % (title, matching.THRESHOLD))
        for i, (a, b, old, new) in enumerate(failed, 1):
            who = [n for n, s in (("current", old), ("new", new)) if (s >= matching.THRESHOLD) != wanted]
            print("\n[%d] %.2f -> %.2f   wrong in: %s\n  A: %s\n  B: %s" % (i, old, new, ", ".join(who), a, b))
            found = pair_rows(table, a, b)
            rows.append({"should_be": "same" if wanted else "different", "a": a, "b": b,
                         "current": repr(float(old)), "new": repr(float(new)), "gemma": first_of(found, "gemma"),
                         "graph": graph_relation(store, a, b, found), "admin": first_of(found, "admin")})
    checked = {pair_key(a, b) for a, b, _ in pairs}   # a wrong pair nobody answered and this check did not test is kept
    rows += [f for f in previous if not f.get("admin") and wrong_in_check(f) and pair_key(f["a"], f["b"]) not in checked]
    tables.write(FAILED, FAILED_COLS, rows)


def report(before, after, pairs, old_model):
    """Prints old against new. Returns (may the new model be used, why, record): record(went_live, why, new_model) writes the
    check run row (11.5) once the result is final, so the row never says "went live" for a model that did not."""
    show_failed(before, after, pairs)
    try:
        old, new = (check_run.errors(s, pairs, matching.THRESHOLD) for s in (before, after))
    except ValueError as e:   # a score that is not a number: the new model is not used and nothing is recorded
        print("\n  %s: the new model is not used." % e)
        return False, str(e), lambda went_live, reason, new_model: None
    print("\ncheck on %d pairs             old -> new" % len(pairs))
    print("  wrong fills                 %3d -> %d" % (old[0], new[0]))
    print("  misses                      %3d -> %d" % (old[1], new[1]))
    change = {}
    for name, wanted in (("different", False), ("same", True)):
        change[wanted], count = check_run.mean_change(after, before, pairs, wanted)
        if count:
            print("  mean score change, %-9s %+.3f  (%d pairs)" % (name, change[wanted], count))
    if change[False] > 0:
        print('  WARNING: scores of "different" pairs went up, so Quora got looser.')
    used, why = check_run.decide(old, new)
    table, store = tables.read_pairs(), tables.Store()

    def details(a, b):
        found = pair_rows(table, a, b)
        return graph_relation(store, a, b, found), first_of(found, "gemma")

    def record(went_live, reason, new_model):
        try:
            run, left_out = check_run.save(
                check_run.make_row(old_model, new_model, pairs, old, new, change[True],
                                   change[False], went_live, reason),
                check_run.result_rows(pairs, before, after, matching.THRESHOLD, details))
        except Exception as e:   # the PC has no database driver or no real database until the move (design 11.5)
            print("  WARNING: the check run was NOT recorded (%s: %s). The decision stands: %s."
                  % (type(e).__name__, e, "went live" if went_live else "rolled back"))
            return
        print("  check run %d saved in the database: %s" % (run, "went live" if went_live else "rolled back"))
        if left_out:
            print("  %d pair(s) not kept: a question in them is not in autofill_wording yet" % left_out)

    return used, why, record


def still_wrong(scores, pairs):
    """The rows of the pairs you decided that the model with these scores still gets wrong, with their mark cleared
    so they are trained again."""
    rows = tables.read_pairs()
    failed = [r for (a, b, _), score in zip(pairs, scores) for r in pair_rows(rows, a, b)
              if r.get("admin") and (score >= matching.THRESHOLD) != (r["admin"] == "same")]
    for r in failed:
        r["learned"] = ""
    return failed


def train_again(scores, pairs):
    """A pair you decided that the new model still gets wrong stays in the training table."""
    tables.save_pair_columns(still_wrong(scores, pairs), "learned")


def go_live(used, why, run, record):
    """Promotes the candidate `run` saved when its check passed (used) and records the result.
    Returns (used, why) as they stand afterwards."""
    stamp = model_store.promote(run) if used else None   # the candidate goes live; its pairs get the model's stamp
    if used and stamp is None:
        print("another run saved over this run's candidate, so nothing was promoted; the next run decides")
        used, why = False, "the candidate was replaced before it could go live"
    record(used, why, stamp or time.strftime("candidate %Y-%m-%d %H:%M"))
    return used, why


def resume_passed_candidate(emailed):
    """Nothing is left to train. A candidate whose check passed but was never promoted (the run was stopped
    between marking its pairs and promoting it) is checked again against the live model on today's questions
    (your answers may have changed since) and goes live only if it passes now."""
    if not (model_store.has(model_store.CANDIDATE) and model_store.passed(model_store.CANDIDATE)):
        print("nothing new to learn")
        return
    m = matching.Matcher()
    pairs = check_pairs(m)
    before = judge(m, pairs)
    m.quora = matching.load_quora(model_store.CANDIDATE)
    after = judge(m, pairs)
    print("a candidate that passed its check was never promoted (the earlier run stopped): checking it again")
    used, why, record = report(before, after, pairs, m.version)
    train_again(after, pairs)   # before promotion: a stop after it still has the marks of missed pairs cleared
    used, why = go_live(used, why, model_store.stamp_of_run(model_store.CANDIDATE), record)
    email_new_failed(tables.read_pairs(), emailed)   # as after a trained run: this check found wrong pairs too
    review_failed()
    if used:
        print("it is live now. Restart server.py to use it.")
    else:
        model_store.clear_passed()   # it is not resumed again; the next run trains on from it
        print("NOT used: %s. Your current model stays live." % why)


def main():
    with model_store.exclusive():   # the whole run, so no other run or reset changes the models meanwhile
        run_night()


def run_night():
    model_store.heal()   # a deleted model's pairs are learned again
    fix_old_marks()
    join_judged_same()
    if review_suspended():   # q: the run stops here, nothing is trained
        return
    rows = tables.read_pairs()
    for r in rows:
        r.setdefault("admin", "")
    label(rows)
    email_waiting(rows)   # before you are asked anything, so the email lists everything that waits
    emailed = failed_keys(rows)
    if review_failed():
        return
    rows = tables.read_pairs()   # review_failed saved your answers
    for r in rows:
        r.setdefault("admin", "")
    if review(rows):
        return
    inherit_answers(rows)   # review() and review_failed() set both orders they found; a row added since gets it too
    new = [r for r in rows if (r["gemma"] or r["admin"]) and not r["learned"]]
    todo = [r for r in new if r.get("admin") or not mismatch(r)]
    if len(new) > len(todo):
        print("%d pairs wait for your answer and are not trained" % (len(new) - len(todo)))
    if not todo:
        resume_passed_candidate(emailed)
        return
    store = tables.Store()  # Gemma's "same" on two profile fields is "different" too
    target = [1.0 if settle(store, r["new"], r["saved"], r.get("admin") or r["gemma"]) == "same" else 0.0
              for r in todo]
    m = matching.Matcher()
    pairs = check_pairs(m)
    before = judge(m, pairs)   # the live model: the candidate is always judged against it
    if model_store.has(model_store.CANDIDATE):   # training goes on from the candidate, so no work is lost
        m.quora = matching.load_quora(model_store.CANDIDATE)
        print("continuing from the candidate model")

    examples = [(r["new"], r["saved"], t) for r, t in zip(todo, target)]
    examples += [(b, a, t) for a, b, t in examples]
    torch.manual_seed(0)
    rng = np.random.default_rng(0)
    q = m.quora
    opt = torch.optim.AdamW(q.model.parameters(), lr=LR)
    print("training on %d pairs (%d same)" % (len(todo), sum(t == 1.0 for t in target)))
    for epoch in range(EPOCHS):
        order = rng.permutation(len(examples))
        for i in range(0, len(examples), BATCH):
            part = [examples[j] for j in order[i:i + BATCH]]
            batch = q.tokenizer([a for a, _, _ in part], [b for _, b, _ in part], padding=True, truncation=True,
                                return_tensors="pt")
            torch.nn.functional.binary_cross_entropy_with_logits(
                q.model(**batch).logits[:, 0], torch.tensor([t for _, _, t in part])).backward()
            opt.step()
            opt.zero_grad()
        print("  pass %d done" % (epoch + 1), flush=True)

    after = judge(m, pairs)
    if not np.isfinite(after).all():   # the weights diverged: nothing is saved, so the last good candidate stays
        print("training made the model give scores that are not numbers: the candidate is NOT saved and these "
              "pairs stay unlearned. Lower AUTOFILL_LR and run again.")
        return
    used, why, record = report(before, after, pairs, m.version)
    run = model_store.save_candidate(q)   # pass or fail: the trained work is kept in the one candidate slot
    if used:
        model_store.mark_passed(run)   # before the pairs are marked: a stop before promote() is resumed next run
    for r in todo:
        r["learned"] = model_store.CANDIDATE_STAMP
    # the marks and the cleared marks of the pairs still wrong are one write, after the others: a stop cannot
    # leave a wrong pair marked as learned (and before promotion, so a stop after it still has them cleared)
    tables.save_pair_columns(todo + still_wrong(after, pairs), "learned")
    used, why = go_live(used, why, run, record)
    email_new_failed(tables.read_pairs(), emailed)   # the wrong pairs of this check, before you are asked about them
    review_failed()  # your answers here are trained the next run
    if used:
        print("saved. Restart server.py to use the new model. To undo: reset_training.py previous")
    else:
        print("NOT used (it has a wrong fill, or more misses than before). Your current model stays live; "
              "the trained candidate is kept and the next run trains on from it.")


if __name__ == "__main__":
    main()
