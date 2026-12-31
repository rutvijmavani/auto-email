"""The wording monitor (design 4.3, 11.7): the rules only.

It counts, for each user and question wording, how often a prefilled answer was kept and how
often it was changed. When most of the users who saw a wording disagree with it, the wording's
link to its answer is suspended (it stops filling) until the admin decides. The rows themselves
are kept by the storage (tables.py for files, pg_storage.py for Postgres).
"""
import monitor_settings as settings
from pair_key import pair_key


def zero_row(user, wording):
    return {"user": user, "wording": wording, "appearances": 0, "changes": 0,
            "last_from": "", "last_to": "", "last_method": ""}


def add_event(row, event):
    """One prefilled answer on a submitted application. Only a change replaces the last example."""
    row["appearances"] += 1
    if event["changed"]:
        row["changes"] += 1
        row["last_from"], row["last_to"], row["last_method"] = event["from"], event["to"], event["method"]


def events_for(form_wording, writer, changed, was, now, method):
    """A prefilled answer counts for the wording on the form and for the wording that wrote the value it was
    filled with (4.3: either could be the wrong link). Same wording, or no writer on record: one event."""
    event = {"wording": form_wording, "changed": changed, "from": was, "to": now, "method": method}
    return [event] + ([{**event, "wording": writer}] if writer and writer != form_wording else [])


def counted(row):
    return row["appearances"] >= settings.MIN_APPEARANCES


def disagrees(row):
    return counted(row) and row["changes"] / row["appearances"] > settings.CHANGE_LIMIT


def tripped(rows):
    """The rows of one wording, one per user."""
    eligible = [r for r in rows if counted(r)]
    bad = [r for r in eligible if disagrees(r)]
    return len(bad) >= settings.MIN_USERS and len(bad) / len(eligible) > settings.MAJORITY


def by_wording(rows):
    grouped = {}
    for r in rows:
        grouped.setdefault(r["wording"], []).append(r)
    return grouped


def one_per_wording(events):
    """A wording is counted once per application; if any of its boxes was changed, it counts as changed."""
    merged = {}
    for e in events:
        if e["wording"] not in merged or (e["changed"] and not merged[e["wording"]]["changed"]):
            merged[e["wording"]] = e
    return list(merged.values())


def record(store, events):
    """Count the events, then suspend every wording that now trips. Returns the wordings suspended."""
    events = one_per_wording(events)
    if not events:
        return []
    store.storage.count_monitor(events)
    grouped = by_wording(store.storage.read_monitor())
    out = []
    for wording in dict.fromkeys(e["wording"] for e in events):
        if store.can_suspend(wording) and tripped(grouped.get(wording, [])):
            store.suspend(wording)
            out.append(wording)
    return out


def decide(store, wording, verdict):
    """The admin's answer. Same: the link is restored. Different: the wording gets its own,
    blank answer. Either way its counts start again from zero."""
    note = "link restored"
    if verdict == "different":
        refusal = store.cannot_leave(wording)
        if refusal:   # nothing is trained, separated or restored: the wording stays suspended
            return refusal
        joined = [saved for new, saved in store.storage.read_links() if new.lower() == wording.lower()]
        train_not_same(store, wording, joined)   # every join the decision removes, trained first: if it fails the links stay
        note = store.leave_group(wording)
    store.storage.reset_monitor(wording)         # the counts start again before the wording is restored, so a save in
    store.restore(wording)                       # between cannot suspend it again from the old counts
    return note


def train_not_same(store, wording, also=()):
    """The pairs Quora matched for this wording, and the others it was joined to (also), are trained as
    "not same" at the next night run."""
    saved = list(dict.fromkeys(store.picked_saved(wording) + list(also)))
    wanted = {pair_key(wording, s) for s in saved}   # a row counts in either order, whatever the capitals
    pairs = [r for r in store.storage.read_pairs() if pair_key(r["new"], r["saved"]) in wanted]
    for r in pairs:
        r["admin"], r["learned"] = "different", ""
    if pairs:
        store.storage.save_pair_columns(pairs, "admin")
        store.storage.save_pair_columns(pairs, "learned")
    # A join that no comparison row recorded (a link made by hand or from before pairs were kept) is trained
    # too: its row is added as "different", or the removed link could be matched again.
    has = {pair_key(r["new"], r["saved"]) for r in pairs}
    missing = [{"new": wording, "saved": s, "admin": "different", "learned": ""}
               for s in saved if pair_key(wording, s) not in has]
    if missing:
        store.storage.add_pairs(missing)
    return saved
