"""The saved data: where the files are, and the only code that reads or changes the CSV tables.

server.py, matching.py and night.py all go through here.
  profile.json  everything about you: your answers, jobs and schools (profile_file.py)
  learned.csv   wording,root   every question wording, and the name of the answer it uses
  pairs.csv     every comparison Quora made (night.py adds Gemma's label and your answer)
"""
import csv
import os
import re

import derived
import file_lock
import link_groups
import seed_wordings
from pair_key import pair_key   # noqa: F401  (also used by night.py through this module)
from profile_defaults import DEFAULTS
from monitor import add_event, zero_row
from profile_file import LISTS, read_origins, read_profile, write_origins, write_profile

HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.environ.get("AUTOFILL_DATA_DIR", os.path.join(HERE, "data"))
LEARNED = os.path.join(DATA, "learned.csv")
LEARNED_COLS = ["wording", "root", "suspended"]
LINKS = os.path.join(DATA, "links.csv")
LINK_COLS = ["new", "saved"]
PAIRS = os.path.join(DATA, "pairs.csv")
MONITOR = os.path.join(DATA, "monitor.csv")
MONITOR_COLS = ["user", "wording", "appearances", "changes", "last_from", "last_to", "last_method"]
BLANKED, REFUSED = "blanked", "refused"   # what Store.join_all returns besides ""
LOCAL_USER = "local"   # the files hold one person's data
PAIR_COLS = ["new", "saved", "score_new_first", "score_saved_first", "quora", "model", "picked", "gemma", "admin",
             "learned"]


# ------------------------------------------------------------------ CSV
def read(path):
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def write(path, columns, rows):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, columns, restval="", extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)
    os.replace(tmp, path)


def read_pairs():
    return read(PAIRS)


def write_pairs(rows):
    write(PAIRS, PAIR_COLS, rows)


def _pairs_locked():
    """pairs.csv is changed by the server (filling) and the night run (your answers) at the same time: each
    read-change-write holds this lock, so neither overwrites the other's rows. Held only for that."""
    return file_lock.waiting(PAIRS + ".lock", "pairs.csv is busy: another process kept it for too long")


def save_pair_columns(changed, *columns):
    """Read the file again before writing: the server may have added pairs meanwhile. All the columns named
    are written in the one write, so a stop cannot leave one of them changed and the other not."""
    values = {(r["new"], r["saved"]): {c: r[c] for c in columns} for r in changed}
    with _pairs_locked():
        rows = read_pairs()
        for r in rows:
            if (r["new"], r["saved"]) in values:
                r.update(values[(r["new"], r["saved"])])
        write_pairs(rows)


def add_pairs(new_rows):
    """Adds the rows whose (new, saved) pair is not in pairs.csv yet, to the file as it is now."""
    if not new_rows:
        return
    with _pairs_locked():
        rows = read_pairs()
        known = {(r["new"], r["saved"]) for r in rows}
        rows += [r for r in new_rows if (r["new"], r["saved"]) not in known]
        write_pairs(rows)


def _monitor_locked():
    """monitor.csv is changed by the server (saves) and by the admin (resets) at the same time: each
    read-change-write holds this lock (its own file, apart from the training lock)."""
    return file_lock.waiting(MONITOR + ".lock", "monitor.csv is busy: another process kept it for too long")


# ------------------------------------------------------------------ values
def clean(text):
    return re.sub(r"\s+", " ", (text or "").replace("*", "")).strip()


def same_value(shown, stored, longer_ok=True):
    """The form may reformat a phone number or show a longer dropdown option than the stored text.
    longer_ok=False: a longer text is not accepted as the same (the user typed it; it is an answer of its own)."""
    a, b = clean(shown).lower(), clean(stored).lower()
    if not b:
        return False
    if a == b:
        return True
    digits = [re.sub(r"\D", "", x) for x in (a, b)]
    if min(len(d) for d in digits) >= 7 and not re.search(r"[a-z]", a + b):   # both are phone numbers
        return digits[0].endswith(digits[1]) or digits[1].endswith(digits[0])
    # a longer dropdown option starts with the stored text and goes on at a word boundary ("10" is not "1")
    return longer_ok and a.startswith(b) and (len(a) == len(b) or not (b[-1].isalnum() and a[len(b)].isalnum()))


def equivalent(x, y):
    """The two stored answers are the same one, whichever of them is the longer or the reformatted."""
    return same_value(x, y) or same_value(y, x)


def rejected_pairs(rows):
    """The keys of the pairs the admin answered "different": they are never joined."""
    return {pair_key(r["new"], r["saved"]) for r in rows if r.get("admin") == "different"}


def question_number(root):
    """7 for "q7"; None for a profile field such as "city"."""
    return int(root[1:]) if re.fullmatch(r"q\d+", root) else None


# ------------------------------------------------------------------ where the data is kept
class FileStorage:
    """The CSV and JSON files. pg_storage.PostgresStorage has the same methods for the database,
    so Store (the rules about answers) does not care which one it is given."""

    def __init__(self):
        os.makedirs(DATA, exist_ok=True)   # the first write (seed wordings) needs the folder; the database has none

    def read_profile(self):
        return read_profile(DATA)

    def read_origins(self):
        return read_origins(DATA)

    def read_all_profile_keys(self):
        """The files hold one person: the answer names of that profile."""
        return set(self.read_profile())

    def write_profile(self, profile, origins=None):
        write_profile(DATA, profile)
        write_origins(DATA, origins or {})

    def read_learned(self):
        return read(LEARNED)

    def write_learned(self, rows):
        write(LEARNED, LEARNED_COLS, rows)

    def set_suspended(self, wording, suspended):
        """Read the file again before writing: only this one flag changes."""
        rows = read(LEARNED)
        for r in rows:
            if r["wording"] == wording:
                r["suspended"] = "yes" if suspended else ""
        write(LEARNED, LEARNED_COLS, rows)

    # Links (11.3): one row per join, "new" joined to "saved".
    def read_links(self):
        return [(r["new"], r["saved"]) for r in read(LINKS)]

    def add_link(self, new, saved):
        links = self.read_links()
        if (new, saved) not in links and new.lower() != saved.lower():
            write(LINKS, LINK_COLS, [{"new": n, "saved": s} for n, s in links + [(new, saved)]])

    def remove_link(self, new, saved):
        """Only this one link goes; the others stay."""
        write(LINKS, LINK_COLS, [{"new": n, "saved": s} for n, s in self.read_links() if (n, s) != (new, saved)])

    def write_links(self, links):
        write(LINKS, LINK_COLS, [{"new": n, "saved": s} for n, s in links])

    def read_pairs(self):
        return read_pairs()

    def write_pairs(self, rows):
        write_pairs(rows)

    def save_pair_columns(self, changed, *columns):
        save_pair_columns(changed, *columns)

    def add_pairs(self, rows):
        add_pairs(rows)

    # The wording monitor (11.7): one row per user and wording.
    def count_monitor(self, events):
        with _monitor_locked():
            rows = {(r["user"], r["wording"]): r for r in self.read_monitor()}
            for e in events:
                add_event(rows.setdefault((LOCAL_USER, e["wording"]), zero_row(LOCAL_USER, e["wording"])), e)
            write(MONITOR, MONITOR_COLS, list(rows.values()))

    def read_monitor(self):
        return [dict(r, appearances=int(r["appearances"] or 0), changes=int(r["changes"] or 0))
                for r in read(MONITOR)]

    def reset_monitor(self, wording):
        with _monitor_locked():
            write(MONITOR, MONITOR_COLS, [r for r in read(MONITOR) if r["wording"] != wording])


# ------------------------------------------------------------------ answers
class Store:
    def __init__(self, storage=None):
        self.storage = storage or FileStorage()
        self.load()

    def load(self):
        """Read the data again each request, so edits made by hand apply at once."""
        self.profile = self.storage.read_profile()
        self.profile.update(derived.compute(self.profile))   # worked out from the lists, never typed
        self.origins = self.storage.read_origins()   # where each answer came from (4.2)
        self.learned = self.storage.read_learned()
        # facts with their own name; two of them are never joined
        # (a named root with no answer yet is a fact too: two of those must not be joined either)
        named = {k for k in [*self.profile, *(r["root"] for r in self.learned)]
                 if k not in LISTS and question_number(k) is None}
        self.fields = named
        if seed_wordings.apply(self.learned, lambda r: r in self.profile, lambda r: bool(self.profile.get(r))):
            self.storage.write_learned(self.learned)
        self.root_of = {}
        self.texts = {}
        self.suspended = set()   # wordings whose link is stopped until the admin decides (4.3)
        for r in self.learned:
            key = r["wording"].lower()
            self.root_of[key] = r["root"]
            self.texts[key] = r["wording"]
            if r.get("suspended"):
                self.suspended.add(key)

    def stored(self, root):
        """What the user answered (or what was worked out from the lists); never a fallback."""
        return str(self.profile.get(root) or "")

    def value(self, root):
        return self.stored(root) or (self.home_location() if root == "location" else DEFAULTS.get(root, ""))

    def group_of(self, wording):
        """The wordings (lower case) that share this wording's answer; the wording alone when it has none yet."""
        root = self.root_of.get(wording.lower())
        mine = [r["wording"].lower() for r in self.learned if r["root"] == root] if root else []
        return mine or [wording.lower()]

    def can_join(self, a, b, apart):
        """False when the two must stay apart: each has a profile field of its own, or the admin said "different"
        for any question of the one group against any question of the other (`apart` = tables.rejected_pairs)."""
        ra, rb = self.root_of.get(a.lower()), self.root_of.get(b.lower())
        if ra and ra == rb:
            return True
        if ra in self.fields and rb in self.fields:
            return False
        return not any(pair_key(x, y) in apart for x in self.group_of(a) for y in self.group_of(b))

    def home_location(self):
        """"Location" left empty in the profile: the city and state, as history.py does for a job."""
        return ", ".join(filter(None, (self.value("city"), self.value("state"))))

    def legal_name(self):
        """Both halves or nothing: legal name first, else the usual one."""
        parts = [self.value("legal_%s_name" % p) or self.value("%s_name" % p) for p in ("first", "last")]
        return " ".join(parts) if all(parts) else ""

    def row(self, key):
        return next((r for r in self.learned if r["wording"].lower() == key), None)

    def next_root(self):
        """A name no wording and no stored answer has used."""
        used = [question_number(r) for r in [x["root"] for x in self.learned] + list(self.profile)]
        return "q%d" % (max((n for n in used if n is not None), default=0) + 1)

    def add(self, wording):
        root = self.next_root()
        self.learned.append({"wording": wording, "root": root})
        self.root_of[wording.lower()] = root
        self.texts[wording.lower()] = wording
        return root

    def set_value(self, root, value, wording=None, origin=None):
        """A field keeps its name when emptied; a question without an answer is not listed.
        wording = the question the user answered it through: the answer remembers it, and the value it
        replaced, so a later split can give the old group its value back (4.2). Without a wording
        (profile page, join, restore) nothing is remembered, unless the answer moves with its own origin.
        The same wording writing again keeps its first "previous": a split gives back the answer from before
        that wording first wrote.
        A derived value is not saved: it is fixed in the list on the profile page (4.2)."""
        if derived.is_derived(root):
            return
        old = str(self.profile.get(root) or "")
        if value or root in self.fields:
            self.profile[root] = value
        elif self.profile.pop(root, None) is None:
            return
        if wording and value:
            earlier = self.origins.get(root, {})
            previous = earlier.get("previous", "") if earlier.get("written_by") == wording else old
            self.origins[root] = {"written_by": wording, **({"previous": previous} if previous else {})}
        elif origin and value:
            self.origins[root] = dict(origin)
        else:
            self.origins.pop(root, None)
        self.profile.update(derived.compute(self.profile))   # a name or a list changed: what is worked out from it follows
        self.storage.write_profile(self.profile, self.origins)

    def save_learned(self):
        self.storage.write_learned(self.learned)

    def join(self, a, b):
        """Admin said "same": one answer for both. Two different stored values leave it blank."""
        ra, rb = self.root_of.get(a.lower()), self.root_of.get(b.lower())
        if not ra or not rb or ra == rb:
            return ""
        if ra in self.fields and rb in self.fields:
            return "not joined: both are profile fields (%s, %s)" % (ra, rb)
        keep, drop = (rb, ra) if rb in self.fields else (ra, rb)
        va, vb = self.stored(keep), self.stored(drop)   # fallbacks are not answers: they never clash or get saved
        clash = bool(va and vb) and not equivalent(va, vb)
        if clash and (derived.is_derived(keep) or derived.is_derived(drop)):
            return "not joined: a worked-out answer (%s) cannot be blanked, fix it in the lists" % (
                keep if derived.is_derived(keep) else drop)
        if derived.is_derived(keep) and not va and vb:   # a worked-out answer cannot take a stored one
            return "not joined: %s is worked out from the lists, so the answer of the other question would be lost" % keep
        # The surviving answer is saved first, with the origin it came from, then the wordings move, and only
        # then is the dropped answer cleared: a failure in between never loses an answer. When the two fight,
        # neither answer is touched before the wordings have moved (a failed write then changes nothing and the
        # join can be run again); the shared answer is blanked right after.
        if not clash:
            self.set_value(keep, va or vb, origin=self.origins.get(keep if va else drop))
        for r in self.learned:
            if r["root"] == drop:
                r["root"] = keep
                self.root_of[r["wording"].lower()] = keep
        self.save_learned()
        if clash:
            self.set_value(keep, "")
        self.set_value(drop, "")
        self.storage.add_link(a, b)
        return "joined" + ("; the two stored answers differ, so it is blank until you answer again" if clash else "")

    def join_all(self, wording, others):
        """Joins the wording to each of the others. When their stored answers conflict, the shared answer stays
        blank whatever the order of the joins (after one clash the answer is blank, and a later join would fill it).
        Returns BLANKED (joined, and the shared answer was left blank because the stored answers fought), REFUSED
        (a worked-out answer is in the way: nothing was joined or changed) or "" (joined)."""
        roots = dict.fromkeys(self.root_of.get(w.lower()) for w in [wording, *others])
        values = [v for v in (self.stored(r) for r in roots if r) if v]
        clash = any(not equivalent(x, y) for x in values for y in values)
        if clash and any(r and derived.is_derived(r) for r in roots):
            # A worked-out answer is read-only: it can neither be blanked nor share a fought-over answer. Nothing
            # is joined (nothing changed yet); the caller leaves this question blank.
            return REFUSED
        for other in others:
            self.join(wording, other)
        root = self.root_of[wording.lower()]
        blank = clash and all(self.root_of.get(o.lower()) == root for o in others)
        if blank:
            self.set_value(root, "")
        return BLANKED if blank else ""

    def stay_blank(self, wordings, blanked, fought):
        """After a join of these wordings: when stored answers fought (fought) or one of the wordings already
        belongs to a blanked group (blanked: wordings, lower case), the shared answer stays blank, and the whole
        group is added to blanked, so no later join fills it again. Used when filling and by the night sweep."""
        if not (fought or {w.lower() for w in wordings} & blanked):
            return
        root = self.root_of[wordings[0].lower()]
        self.set_value(root, "")
        blanked.update(w for w, r in self.root_of.items() if r == root)

    def split(self, a, b):
        """Admin said "different" for two questions that share an answer (design 11.3): only the link
        between them is removed, and the group falls apart along the links that are left. With no link
        between them, nobody knows which link is wrong: that is left for you to review."""
        root = self.root_of.get(a.lower())
        if not root or not self.root_of.get(b.lower()):
            return ""
        if root != self.root_of.get(b.lower()):
            return self._finish_interrupted_split(a, b)
        links = self.storage.read_links()
        link = link_groups.link_between(a, b, links)
        if link is None and seed_wordings.seeded_together(a, b):
            return ("they share an answer through the seed list: find which entry is wrong, take it off the list "
                    "(AUTOFILL_SEED_WORDINGS) and move it to its own root by hand")
        if link is None:
            return "they share an answer through other questions, with no link between them: review them by hand"
        rest = [x for x in links if x != link]
        side = link_groups.connected(link[0], rest)
        if link[1].lower() in side:
            self.storage.remove_link(*link)
            return "that link is removed, but they are still joined through other questions: review them by hand"
        if root in self.fields and seed_wordings.owners_of(root) & side:
            # the side that holds the seeded wordings of a named answer keeps its name: the other side moves
            side = link_groups.connected(link[1], rest)
            if seed_wordings.owners_of(root) & side:
                return "both sides hold a seeded wording of %s: take the wrong one off the seed list first" % root
        if self._returns_to_seed(side):
            return ("one of them is on the seed list, so it would go back to its seeded root when the data loads: "
                    "take it off the list (AUTOFILL_SEED_WORDINGS) first")
        note = self._move_to_new_root(side)   # the answer and the wordings move first, the link goes last:
        self.storage.remove_link(*link)       # a failure in between loses nothing, and the split can be run again
        return note

    def leave_group(self, wording):
        """The monitor's "different": the links this wording was joined by are removed, and it leaves with
        whatever is still linked to it."""
        refusal = self.cannot_leave(wording)
        if refusal:
            return refusal   # nothing is changed
        own, moving = self._leaving(wording)
        if any(self.root_of.get(n.lower()) != self.root_of.get(s.lower()) for n, s in own):
            return "; ".join(filter(None, (self._finish_interrupted_split(n, s) for n, s in own)))   # a move that stopped
        note = self._move_to_new_root(moving)
        for new, saved in own:   # the links go after the move (see split)
            self.storage.remove_link(new, saved)
        if seed_wordings.is_seeded(wording):
            note += ("; it is on the seed list, so it goes back to its seeded root when the data loads: "
                     "take it off the list (AUTOFILL_SEED_WORDINGS) by hand if it is wrong")
        return note

    def _finish_interrupted_split(self, a, b):
        """A link between two wordings that are already on different roots is what a split or a leave that stopped
        after the wordings moved leaves behind. If the wording that wrote an answer moved away from it, the old
        name gets its earlier answer back (the last step that stopped); then the link goes."""
        link = link_groups.link_between(a, b, self.storage.read_links())
        if link is None:
            return ""
        for root in {self.root_of[a.lower()], self.root_of[b.lower()]}:
            origin = self.origins.get(root, {})
            writer = origin.get("written_by", "").lower()
            if writer and self.root_of.get(writer, root) != root:
                self.set_value(root, origin.get("previous", ""))
        self.storage.remove_link(*link)
        return "separated (an earlier split had stopped half way; it is finished now)"

    def _leaving(self, wording):
        """(the links this wording was joined by, the wordings (lower case) that leave with it)."""
        links = self.storage.read_links()
        own = [(n, s) for n, s in links if n.lower() == wording.lower()]
        return own, link_groups.connected(wording, [x for x in links if x not in own])

    def cannot_leave(self, wording):
        """Why leave_group would be undone at the next load (a seeded wording alone on a blank root goes back to
        its seeded root, as in split); "" when it can leave."""
        moving = self._leaving(wording)[1]
        root = self.root_of.get(wording.lower())
        if (root in self.fields and seed_wordings.owners_of(root) & moving
                and any(r["root"] == root and r["wording"].lower() not in moving for r in self.learned)):
            return ("it carries a seeded wording of %s, so the name would leave with it: "
                    "take it off the seed list (AUTOFILL_SEED_WORDINGS) first; its link stays suspended until then" % root)
        if self._returns_to_seed(moving):
            return ("it is on the seed list, so it would go back to its seeded root when the data loads: "
                    "take it off the list (AUTOFILL_SEED_WORDINGS) first; its link stays suspended until then")
        return ""

    def _returns_to_seed(self, moving):
        """True when moving these wordings would be undone at the next load: one seeded wording alone on a blank
        root goes back to its seeded root (seed_wordings.apply), unless it takes the answer with it."""
        rows = [r for r in self.learned if r["wording"].lower() in moving]
        if len(rows) != 1 or not seed_wordings.is_seeded(rows[0]["wording"]):
            return False
        origin = self.origins.get(rows[0]["root"], {})
        return origin.get("written_by", "").lower() not in moving

    def _move_to_new_root(self, moving):
        """These wordings (lower case) leave their group for one new, blank root; the answer stays with the old
        name, unless one of them wrote it: then it moves with them (the value-origin rule, 4.2)."""
        rows = [r for r in self.learned if r["wording"].lower() in moving]
        if not rows:
            return ""
        old = rows[0]["root"]
        origin, new_root = self.origins.get(old, {}), self.next_root()
        moves_answer = origin.get("written_by", "").lower() in moving
        if moves_answer:   # the answer is saved under its new name first, with its origin (an unused name: nothing breaks)
            # "previous" goes back to the old name below, so it is used up; it travels only when several linked
            # wordings move together, which keep their restoration history
            kept = origin if len(rows) > 1 else {k: v for k, v in origin.items() if k != "previous"}
            self.set_value(new_root, self.stored(old), origin=kept)
        for r in rows:
            r["root"] = new_root
            self.root_of[r["wording"].lower()] = new_root
        self.save_learned()
        if not moves_answer:
            return "separated"
        self.set_value(old, origin.get("previous", ""))
        return "separated; the answer written through it moved with it" + (
            "" if origin.get("previous") else " (the old group has no earlier answer, so it is blank)")

    def picked_saved(self, wording):
        """The stored questions Quora matched this wording to when it was filled (the pairs marked picked)."""
        return [r["saved"] for r in self.storage.read_pairs() if r["new"].lower() == wording.lower()
                and r.get("picked") == "yes"]

    # ------------------------------------------------------------------ suspended links (4.3)
    def can_suspend(self, wording):
        """The wording that started a root has no link to suspend (the first one saved with that root)."""
        row = self.row(wording.lower())
        if row is None or wording.lower() in self.suspended:
            return False
        if next(r for r in self.learned if r["root"] == row["root"]) is not row:
            return True
        # first of its root by order, but joined to another wording later (asked again, joined as the new one): it has a link
        return any(new.lower() == wording.lower() for new, _ in self.storage.read_links())

    def suspend(self, wording):
        self._set_suspended(wording, True)

    def restore(self, wording):
        self._set_suspended(wording, False)

    def _set_suspended(self, wording, suspended):
        row = self.row(wording.lower())
        if row is None:
            return
        row["suspended"] = "yes" if suspended else ""
        (self.suspended.add if suspended else self.suspended.discard)(wording.lower())
        self.storage.set_suspended(row["wording"], suspended)
