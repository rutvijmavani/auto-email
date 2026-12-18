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
import seed_wordings
from profile_defaults import DEFAULTS
from monitor import add_event, zero_row
from profile_file import LISTS, read_origins, read_profile, write_origins, write_profile

HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.environ.get("AUTOFILL_DATA_DIR", os.path.join(HERE, "data"))
LEARNED = os.path.join(DATA, "learned.csv")
LEARNED_COLS = ["wording", "root", "suspended"]
PAIRS = os.path.join(DATA, "pairs.csv")
MONITOR = os.path.join(DATA, "monitor.csv")
MONITOR_COLS = ["user", "wording", "appearances", "changes", "last_from", "last_to", "last_method"]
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


def save_pair_columns(changed, column):
    """Read the file again before writing: the server may have added pairs meanwhile."""
    values = {(r["new"], r["saved"]): r[column] for r in changed}
    rows = read_pairs()
    for r in rows:
        if (r["new"], r["saved"]) in values:
            r[column] = values[(r["new"], r["saved"])]
    write_pairs(rows)


# ------------------------------------------------------------------ values
def clean(text):
    return re.sub(r"\s+", " ", (text or "").replace("*", "")).strip()


def same_value(shown, stored):
    """The form may reformat a phone number or show a longer dropdown option than the stored text."""
    a, b = clean(shown).lower(), clean(stored).lower()
    if not b:
        return False
    digits = [re.sub(r"\D", "", x) for x in (a, b)]
    if len(digits[1]) >= 7 and not re.search(r"[a-z]", a + b):
        return digits[0].endswith(digits[1]) or digits[1].endswith(digits[0])
    return a.startswith(b)


def question_number(root):
    """7 for "q7"; None for a profile field such as "city"."""
    return int(root[1:]) if re.fullmatch(r"q\d+", root) else None


# ------------------------------------------------------------------ where the data is kept
class FileStorage:
    """The CSV and JSON files. pg_storage.PostgresStorage has the same methods for the database,
    so Store (the rules about answers) does not care which one it is given."""

    def read_profile(self):
        return read_profile(DATA)

    def read_origins(self):
        return read_origins(DATA)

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

    # Links (11.3) exist only in the database; the files keep just the root of each wording.
    def add_link(self, new, saved):
        pass

    def remove_links(self, wording):
        pass

    def read_pairs(self):
        return read_pairs()

    def write_pairs(self, rows):
        write_pairs(rows)

    def save_pair_columns(self, changed, column):
        save_pair_columns(changed, column)

    # The wording monitor (11.7): one row per user and wording.
    def count_monitor(self, events):
        rows = {(r["user"], r["wording"]): r for r in self.read_monitor()}
        for e in events:
            add_event(rows.setdefault((LOCAL_USER, e["wording"]), zero_row(LOCAL_USER, e["wording"])), e)
        write(MONITOR, MONITOR_COLS, list(rows.values()))

    def read_monitor(self):
        return [dict(r, appearances=int(r["appearances"] or 0), changes=int(r["changes"] or 0))
                for r in read(MONITOR)]

    def reset_monitor(self, wording):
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
        self.fields = {k for k in self.profile if k not in LISTS and question_number(k) is None}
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

    def value(self, root):
        stored = str(self.profile.get(root) or "")
        return stored or (self.home_location() if root == "location" else DEFAULTS.get(root, ""))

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

    def set_value(self, root, value, wording=None):
        """A field keeps its name when emptied; a question without an answer is not listed.
        wording = the question the user answered it through: the answer remembers it, and the value it
        replaced, so a later split can give the old group its value back (4.2). Without a wording
        (profile page, join, restore) nothing is remembered.
        A derived value is not saved: it is fixed in the list on the profile page (4.2)."""
        if derived.is_derived(root):
            return
        old = str(self.profile.get(root) or "")
        if value or root in self.fields:
            self.profile[root] = value
        elif self.profile.pop(root, None) is None:
            return
        if wording and value:
            self.origins[root] = {"written_by": wording, **({"previous": old} if old else {})}
        else:
            self.origins.pop(root, None)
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
        va, vb = self.value(keep), self.value(drop)
        clash = bool(va and vb) and not same_value(va, vb)
        for r in self.learned:
            if r["root"] == drop:
                r["root"] = keep
                self.root_of[r["wording"].lower()] = keep
        self.set_value(drop, "")
        self.set_value(keep, "" if clash else va or vb)
        self.save_learned()
        self.storage.add_link(a, b)
        return "joined" + ("; the two stored answers differ, so it is blank until you answer again" if clash else "")

    def split(self, new, saved, direct):
        """Admin said "different" for two questions that share an answer."""
        root, row = self.root_of.get(new.lower()), self.row(new.lower())
        if not root or root != self.root_of.get(saved.lower()):
            return ""
        if not direct or row is None:
            return "they share an answer through other questions: separate them by hand in learned.csv"
        return self.give_own_root(new)

    def give_own_root(self, wording):
        """The wording leaves its group for a root of its own, blank; the answer stays with the old name."""
        row = self.row(wording.lower())
        if row is None:
            return ""
        old, origin = row["root"], self.origins.get(row["root"], {})
        row["root"] = self.next_root()
        self.root_of[wording.lower()] = row["root"]
        self.save_learned()
        self.storage.remove_links(row["wording"])
        if origin.get("written_by", "").lower() != wording.lower():
            return "separated"
        # the answer this wording wrote goes with it; the old group gets what it had before, or stays blank
        self.set_value(row["root"], str(self.profile.get(old) or ""))
        self.set_value(old, origin.get("previous", ""))
        return "separated; the answer written through it moved with it" + (
            "" if origin.get("previous") else " (the old group has no earlier answer, so it is blank)")

    def picked_saved(self, wording):
        """The stored questions Quora matched this wording to when it was filled (the pairs marked picked)."""
        return [r["saved"] for r in self.storage.read_pairs() if r["new"] == wording and r.get("picked") == "yes"]

    # ------------------------------------------------------------------ suspended links (4.3)
    def can_suspend(self, wording):
        """The wording that started a root has no link to suspend (the first one saved with that root)."""
        row = self.row(wording.lower())
        if row is None or wording.lower() in self.suspended:
            return False
        return next(r for r in self.learned if r["root"] == row["root"]) is not row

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
