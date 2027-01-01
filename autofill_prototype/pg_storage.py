"""The saved data kept in Postgres instead of files: same methods as tables.FileStorage.

  autofill_profile   one JSON profile per user       (what profile.json holds)
  autofill_wording   every question wording and its root   (what learned.csv holds)
  autofill_training  every comparison Quora made    (what pairs.csv holds)

The rules about answers (value, join, split, ...) stay in tables.Store; it is given this class
in place of the files:  tables.Store(PostgresStorage(user_id)).

Like the files it replaces, a write only adds or updates rows; it never deletes one.
"""
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from db.connection import get_conn  # noqa: E402

PAIR_COLS = ["new", "saved", "score_new_first", "score_saved_first", "quora", "model", "picked", "gemma", "admin",
             "learned"]


def _score(text):
    return float(text) if text not in (None, "") else None


def _vector_text(vector):
    """pgvector reads a vector written as [0.1,0.2,...]."""
    return "[" + ",".join(repr(float(x)) for x in vector) + "]"


def _shown(number):
    return "" if number is None else "%.3f" % number


class PostgresStorage:
    def __init__(self, user_id):
        self.user_id = user_id

    # ------------------------------------------------------------------ profile
    # The column holds the layout of 11.4: {"7": {"value": "No", "previous": "Yes", "written_by": 58}, "jobs": [...]}.
    # Store works with the plain answers and the origins ({root: {"previous", "written_by": wording text}}).
    def _read_column_in(self, conn):
        row = conn.execute("SELECT profile FROM autofill_profile WHERE user_id = %s", (self.user_id,)).fetchone()
        return row["profile"] if row else {}

    def _read_column(self):
        with get_conn() as conn:
            return self._read_column_in(conn)

    def read_profile(self):
        return {k: (v.get("value", "") if isinstance(v, dict) else v) for k, v in self._read_column().items()}

    @staticmethod
    def _origins_in(conn, column):
        texts = {r["wording_id"]: r["text"] for r in conn.execute("SELECT wording_id, text FROM autofill_wording")}
        origins = {}
        for root, v in column.items():
            if isinstance(v, dict) and v.get("written_by") in texts:
                origins[root] = {"written_by": texts[v["written_by"]], **({"previous": v["previous"]} if v.get("previous") else {})}
        return origins

    def read_all_profile_keys(self):
        """The answer names every user's profile holds (question roots such as "7" are shared by all users)."""
        with get_conn() as conn:
            rows = conn.execute("SELECT DISTINCT jsonb_object_keys(profile) AS k FROM autofill_profile").fetchall()
        return {r["k"] for r in rows}

    def read_origins(self):
        with get_conn() as conn:
            return self._origins_in(conn, self._read_column_in(conn))

    def write_profile(self, profile, origins=None):
        """The version goes up only when the profile really changed (11.4).
        origins=None: the caller does not know them, so an answer whose value is unchanged keeps its own."""
        with get_conn() as conn:
            self._write_profile(conn, profile, origins)

    def merge_profile(self, changes):
        """The profile page's save: the read, the merge and the write happen under one lock on the user's
        row, so two saves at once cannot lose each other's answers. An answer the page changed has no origin
        any more (a person typed it); the others keep theirs. Returns True if anything changed."""
        with get_conn() as conn:
            conn.execute("INSERT INTO autofill_profile (user_id, profile, version) VALUES (%s, '{}'::jsonb, 0) "
                         "ON CONFLICT DO NOTHING", (self.user_id,))
            column = conn.execute("SELECT profile FROM autofill_profile WHERE user_id = %s FOR UPDATE",
                                  (self.user_id,)).fetchone()["profile"]
            plain = {k: (v.get("value", "") if isinstance(v, dict) else v) for k, v in column.items()}
            merged = {**plain, **changes}
            if merged == plain:
                return False
            origins = self._origins_in(conn, column)
            for key in changes:
                if merged[key] != plain.get(key):
                    origins.pop(key, None)
            self._write_profile(conn, merged, origins)
            return True

    def import_profile(self, profile, origins):
        """The import's merge, read, merge and write under one lock on the user's row (like merge_profile), so a
        save from the website in between is not lost. Answers the database holds that `profile` does not stay; an
        answer in both takes the file's value and the file's origin (none when the file has none: the database's
        origin belonged to the value it replaces). Returns the merged profile."""
        with get_conn() as conn:
            conn.execute("INSERT INTO autofill_profile (user_id, profile, version) VALUES (%s, '{}'::jsonb, 0) "
                         "ON CONFLICT DO NOTHING", (self.user_id,))
            column = conn.execute("SELECT profile FROM autofill_profile WHERE user_id = %s FOR UPDATE",
                                  (self.user_id,)).fetchone()["profile"]
            plain = {k: (v.get("value", "") if isinstance(v, dict) else v) for k, v in column.items()}
            merged = {**plain, **profile}
            kept = {root: o for root, o in self._origins_in(conn, column).items() if root not in profile}
            kept.update({root: o for root, o in origins.items() if root in profile})
            self._write_profile(conn, merged, kept)
            return merged

    def _write_profile(self, conn, profile, origins):
        ids = {r["text"]: r["wording_id"] for r in conn.execute("SELECT text, wording_id FROM autofill_wording")}
        kept = {}
        if origins is None:   # unknown: what an unchanged answer already holds stays
            kept = {k: v for k, v in self._read_column_in(conn).items() if isinstance(v, dict)}
        column = {}
        for root, value in profile.items():
            if isinstance(value, (list, dict)):
                column[root] = value
                continue
            if origins is None and kept.get(root, {}).get("value") == value:
                column[root] = kept[root]
                continue
            slot = {"value": value}
            origin = (origins or {}).get(root, {})
            if origin.get("previous"):
                slot["previous"] = origin["previous"]
            if origin.get("written_by") in ids:
                slot["written_by"] = ids[origin["written_by"]]
            column[root] = slot
        conn.execute(
            """INSERT INTO autofill_profile (user_id, profile, version) VALUES (%s, %s::jsonb, 1)
               ON CONFLICT (user_id) DO UPDATE
               SET profile = EXCLUDED.profile, version = autofill_profile.version + 1
               WHERE autofill_profile.profile IS DISTINCT FROM EXCLUDED.profile""",
            (self.user_id, json.dumps(column, ensure_ascii=False)))

    # ------------------------------------------------------------------ wordings
    def read_learned(self):
        with get_conn() as conn:
            rows = conn.execute("SELECT text, root_id, suspended FROM autofill_wording ORDER BY wording_id").fetchall()
        return [{"wording": r["text"], "root": r["root_id"], "suspended": "yes" if r["suspended"] else ""}
                for r in rows]

    @staticmethod
    def _next_version(conn):
        return conn.execute(
            "UPDATE autofill_mapping_version SET version = version + 1 WHERE id = 1 RETURNING version"
        ).fetchone()["version"]

    def _apply_suspended(self, conn, wording, suspended):
        """Stopping or restoring a link changes what fills, so it counts as a change of the mapping (11.2)."""
        version = self._next_version(conn)
        conn.execute("UPDATE autofill_wording SET suspended = %s, changed_version = %s WHERE text = %s",
                     (bool(suspended), version, wording))
        conn.execute(
            """UPDATE autofill_link SET status = %s
               WHERE new_wording_id = (SELECT wording_id FROM autofill_wording WHERE text = %s)""",
            ("suspended" if suspended else "in use", wording))

    def write_learned(self, rows):
        """New wordings are added (with their suspended flag) without a new mapping version. A wording whose root
        changed gets the next version, once for all of them, in the same transaction (11.2). A row that carries a
        suspended flag different from the stored one changes it like set_suspended does; a row without the key
        leaves the flag alone."""
        with get_conn() as conn:
            current = {r["text"]: (r["root_id"], bool(r["suspended"])) for r in
                       conn.execute("SELECT text, root_id, suspended FROM autofill_wording").fetchall()}
            # One wording is one text whatever its case (the Store reads it that way): a case variant of a
            # stored or earlier wording is not added as a second one.
            known = {t.lower() for t in current}
            added = []
            for r in rows:
                if r["wording"].lower() not in known:
                    known.add(r["wording"].lower())
                    added.append((r["wording"], r["root"], bool(r.get("suspended"))))
            moved = [r for r in rows if r["wording"] in current and current[r["wording"]][0] != r["root"]]
            flagged = [r for r in rows if r["wording"] in current and "suspended" in r
                       and bool(r["suspended"]) != current[r["wording"]][1]]
            if added:
                conn.executemany("INSERT INTO autofill_wording (text, root_id, suspended) VALUES (%s, %s, %s)", added)
            if moved:
                version = self._next_version(conn)
                conn.executemany("UPDATE autofill_wording SET root_id = %s, changed_version = %s WHERE text = %s",
                                 [(r["root"], version, r["wording"]) for r in moved])
            for r in flagged:
                self._apply_suspended(conn, r["wording"], r["suspended"])

    def set_suspended(self, wording, suspended):
        with get_conn() as conn:
            self._apply_suspended(conn, wording, suspended)

    # ------------------------------------------------------------------ links (11.3)
    def add_link(self, new, saved):
        """Two questions were joined: the link says who was joined to whom, so a wrong join can be undone."""
        with get_conn() as conn:
            conn.execute(
                """INSERT INTO autofill_link (new_wording_id, saved_wording_id, status)
                   SELECT n.wording_id, s.wording_id, CASE WHEN n.suspended THEN 'suspended' ELSE 'in use' END
                   FROM autofill_wording n, autofill_wording s
                   WHERE n.text = %s AND s.text = %s AND n.wording_id <> s.wording_id
                   ON CONFLICT DO NOTHING""", (new, saved))

    def read_links(self):
        """Every link as (new text, saved text), the same shape the files give."""
        with get_conn() as conn:
            rows = conn.execute(
                """SELECT n.text AS new, s.text AS saved FROM autofill_link l
                   JOIN autofill_wording n ON n.wording_id = l.new_wording_id
                   JOIN autofill_wording s ON s.wording_id = l.saved_wording_id
                   ORDER BY l.new_wording_id, l.saved_wording_id""").fetchall()
        return [(r["new"], r["saved"]) for r in rows]

    def remove_link(self, new, saved):
        """The admin answered "Different" on this pair: only this one link row is deleted (11.3)."""
        with get_conn() as conn:
            conn.execute(
                """DELETE FROM autofill_link
                   WHERE new_wording_id = (SELECT wording_id FROM autofill_wording WHERE text = %s)
                     AND saved_wording_id = (SELECT wording_id FROM autofill_wording WHERE text = %s)""",
                (new, saved))

    def write_links(self, links):
        """Adds the links that are not there yet; like the other writes it never deletes."""
        for new, saved in links:
            self.add_link(new, saved)

    # ------------------------------------------------------------------ vectors (pgvector, 4.2)
    def has_vectors(self):
        """True when pgvector is installed and the embedding column exists (db/schema_autofill.py)."""
        with get_conn() as conn:
            return conn.execute(
                """SELECT 1 FROM information_schema.columns
                   WHERE table_name = 'autofill_wording' AND column_name = 'embedding'""").fetchone() is not None

    def wordings_without_vector(self):
        with get_conn() as conn:
            return [r["text"] for r in conn.execute(
                "SELECT text FROM autofill_wording WHERE embedding IS NULL ORDER BY wording_id").fetchall()]

    def save_vectors(self, vectors):
        """vectors: {wording: list of numbers}. A vector is not a change of the mapping: no version bump."""
        with get_conn() as conn:
            conn.executemany("UPDATE autofill_wording SET embedding = %s::vector WHERE text = %s",
                             [(_vector_text(v), text) for text, v in vectors.items()])

    def nearest(self, vector, limit, exclude):
        """The `limit` wordings closest to `vector` (cosine), best first, never the wording `exclude`."""
        with get_conn() as conn:
            rows = conn.execute(
                """SELECT text FROM autofill_wording
                   WHERE embedding IS NOT NULL AND lower(text) <> lower(%s)
                   ORDER BY embedding <=> %s::vector, wording_id LIMIT %s""",
                (exclude, _vector_text(vector), limit)).fetchall()
        return [r["text"] for r in rows]

    # ------------------------------------------------------------------ wording monitor (11.7)
    def count_monitor(self, events):
        """Adds this user's events. Only a change replaces the example (last_from, last_to, last_method)."""
        with get_conn() as conn:
            conn.executemany(
                """INSERT INTO autofill_wording_monitor AS m
                       (user_id, wording_id, appearances, changes, last_from, last_to, last_method)
                   SELECT %s, wording_id, 1, %s, %s, %s, %s FROM autofill_wording WHERE text = %s
                   ON CONFLICT (user_id, wording_id) DO UPDATE SET
                       appearances = m.appearances + 1,
                       changes     = m.changes + EXCLUDED.changes,
                       last_from   = COALESCE(EXCLUDED.last_from, m.last_from),
                       last_to     = COALESCE(EXCLUDED.last_to, m.last_to),
                       last_method = COALESCE(EXCLUDED.last_method, m.last_method)""",
                [(self.user_id, 1 if e["changed"] else 0, e["from"] if e["changed"] else None,
                  e["to"] if e["changed"] else None, e["method"] if e["changed"] else None,
                  e["wording"]) for e in events])

    def read_monitor(self):
        """Every user's rows: a wording trips on all users together."""
        with get_conn() as conn:
            rows = conn.execute(
                """SELECT m.user_id, w.text, m.appearances, m.changes, m.last_from, m.last_to, m.last_method
                   FROM autofill_wording_monitor m JOIN autofill_wording w ON w.wording_id = m.wording_id""").fetchall()
        return [{"user": r["user_id"], "wording": r["text"], "appearances": r["appearances"],
                 "changes": r["changes"], "last_from": r["last_from"] or "", "last_to": r["last_to"] or "",
                 "last_method": r["last_method"] or ""} for r in rows]

    def reset_monitor(self, wording):
        with get_conn() as conn:
            conn.execute("""DELETE FROM autofill_wording_monitor
                            WHERE wording_id = (SELECT wording_id FROM autofill_wording WHERE text = %s)""",
                         (wording,))

    # ------------------------------------------------------------------ pairs
    PAIR_COLUMNS = {"admin": "admin_label", "gemma": "gemma_label", "learned": "learned"}

    def save_pair_columns(self, changed, *columns):
        """Only these columns of these pairs are written (the other columns may have changed since the rows were
        read), all in one transaction; a pair that is not saved is left alone."""
        if not columns or any(c not in self.PAIR_COLUMNS for c in columns):
            raise ValueError("pair columns that can be saved on their own: %s" % sorted(self.PAIR_COLUMNS))
        sets = ", ".join("%s = %%s" % self.PAIR_COLUMNS[c] for c in columns)
        with get_conn() as conn:
            conn.executemany(
                """UPDATE autofill_training SET %s
                   WHERE new_wording_id = (SELECT wording_id FROM autofill_wording WHERE text = %%s)
                     AND saved_wording_id = (SELECT wording_id FROM autofill_wording WHERE text = %%s)""" % sets,
                [(*(r.get(c) or None for c in columns), r["new"], r["saved"]) for r in changed])

    def add_pairs(self, rows):
        """Rows whose (new, saved) pair is not there yet; a pair that is there is left as it is, even when
        another process saved it a moment ago."""
        self._save_pairs(rows, update=False)

    def read_pairs(self):
        with get_conn() as conn:
            rows = conn.execute(
                """SELECT n.text AS new, s.text AS saved, t.score_new_first, t.score_saved_first,
                          t.quora_verdict, t.quora_model, t.picked, t.gemma_label, t.admin_label, t.learned
                   FROM autofill_training t
                   JOIN autofill_wording n ON n.wording_id = t.new_wording_id
                   JOIN autofill_wording s ON s.wording_id = t.saved_wording_id
                   ORDER BY t.created_at, n.wording_id, s.wording_id""").fetchall()
        return [{"new": r["new"], "saved": r["saved"], "score_new_first": _shown(r["score_new_first"]),
                 "score_saved_first": _shown(r["score_saved_first"]), "quora": r["quora_verdict"] or "",
                 "model": r["quora_model"] or "", "picked": "yes" if r["picked"] else "",
                 "gemma": r["gemma_label"] or "", "admin": r["admin_label"] or "", "learned": r["learned"] or ""}
                for r in rows]

    def write_pairs(self, rows):
        self._save_pairs(rows, update=True)

    def _save_pairs(self, rows, update):
        """One insert for both: a pair that exists is updated whole (update) or left as it is."""
        on_conflict = ("""DO UPDATE SET
                       quora_verdict = EXCLUDED.quora_verdict, score_new_first = EXCLUDED.score_new_first,
                       score_saved_first = EXCLUDED.score_saved_first, quora_model = EXCLUDED.quora_model,
                       picked = EXCLUDED.picked, gemma_label = EXCLUDED.gemma_label,
                       admin_label = EXCLUDED.admin_label, learned = EXCLUDED.learned""" if update
                       else "DO NOTHING")
        with get_conn() as conn:
            ids = {r["text"]: r["wording_id"] for r in
                   conn.execute("SELECT text, wording_id FROM autofill_wording").fetchall()}
            unknown = sorted({t for r in rows for t in (r["new"], r["saved"]) if t not in ids})
            if unknown:
                raise ValueError("pairs name wordings that are not saved yet: %s" % unknown[:3])
            conn.executemany(
                """INSERT INTO autofill_training
                       (new_wording_id, saved_wording_id, quora_verdict, score_new_first, score_saved_first,
                        quora_model, picked, gemma_label, admin_label, learned)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                   ON CONFLICT (new_wording_id, saved_wording_id) """ + on_conflict,
                [(ids[r["new"]], ids[r["saved"]], r.get("quora") or None, _score(r.get("score_new_first")),
                  _score(r.get("score_saved_first")), r.get("model") or None, r.get("picked") == "yes",
                  r.get("gemma") or None, r.get("admin") or None, r.get("learned") or None) for r in rows])
