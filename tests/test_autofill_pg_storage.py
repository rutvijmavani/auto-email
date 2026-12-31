"""
tests/test_autofill_pg_storage.py — the autofill data kept in Postgres (autofill_prototype/pg_storage.py)

  TestSameRulesOnBothStorages — tables.Store gives the same answers on files and on Postgres
  TestPostgresWordings        — new wordings, moved roots, the shared mapping version
  TestLinks                   — link rows written on a join, suspended with the wording, deleted on "Different"
  TestPostgresVectors         — nearest wordings with pgvector (skipped where it is not installed)
  TestPostgresPairs           — pairs written and read back; unknown wordings refused
  TestPostgresProfile         — one profile per user, version goes up only on a change
  TestImportFiles             — the import script copies everything, twice is safe
  TestAutofillSchema          — init_db creates the tables and can run again

Runs only on the test database (tests/_db_guard.py).
"""
import os
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "autofill_prototype"))

from tests.conftest import cleanup_db  # noqa: E402  (pins the test database before db.connection loads)

import tables  # noqa: E402
from db.connection import get_conn  # noqa: E402
from db.schema import init_db  # noqa: E402
from import_to_postgres import import_files  # noqa: E402
from pg_storage import PostgresStorage  # noqa: E402

PROFILE = {"first_name": "Ada", "last_name": "Lovelace", "city": "Austin", "state": "TX", "location": "",
           "q112": "Ada Lovelace", "jobs": [{"company": "Acme"}]}
LEARNED = [{"wording": "Legal Full Name", "root": "q112"}, {"wording": "Full Name", "root": "q147"},
           {"wording": "City", "root": "city"}, {"wording": "Current location", "root": "location"},
           {"wording": "Location", "root": "q96"}]


def make_user():
    with get_conn() as conn:
        return conn.execute(
            """INSERT INTO users (email, name) VALUES ('autofill-test@example.com', 'Autofill Test')
               ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name RETURNING id""").fetchone()["id"]


def file_storage(folder):
    tables.DATA = folder
    tables.LEARNED = os.path.join(folder, "learned.csv")
    tables.PAIRS = os.path.join(folder, "pairs.csv")
    tables.LINKS = os.path.join(folder, "links.csv")
    return tables.FileStorage()


def not_yet_there(storage, rows):
    """How many of these wordings the table does not hold yet (the starting wordings of 4.1 may be some)."""
    have = {r["wording"] for r in storage.read_learned()}
    return len([r for r in rows if r["wording"] not in have])


def seed(storage):
    storage.write_profile(dict(PROFILE))
    storage.write_learned([dict(r) for r in LEARNED])


class StorageCase(unittest.TestCase):
    def setUp(self):
        cleanup_db()
        init_db()
        self.user = make_user()
        self.folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.folder, True)
        self.saved = (tables.DATA, tables.LEARNED, tables.PAIRS, tables.LINKS)
        self.addCleanup(lambda: (setattr(tables, "DATA", self.saved[0]), setattr(tables, "LEARNED", self.saved[1]),
                                 setattr(tables, "PAIRS", self.saved[2]),
                                 setattr(tables, "LINKS", self.saved[3])))
        self.pg = PostgresStorage(self.user)
        self.files = file_storage(self.folder)


class TestSameRulesOnBothStorages(StorageCase):
    def outcome(self, storage):
        seed(storage)
        store = tables.Store(storage)
        said = [store.join("Full Name", "Legal Full Name"), store.join("Location", "Current location")]
        store = tables.Store(storage)  # join works on the saved data, so read it again
        return (said, store.value(store.root_of["full name"]), store.value(store.root_of["location"]),
                store.root_of["full name"], store.root_of["location"],
                sorted(store.fields & set(PROFILE) | {r["root"] for r in LEARNED} & store.fields))   # not the starting wordings only the database holds

    def test_join_gives_the_same_result(self):
        self.assertEqual(self.outcome(self.files), self.outcome(self.pg))

    def test_two_profile_fields_are_not_joined_on_either(self):
        for storage in (self.files, self.pg):
            seed(storage)
            self.assertIn("not joined", tables.Store(storage).join("City", "Current location"))

    def test_split_gives_the_same_result(self):
        results = []
        for storage in (self.files, self.pg):
            seed(storage)
            tables.Store(storage).join("Full Name", "Legal Full Name")
            store = tables.Store(storage)
            note = store.split("Full Name", "Legal Full Name")
            store = tables.Store(storage)
            results.append((note, store.root_of["full name"] != store.root_of["legal full name"]))
        self.assertEqual(results[0], results[1])

    def test_set_value_is_kept(self):
        seed(self.pg)
        store = tables.Store(self.pg)
        store.set_value("q147", "Ada L.")
        self.assertEqual(tables.Store(self.pg).value("q147"), "Ada L.")


class TestValueRemembersItsOrigin(StorageCase):
    """Design 4.2 / 11.4: an answer remembers the wording that wrote it and the value it replaced."""
    ROOTS = [{"wording": "Need sponsorship?", "root": "q7"}, {"wording": "Visa help needed?", "root": "q7"}]

    def start(self, storage, new="Visa help needed?", saved="Need sponsorship?"):
        storage.write_profile({"q7": "Yes"})
        storage.write_learned([dict(r) for r in self.ROOTS])
        storage.add_link(new, saved)       # `new` was joined to `saved`; the split-off side is `new`
        store = tables.Store(storage)
        store.set_value("q7", "No", "Visa help needed?")      # the user typed No on the second wording
        return tables.Store(storage)

    def test_split_gives_the_old_group_its_value_back_on_both_storages(self):
        for storage in (self.files, self.pg):
            store = self.start(storage)
            self.assertEqual(store.origins["q7"], {"written_by": "Visa help needed?", "previous": "Yes"})
            note = store.split("Visa help needed?", "Need sponsorship?")
            self.assertIn("moved with it", note)
            after = tables.Store(storage)
            self.assertEqual(after.value("q7"), "Yes")
            self.assertEqual(after.value(after.root_of["visa help needed?"]), "No")
            self.assertNotEqual(after.root_of["visa help needed?"], "q7")
            self.assertNotIn("q7", after.origins)

    def test_without_an_earlier_value_the_old_group_is_blank(self):
        storage = self.pg
        storage.write_learned([dict(r) for r in self.ROOTS])
        storage.add_link("Visa help needed?", "Need sponsorship?")
        store = tables.Store(storage)
        store.set_value("q7", "No", "Visa help needed?")
        note = tables.Store(storage).split("Visa help needed?", "Need sponsorship?")
        self.assertIn("blank", note)
        self.assertEqual(tables.Store(storage).value("q7"), "")

    def test_splitting_another_wording_leaves_the_value_alone(self):
        store = self.start(self.pg, new="Need sponsorship?", saved="Visa help needed?")
        self.assertEqual(store.split("Need sponsorship?", "Visa help needed?"), "separated")
        self.assertEqual(tables.Store(self.pg).value("q7"), "No")

    def test_database_keeps_the_layout_of_the_design(self):
        self.start(self.pg)
        with get_conn() as conn:
            column = conn.execute("SELECT profile FROM autofill_profile WHERE user_id = %s", (self.user,)).fetchone()["profile"]
            wording_id = conn.execute("SELECT wording_id FROM autofill_wording WHERE text = 'Visa help needed?'").fetchone()["wording_id"]
        self.assertEqual(column["q7"], {"value": "No", "previous": "Yes", "written_by": wording_id})

    def test_a_value_set_without_a_wording_remembers_nothing(self):
        store = self.start(self.pg)
        store.set_value("q7", "Maybe")
        self.assertNotIn("q7", tables.Store(self.pg).origins)


class TestSeededWordings(StorageCase):
    """Design 4.1: the basic profile roots start with a few wordings each."""
    def test_every_seed_is_in_the_table_with_its_root(self):
        from db.autofill_seed import SEED_WORDINGS
        with get_conn() as conn:
            have = {r["text"]: r["root_id"] for r in conn.execute("SELECT text, root_id FROM autofill_wording")}
        for root, texts in SEED_WORDINGS.items():
            for text in texts:
                self.assertEqual(have.get(text), root)

    def test_running_init_db_again_adds_nothing_and_keeps_a_changed_root(self):
        with get_conn() as conn:
            conn.execute("UPDATE autofill_wording SET root_id = 'q9' WHERE text = 'Given name'")
            before = conn.execute("SELECT count(*) AS n FROM autofill_wording").fetchone()["n"]
        init_db()
        with get_conn() as conn:
            self.assertEqual(conn.execute("SELECT count(*) AS n FROM autofill_wording").fetchone()["n"], before)
            self.assertEqual(conn.execute("SELECT root_id FROM autofill_wording WHERE text = 'Given name'").fetchone()["root_id"], "q9")


class TestPostgresWordings(StorageCase):
    def version(self):
        with get_conn() as conn:
            return conn.execute("SELECT version FROM autofill_mapping_version WHERE id = 1").fetchone()["version"]

    def test_new_wordings_do_not_raise_the_version(self):
        before = self.version()
        expected = len(self.pg.read_learned()) + not_yet_there(self.pg, LEARNED)   # starting wordings of 4.1 stay
        self.pg.write_learned([dict(r) for r in LEARNED])
        self.assertEqual(self.version(), before)
        self.assertEqual(len(self.pg.read_learned()), expected)

    def test_moved_root_raises_the_version_once_and_stamps_only_that_row(self):
        self.pg.write_learned([dict(r) for r in LEARNED])
        before = self.version()
        rows = [dict(r) for r in LEARNED]
        rows[1]["root"] = "q112"
        rows[4]["root"] = "location"
        self.pg.write_learned(rows)
        self.assertEqual(self.version(), before + 1)
        with get_conn() as conn:
            stamped = {r["text"]: r["changed_version"] for r in
                       conn.execute("SELECT text, changed_version FROM autofill_wording").fetchall()}
        self.assertEqual(stamped["Full Name"], before + 1)
        self.assertEqual(stamped["Location"], before + 1)
        self.assertEqual(stamped["City"], 0)

    def test_writing_the_same_rows_again_changes_nothing(self):
        self.pg.write_learned([dict(r) for r in LEARNED])
        before = self.version()
        self.pg.write_learned([dict(r) for r in LEARNED])
        self.assertEqual(self.version(), before)

    def test_a_write_never_deletes_a_wording(self):
        expected = len(self.pg.read_learned()) + not_yet_there(self.pg, LEARNED)
        self.pg.write_learned([dict(r) for r in LEARNED])
        self.pg.write_learned([dict(LEARNED[0])])
        self.assertEqual(len(self.pg.read_learned()), expected)


class TestLinks(StorageCase):
    """11.3: a row says who was joined to whom, its status follows the wording, "Different" deletes only that link."""

    def links(self):
        with get_conn() as conn:
            return [(r["new"], r["saved"], r["status"]) for r in conn.execute(
                """SELECT n.text AS new, s.text AS saved, l.status FROM autofill_link l
                   JOIN autofill_wording n ON n.wording_id = l.new_wording_id
                   JOIN autofill_wording s ON s.wording_id = l.saved_wording_id ORDER BY 1, 2""").fetchall()]

    def setUp(self):
        super().setUp()
        seed(self.pg)
        tables.Store(self.pg).join("Full Name", "Legal Full Name")

    def test_the_admin_joining_two_questions_writes_one_link(self):
        self.assertEqual(self.links(), [("Full Name", "Legal Full Name", "in use")])

    def test_joining_again_adds_nothing(self):
        tables.Store(self.pg).join("Full Name", "Legal Full Name")
        self.assertEqual(len(self.links()), 1)

    def test_suspending_and_restoring_follow_the_wording(self):
        self.pg.set_suspended("Full Name", True)
        self.assertEqual(self.links()[0][2], "suspended")
        self.pg.set_suspended("Full Name", False)
        self.assertEqual(self.links()[0][2], "in use")

    def test_different_deletes_only_that_link_and_the_training_row_stays(self):
        with get_conn() as conn:
            ids = {r["text"]: r["wording_id"] for r in conn.execute("SELECT text, wording_id FROM autofill_wording")}
        self.pg.write_pairs([{"new": "Full Name", "saved": "Legal Full Name", "score_new_first": "0.9",
                              "score_saved_first": "0.9", "quora": "same", "model": "m", "picked": "yes"}])
        tables.Store(self.pg).split("Full Name", "Legal Full Name")
        self.assertEqual(self.links(), [])
        with get_conn() as conn:
            kept = conn.execute("SELECT count(*) AS n FROM autofill_training WHERE new_wording_id = %s",
                                (ids["Full Name"],)).fetchone()["n"]
        self.assertEqual(kept, 1)

    def test_files_keep_the_same_links_as_the_database(self):
        seed(self.files)
        tables.Store(self.files).join("Full Name", "Legal Full Name")
        self.assertEqual(self.files.read_links(), [("Full Name", "Legal Full Name")])
        self.assertEqual(self.pg.read_links(), self.files.read_links())
        tables.Store(self.files).split("Full Name", "Legal Full Name")
        self.assertEqual(self.files.read_links(), [])


class TestWordingMonitorOnBothStorages(StorageCase):
    """The wording monitor (design 4.3) gives the same result on files and on Postgres."""

    def setUp(self):
        super().setUp()
        self.saved_monitor = tables.MONITOR
        self.addCleanup(lambda: setattr(tables, "MONITOR", self.saved_monitor))
        tables.MONITOR = os.path.join(self.folder, "monitor.csv")
        self.files = tables.FileStorage()

    def run_flow(self, storage):
        import monitor
        import monitor_settings as settings
        limits = (settings.MIN_APPEARANCES, settings.MIN_USERS)
        settings.MIN_APPEARANCES, settings.MIN_USERS = 1, 1
        self.addCleanup(lambda: (setattr(settings, "MIN_APPEARANCES", limits[0]),
                                 setattr(settings, "MIN_USERS", limits[1])))
        seed(storage)
        store = tables.Store(storage)
        store.join("Full Name", "Legal Full Name")
        store = tables.Store(storage)
        event = {"wording": "Full Name", "changed": True, "from": "Ada", "to": "Ada L.", "method": "nli"}
        first = monitor.record(store, [event])
        rows = [(r["wording"], r["appearances"], r["changes"], r["last_from"], r["last_to"], r["last_method"])
                for r in storage.read_monitor()]
        suspended = sorted(tables.Store(storage).suspended)
        again = monitor.record(tables.Store(storage), [event])
        note = monitor.decide(tables.Store(storage), "Full Name", "different")
        after = tables.Store(storage)
        return (first, rows, suspended, again, note, sorted(after.suspended), storage.read_monitor(),
                after.root_of["full name"] != after.root_of["legal full name"])

    def test_same_flow_gives_the_same_result(self):
        files, pg = self.run_flow(self.files), self.run_flow(self.pg)
        self.assertEqual(files, pg)
        self.assertEqual(pg[0], ["Full Name"])
        self.assertEqual(pg[2], ["full name"])
        self.assertEqual(pg[4], "separated")
        self.assertEqual(pg[5:], ([], [], True))

    def test_suspending_raises_the_mapping_version(self):
        self.pg.write_learned([dict(r) for r in LEARNED])
        with get_conn() as conn:
            before = conn.execute("SELECT version FROM autofill_mapping_version WHERE id = 1").fetchone()["version"]
        self.pg.set_suspended("Full Name", True)
        with get_conn() as conn:
            after = conn.execute("SELECT version FROM autofill_mapping_version WHERE id = 1").fetchone()["version"]
        self.assertEqual(after, before + 1)
        self.assertEqual([r["suspended"] for r in self.pg.read_learned() if r["wording"] == "Full Name"], ["yes"])

    def test_counts_of_two_users_stay_apart(self):
        self.pg.write_learned([dict(r) for r in LEARNED])
        with get_conn() as conn:
            other = conn.execute("""INSERT INTO users (email, name) VALUES ('autofill-test2@example.com', 'Two')
                                    ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name RETURNING id""").fetchone()["id"]
        PostgresStorage(other).write_learned([dict(r) for r in LEARNED])
        event = {"wording": "City", "changed": False, "from": "Austin", "to": "Austin", "method": ""}
        self.pg.count_monitor([event])
        PostgresStorage(other).count_monitor([event, event])
        counts = sorted(r["appearances"] for r in self.pg.read_monitor())
        self.assertEqual(counts, [1, 2])


class TestPostgresVectors(StorageCase):
    """Nearest-wording search with pgvector (design 4.2). Skipped where pgvector is not installed."""

    def setUp(self):
        super().setUp()
        from db.schema_autofill import add_embedding_column
        with get_conn() as conn:
            if not add_embedding_column(conn.cursor(), 3):
                self.skipTest("pgvector is not installed on this database server")
        self.addCleanup(self.drop_column)
        self.pg.write_learned([{"wording": w, "root": r} for w, r in
                               [("North", "n"), ("Near north", "n2"), ("East", "e"), ("Up", "u")]])

    @staticmethod
    def drop_column():
        with get_conn() as conn:
            conn.execute("DROP INDEX IF EXISTS idx_autofill_wording_embedding")
            conn.execute("ALTER TABLE autofill_wording DROP COLUMN IF EXISTS embedding")

    def vectors(self):
        return {"North": [1.0, 0.0, 0.0], "Near north": [0.9, 0.1, 0.0], "East": [0.0, 1.0, 0.0],
                "Up": [0.0, 0.0, 1.0]}

    def test_has_vectors_is_true_when_the_column_exists(self):
        self.assertTrue(self.pg.has_vectors())

    def test_every_wording_starts_without_a_vector_and_gets_one(self):
        self.assertEqual(sorted(self.pg.wordings_without_vector()), ["East", "Near north", "North", "Up"])
        self.pg.save_vectors(self.vectors())
        self.assertEqual(self.pg.wordings_without_vector(), [])

    def test_nearest_is_ordered_by_meaning_and_skips_the_question(self):
        self.pg.save_vectors(self.vectors())
        self.assertEqual(self.pg.nearest([1.0, 0.05, 0.0], 3, "North"), ["Near north", "East", "Up"])
        self.assertEqual(self.pg.nearest([1.0, 0.05, 0.0], 1, "north"), ["Near north"])   # the exclusion ignores case

    def test_equal_distances_come_back_in_the_order_the_wordings_were_added(self):
        order = ["North", "Near north", "East", "Up"]   # the wordings setUp added, in that order
        self.pg.save_vectors({w: [0.0, 1.0, 0.0] for w in order})   # every wording the same distance away
        for _ in range(3):
            self.assertEqual(self.pg.nearest([0.0, 1.0, 0.0], len(order), "nothing"), order)

    def test_a_wording_without_a_vector_is_never_returned(self):
        self.pg.save_vectors({"North": [1.0, 0.0, 0.0]})
        self.assertEqual(self.pg.nearest([1.0, 0.0, 0.0], 5, "nothing"), ["North"])

    def test_saving_vectors_does_not_raise_the_mapping_version(self):
        with get_conn() as conn:
            before = conn.execute("SELECT version FROM autofill_mapping_version WHERE id = 1").fetchone()["version"]
        self.pg.save_vectors(self.vectors())
        with get_conn() as conn:
            after = conn.execute("SELECT version FROM autofill_mapping_version WHERE id = 1").fetchone()["version"]
        self.assertEqual(before, after)

    def test_database_index_gives_the_same_order_as_memory(self):
        import numpy as np
        import vector_search
        vectors = self.vectors()
        vectors["Question"] = [1.0, 0.05, 0.0]

        def embed(texts):
            return np.array([vectors[t] for t in texts])

        store = tables.Store(self.pg)
        database = vector_search.DatabaseIndex(self.pg, embed)
        database.sync()
        memory = vector_search.MemoryIndex(store, embed)
        memory.store.texts["question"] = "Question"
        self.assertEqual(list(database.nearest("Question")), list(memory.nearest("Question")))


class TestPostgresPairs(StorageCase):
    def setUp(self):
        super().setUp()
        self.pg.write_learned([dict(r) for r in LEARNED])

    def row(self, **kw):
        base = {"new": "Full Name", "saved": "Legal Full Name", "score_new_first": "0.410", "score_saved_first": "",
                "quora": "different", "model": "m_quora_2b", "picked": "", "gemma": "", "admin": "", "learned": ""}
        base.update(kw)
        return base

    def test_round_trip(self):
        rows = [self.row(), self.row(new="Location", saved="City", score_new_first="0.912",
                                     score_saved_first="0.880", quora="same", picked="yes", gemma="same")]
        self.pg.write_pairs(rows)
        self.assertEqual(sorted(self.pg.read_pairs(), key=lambda r: r["new"]), sorted(rows, key=lambda r: r["new"]))

    def test_same_as_the_file_storage(self):
        rows = [self.row(), self.row(new="Location", saved="City", quora="same", picked="yes", admin="same")]
        seed(self.files)
        self.files.write_pairs(rows)
        self.pg.write_pairs(rows)
        key = lambda r: (r["new"], r["saved"])  # noqa: E731
        self.assertEqual(sorted(self.pg.read_pairs(), key=key), sorted(self.files.read_pairs(), key=key))

    def test_a_label_added_later_updates_the_row(self):
        self.pg.write_pairs([self.row()])
        self.pg.write_pairs([self.row(gemma="same", admin="different")])
        rows = self.pg.read_pairs()
        self.assertEqual(len(rows), 1)
        self.assertEqual((rows[0]["gemma"], rows[0]["admin"]), ("same", "different"))

    def test_unknown_wording_is_refused(self):
        with self.assertRaises(ValueError):
            self.pg.write_pairs([self.row(new="A question nobody saved")])


class TestPostgresProfile(StorageCase):
    def version(self):
        with get_conn() as conn:
            return conn.execute("SELECT version FROM autofill_profile WHERE user_id = %s", (self.user,)
                                ).fetchone()["version"]

    def test_empty_when_there_is_none(self):
        self.assertEqual(self.pg.read_profile(), {})

    def test_round_trip_keeps_lists_and_unicode(self):
        profile = dict(PROFILE, first_name="Zoë")
        self.pg.write_profile(profile)
        self.assertEqual(self.pg.read_profile(), profile)

    def test_version_goes_up_only_on_a_change(self):
        self.pg.write_profile(dict(PROFILE))
        first = self.version()
        self.pg.write_profile(dict(PROFILE))
        self.assertEqual(self.version(), first)
        self.pg.write_profile(dict(PROFILE, city="Boston"))
        self.assertEqual(self.version(), first + 1)

    def test_each_user_has_their_own_profile(self):
        with get_conn() as conn:
            other = conn.execute(
                """INSERT INTO users (email, name) VALUES ('autofill-test-2@example.com', 'Other')
                   ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name RETURNING id""").fetchone()["id"]
        self.pg.write_profile({"first_name": "Ada"})
        PostgresStorage(other).write_profile({"first_name": "Bo"})
        self.assertEqual(self.pg.read_profile()["first_name"], "Ada")
        self.assertEqual(PostgresStorage(other).read_profile()["first_name"], "Bo")


class TestImportFiles(StorageCase):
    def fill_files(self):
        seed(self.files)
        self.files.write_pairs([{"new": "Full Name", "saved": "Legal Full Name", "score_new_first": "0.410",
                                 "score_saved_first": "", "quora": "different", "model": "m", "picked": "",
                                 "gemma": "", "admin": "", "learned": ""}])
        self.files.add_link("Full Name", "Legal Full Name")

    def test_everything_arrives_and_a_second_run_changes_nothing(self):
        self.fill_files()
        total = len(self.pg.read_learned()) + not_yet_there(self.pg, LEARNED)   # starting wordings of 4.1 stay
        first = import_files(self.files, self.pg)
        self.assertEqual(first, {"answers": (len(PROFILE), len(PROFILE)), "wordings": (5, total), "links": (1, 1),
                                 "pairs": (1, 1)})
        self.assertEqual(import_files(self.files, self.pg), first)
        self.assertEqual(self.pg.read_profile(), PROFILE)
        kept = {(r["wording"], r["root"]) for r in self.pg.read_learned()}
        self.assertLessEqual({(r["wording"], r["root"]) for r in self.files.read_learned()}, kept)
        self.assertEqual(self.pg.read_pairs(), self.files.read_pairs())

    def test_a_pair_with_an_unsaved_wording_stops_the_import(self):
        self.fill_files()
        rows = self.files.read_pairs() + [dict(self.files.read_pairs()[0], new="Never saved")]
        self.files.write_pairs(rows)
        with self.assertRaises(ValueError):
            import_files(self.files, self.pg)


class TestAutofillSchema(unittest.TestCase):
    def test_tables_exist_and_init_db_runs_again(self):
        init_db()
        init_db()
        with get_conn() as conn:
            names = {r["table_name"] for r in conn.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_name LIKE 'autofill_%'").fetchall()}
        self.assertEqual(names, {
            "autofill_wording", "autofill_mapping_version", "autofill_link", "autofill_training",
            "autofill_profile", "autofill_resume", "autofill_check_run", "autofill_check_result", "autofill_wording_monitor",
            "autofill_decision", "autofill_decision_candidate", "autofill_fill_log"})


if __name__ == "__main__":
    unittest.main()
