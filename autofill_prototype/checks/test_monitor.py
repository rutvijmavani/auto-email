"""The wording monitor (design 4.3, 11.7) on the CSV files: counting, the trip rule, suspending, the
admin's decision and the email text. The data is made up and lives in a temporary folder.
Run through run.py (it needs the server's own Python).
"""
import os
import sys
import tempfile
import unittest

import data_guard  # noqa: F401  (first: checks never see the real answers)

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")))

# monitor, monitor_report, monitor_settings, profile_file and tables are imported in setUp, not here:
# test_server.py points the data folder at its own temporary folder when it is imported, and
# tables must not be loaded before that.
monitor = monitor_report = settings = profile_file = tables = None

US, CANADA = "Authorized to work in the US?", "Authorized to work in Canada?"


def event(wording, changed=True, was="Yes", now="No", method=""):
    return {"wording": wording, "changed": changed, "from": was, "to": now, "method": method}


def load():
    global monitor, monitor_report, settings, profile_file, tables
    import monitor as m, monitor_report as r, monitor_settings as st, profile_file as pf, tables as t
    monitor, monitor_report, settings, profile_file, tables = m, r, st, pf, t


def row(user, appearances, changes):
    return dict(monitor.zero_row(user, CANADA), appearances=appearances, changes=changes)


class MonitorCheck(unittest.TestCase):
    def setUp(self):
        load()
        self.folder = tempfile.mkdtemp(prefix="autofill-monitor-")
        self.saved = {name: getattr(tables, name) for name in ("DATA", "LEARNED", "PAIRS", "LINKS", "MONITOR")}
        tables.DATA = self.folder
        tables.LEARNED = os.path.join(self.folder, "learned.csv")
        tables.PAIRS = os.path.join(self.folder, "pairs.csv")
        tables.LINKS = os.path.join(self.folder, "links.csv")
        tables.MONITOR = os.path.join(self.folder, "monitor.csv")
        self.names = ("MIN_APPEARANCES", "MIN_USERS", "MAJORITY", "CHANGE_LIMIT", "EXAMPLES")
        self.limits = {name: getattr(settings, name) for name in self.names}   # whatever the environment set
        for name, value in zip(self.names, (1, 1, 0.5, 0.5, 3)):
            setattr(settings, name, value)
        profile_file.write_profile(self.folder, {"q1": "Yes"})
        tables.write(tables.LEARNED, tables.LEARNED_COLS,
                     [{"wording": US, "root": "q1"}, {"wording": CANADA, "root": "q1"}])
        tables.write_pairs([{"new": CANADA, "saved": US, "quora": "same", "picked": "yes", "learned": "trained 1"}])
        self.store = tables.Store()

    def tearDown(self):
        for name, value in self.saved.items():
            setattr(tables, name, value)
        for name, value in self.limits.items():
            setattr(settings, name, value)

    # ---------------------------------------------------------------- counting
    def test_the_wording_that_wrote_the_value_is_counted_too(self):
        got = monitor.events_for(US, CANADA, True, "Yes", "No", "quora")
        self.assertEqual([(e["wording"], e["changed"], e["from"], e["to"]) for e in got],
                         [(US, True, "Yes", "No"), (CANADA, True, "Yes", "No")])

    def test_the_same_wording_or_no_writer_is_one_event(self):
        self.assertEqual(len(monitor.events_for(US, US, False, "Yes", "Yes", "")), 1)
        self.assertEqual(len(monitor.events_for(US, None, False, "Yes", "Yes", "")), 1)

    def test_only_a_change_replaces_the_example(self):
        r = monitor.zero_row("u", CANADA)
        monitor.add_event(r, event(CANADA, True, "Yes", "No", "nli"))
        monitor.add_event(r, event(CANADA, False, "Yes", "Yes"))
        self.assertEqual((r["appearances"], r["changes"], r["last_from"], r["last_to"], r["last_method"]),
                         (2, 1, "Yes", "No", "nli"))

    def test_a_wording_counts_once_per_application(self):
        monitor.record(self.store, [event(US, False), event(US, False)])
        self.assertEqual([(r["appearances"], r["changes"]) for r in self.store.storage.read_monitor()], [(1, 0)])

    def test_a_change_in_any_box_counts_as_changed(self):
        monitor.record(self.store, [event(US, False), event(US, True)])
        self.assertEqual([(r["appearances"], r["changes"]) for r in self.store.storage.read_monitor()], [(1, 1)])

    def test_counts_add_up_across_applications_and_survive_reading_again(self):
        for _ in range(3):
            monitor.record(self.store, [event(US, False)])
        self.assertEqual([(r["appearances"], r["changes"]) for r in tables.Store().storage.read_monitor()], [(3, 0)])

    # ---------------------------------------------------------------- the trip rule
    def test_trip_needs_enough_users_who_disagree(self):
        settings.MIN_APPEARANCES, settings.MIN_USERS = 2, 2
        self.assertFalse(monitor.tripped([row("a", 3, 3), row("b", 3, 0)]))   # one of two disagrees
        self.assertFalse(monitor.tripped([row("a", 3, 3)]))                   # one user is below U
        self.assertTrue(monitor.tripped([row("a", 3, 3), row("b", 2, 2), row("c", 3, 0)]))   # two of three
        self.assertFalse(monitor.tripped([row("a", 1, 1), row("b", 1, 1)]))   # below m appearances: not counted

    def test_users_with_few_appearances_do_not_dilute_the_majority(self):
        settings.MIN_APPEARANCES, settings.MIN_USERS = 2, 2
        self.assertTrue(monitor.tripped([row("a", 2, 2), row("b", 2, 2), row("c", 1, 0), row("d", 1, 0)]))

    # ---------------------------------------------------------------- suspending
    def test_the_wording_that_started_a_root_is_never_suspended(self):
        monitor.record(self.store, [event(US)])
        self.assertEqual(self.store.suspended, set())
        self.assertFalse(self.store.can_suspend(US))

    def test_a_tripped_wording_is_suspended_and_stays_so(self):
        self.assertEqual(monitor.record(self.store, [event(CANADA)]), [CANADA])
        self.assertEqual(tables.Store().suspended, {CANADA.lower()})   # kept in the file
        self.assertEqual(monitor.record(self.store, [event(CANADA)]), [])   # already suspended

    def test_a_wording_that_is_mostly_kept_is_not_suspended(self):
        for _ in range(3):
            monitor.record(self.store, [event(CANADA, False, "Yes", "Yes")])
        self.assertEqual(self.store.suspended, set())

    def test_the_suspended_flag_does_not_disturb_other_columns(self):
        monitor.record(self.store, [event(CANADA)])
        rows = tables.read(tables.LEARNED)
        self.assertEqual([(r["wording"], r["root"], r["suspended"]) for r in rows if r["wording"] in (US, CANADA)],
                         [(US, "q1", ""), (CANADA, "q1", "yes")])

    # ---------------------------------------------------------------- the admin decides
    def suspended_store(self):
        monitor.record(self.store, [event(CANADA, True, "Yes", "No", "nli")])
        return tables.Store()

    def test_same_restores_the_link_and_starts_the_counts_again(self):
        store = self.suspended_store()
        self.assertEqual(monitor.decide(store, CANADA, "same"), "link restored")
        again = tables.Store()
        self.assertEqual((again.suspended, again.root_of[CANADA.lower()]), (set(), "q1"))
        self.assertEqual(again.storage.read_monitor(), [])

    def test_different_gives_it_its_own_blank_answer(self):
        store = self.suspended_store()
        self.assertEqual(monitor.decide(store, CANADA, "different"), "separated")
        again = tables.Store()
        self.assertEqual(again.suspended, set())
        self.assertNotEqual(again.root_of[CANADA.lower()], "q1")
        self.assertEqual(again.value(again.root_of[CANADA.lower()]), "")
        self.assertEqual(again.value("q1"), "Yes")   # the old answer stays where it was
        self.assertEqual(again.storage.read_monitor(), [])

    def test_different_trains_the_pair_quora_matched_as_not_same(self):
        store = self.suspended_store()
        self.assertEqual(monitor.train_not_same(store, CANADA), [US])
        pair = tables.read_pairs()[0]
        self.assertEqual((pair["admin"], pair["learned"], pair["picked"]), ("different", "", "yes"))

    def test_the_decision_itself_trains_the_pair_and_clears_what_was_learned(self):
        monitor.decide(self.suspended_store(), CANADA, "different")
        pair = tables.read_pairs()[0]
        self.assertEqual((pair["admin"], pair["learned"], pair["picked"]), ("different", "", "yes"))

    # ---------------------------------------------------------------- the email text
    def test_the_email_names_the_wording_the_counts_and_an_example(self):
        text = monitor_report.text(monitor_report.entries(self.suspended_store()))
        for part in (CANADA, US, "1 of 1", "changes 1 of 1", '"Yes" -> "No" (picked by nli)'):
            self.assertIn(part, text)

    def test_no_suspended_wording_means_no_entries(self):
        self.assertEqual(monitor_report.entries(self.store), [])


if __name__ == "__main__":
    unittest.main()
