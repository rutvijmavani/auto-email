"""
tests/test_autofill_check_run.py — the check run table (db/autofill_check_run.py, design 11.5)

  TestCheckRunTable — one row per night (11.5) and one row per pair tested (11.6); old pair rows are cleaned
"""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from tests.conftest import cleanup_db  # noqa: E402  (pins the test database before db.connection loads)

from db import autofill_check_run  # noqa: E402
from db.connection import get_conn  # noqa: E402
from db.schema import init_db  # noqa: E402

ROW = {"old_model": "v1", "new_model": "trained", "pairs_tested": 40, "wrong_fills_old": 0, "wrong_fills_new": 0,
       "misses_old": 5, "misses_new": 3, "same_score_change": 0.12, "different_score_change": -0.04,
       "decision": "went live", "reason": "no wrong fill and no more misses (3 against 5)"}


class TestCheckRunTable(unittest.TestCase):
    def setUp(self):
        init_db()
        cleanup_db()

    def tearDown(self):
        cleanup_db()

    def test_rows_are_numbered_and_kept(self):
        first = autofill_check_run.save(ROW)
        second = autofill_check_run.save({**ROW, "new_model": "(not used)", "decision": "rolled back"})
        self.assertGreater(second, first)
        kept = autofill_check_run.get(first)
        self.assertEqual((kept["decision"], kept["pairs_tested"], kept["misses_new"]), ("went live", 40, 3))
        self.assertAlmostEqual(kept["same_score_change"], 0.12, places=5)
        self.assertEqual(autofill_check_run.get(second)["decision"], "rolled back")
        self.assertIsNotNone(kept["run_date"])

    def add_wordings(self, *texts):
        with get_conn() as conn:
            for t in texts:
                conn.execute("INSERT INTO autofill_wording (text, root_id) VALUES (%s, 1)", (t,))

    def result(self, a, b, relation="same root, direct link", label=""):
        return {"text_1": a, "text_2": b, "graph_relation": relation, "old_verdict": "different",
                "new_verdict": "same", "gemma_label": label}

    def test_pair_rows_are_kept_with_both_verdicts(self):
        self.add_wordings("Q one", "Q two", "Q three")
        run = autofill_check_run.save(ROW)
        written, left_out = autofill_check_run.save_results(run, [
            self.result("Q two", "Q one", label="same"), self.result("Q one", "Q three", "different roots")])
        self.assertEqual((written, left_out), (2, 0))
        rows = autofill_check_run.results_of(run)
        self.assertEqual(len(rows), 2)
        self.assertLess(rows[0]["wording_id_1"], rows[0]["wording_id_2"])
        self.assertEqual({r["gemma_label"] for r in rows}, {"same", None})
        self.assertEqual((rows[0]["old_verdict"], rows[0]["new_verdict"]), ("different", "same"))

    def test_pair_with_unknown_question_is_left_out_and_counted(self):
        self.add_wordings("Q one", "Q two")
        run = autofill_check_run.save(ROW)
        written, left_out = autofill_check_run.save_results(run, [
            self.result("Q one", "Q two"), self.result("Q one", "not stored"), self.result("Q one", "Q one")])
        self.assertEqual((written, left_out), (1, 2))

    def test_old_pair_rows_are_cleaned_but_the_run_stays(self):
        self.add_wordings("Q one", "Q two")
        old, new = autofill_check_run.save(ROW), autofill_check_run.save(ROW)
        for run in (old, new):
            autofill_check_run.save_results(run, [self.result("Q one", "Q two")])
        with get_conn() as conn:
            conn.execute("UPDATE autofill_check_run SET run_date = now() - interval '100 days' WHERE run_id = %s", (old,))
        self.assertEqual(autofill_check_run.clean_old(90), 1)
        self.assertEqual(autofill_check_run.results_of(old), [])
        self.assertEqual(len(autofill_check_run.results_of(new)), 1)
        self.assertIsNotNone(autofill_check_run.get(old))

    def test_unknown_decision_is_refused(self):
        with self.assertRaises(Exception):
            autofill_check_run.save({**ROW, "decision": "maybe"})

    def test_missing_run_is_none(self):
        self.assertIsNone(autofill_check_run.get(-1))


if __name__ == "__main__":
    unittest.main()
