"""The check run counting rules and row (design 11.5) and the nightly mismatch email text (design 6).
Made-up data. Run through run.py (it needs the server's own Python).
"""
import os
import sys
import unittest

import data_guard  # noqa: F401  (first: checks never see the real answers)

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")))

check_run = mismatch_report = tables = None

# (a, b, should be same)
PAIRS = [("a", "b", True), ("c", "d", True), ("e", "f", False), ("g", "h", False)]


def load():
    global check_run, mismatch_report, tables
    import check_run as c, mismatch_report as m, tables as t
    check_run, mismatch_report, tables = c, m, t


class CheckRunCheck(unittest.TestCase):
    def setUp(self):
        load()

    def test_errors_count_wrong_fills_and_misses(self):
        # the first same pair is missed, the second different pair is wrongly filled
        self.assertEqual(check_run.errors([0.2, 0.9, 0.1, 0.8], PAIRS, 0.5), (1, 1))

    def test_worse_model_is_not_used(self):
        self.assertFalse(check_run.decide((0, 2), (1, 0))[0])    # a wrong fill
        self.assertFalse(check_run.decide((0, 2), (0, 3))[0])    # more misses
        self.assertTrue(check_run.decide((0, 2), (0, 2))[0])     # no better, no worse: kept

    def test_mean_change_by_kind(self):
        change, count = check_run.mean_change([0.9, 0.7, 0.2, 0.1], [0.5, 0.5, 0.4, 0.1], PAIRS, True)
        self.assertEqual(count, 2)
        self.assertAlmostEqual(change, 0.3)
        self.assertEqual(check_run.mean_change([], [], [], True), (0.0, 0))

    def test_row_says_what_happened(self):
        # the table itself is tested in tests/test_autofill_check_run.py, on the test database
        live = check_run.make_row("old", "new", PAIRS, (0, 1), (0, 0), 0.1, -0.1, True, "why")
        back = check_run.make_row("old", "new", PAIRS, (0, 1), (2, 0), 0.1, -0.1, False, "why")
        self.assertEqual((live["decision"], live["new_model"]), ("went live", "new"))
        self.assertEqual((back["decision"], back["new_model"]), ("rolled back", "(not used)"))
        self.assertEqual((live["pairs_tested"], live["wrong_fills_new"], back["wrong_fills_new"]), (4, 0, 2))

    def test_result_row_per_pair_tested(self):
        rows = check_run.result_rows(PAIRS, [0.2, 0.9, 0.1, 0.8], [0.9, 0.9, 0.1, 0.1], 0.5,
                                     lambda a, b: ("different roots", "different") if a == "e" else ("same root, direct link", ""))
        self.assertEqual(len(rows), 4)
        self.assertEqual((rows[0]["old_verdict"], rows[0]["new_verdict"]), ("different", "same"))
        self.assertEqual((rows[3]["old_verdict"], rows[3]["new_verdict"]), ("same", "different"))
        self.assertEqual((rows[2]["graph_relation"], rows[2]["gemma_label"]), ("different roots", "different"))
        self.assertEqual((rows[0]["text_1"], rows[0]["text_2"]), ("a", "b"))

    def test_email_lists_both_kinds(self):
        body = mismatch_report.text(
            [{"new": "Q1", "saved": "Q2", "quora_says": "same", "gemma": "different"}],
            [{"a": "Q3", "b": "Q4", "should_be": "same", "model_says": "different",
              "graph": "same root, direct link", "gemma": ""}])
        for expected in ("Quora and Gemma disagree (1)", "Quora: same    Gemma: different",
                         "The last check got these wrong (1)", "Gemma: no label", "same root, direct link"):
            self.assertIn(expected, body)
        self.assertEqual(mismatch_report.text([], []), "")


if __name__ == "__main__":
    unittest.main()
