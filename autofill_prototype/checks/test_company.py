"""Choosing the company among the rules' names with the model's counts.  Run by checks/run.py."""
import os
import sys
import unittest

import data_guard  # noqa: F401  (first: checks never see the real answers)

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from company_pick import about, choose, tally  # noqa: E402


class About(unittest.TestCase):
    def test_same_letters(self):
        self.assertTrue(about("JPMorganChase", "JPMorgan Chase"))

    def test_whole_words_inside(self):
        self.assertTrue(about("The Goldman Sachs Group, Inc", "Goldman Sachs"))

    def test_part_of_a_word_is_not(self):
        self.assertFalse(about("Ramp", "Trampoline Inc"))


class Tally(unittest.TestCase):
    def test_each_candidate_gets_its_count_in_the_rules_order(self):
        counts = {"Goldman Sachs": 2, "The Goldman Sachs Group": 1}
        self.assertEqual(tally(["Benefits", "Goldman Sachs"], counts),
                         [{"name": "Benefits", "model_count": 0}, {"name": "Goldman Sachs", "model_count": 3}])

    def test_no_candidates_lists_the_models_own_names(self):
        self.assertEqual(tally([], {"Capital One": 4, "Visa": 1}),
                         [{"name": "Capital One", "model_count": 4}, {"name": "Visa", "model_count": 1}])

    def test_nothing_at_all(self):
        self.assertEqual(tally([], {}), [])


class Choose(unittest.TestCase):
    def test_most_found_candidate_wins(self):
        counts = {"Chase UK": 2, "JP Morgan Chase": 5, "JPMorgan Chase": 3}
        self.assertEqual(choose(["JPMorgan Chase", "Chase UK"], counts, []), ("JPMorgan Chase", "candidate"))

    def test_rules_name_wins_though_another_name_is_found_more(self):
        self.assertEqual(choose(["Acme"], {"Other Co": 9, "Acme": 1}, [])[0], "Acme")

    def test_tie_goes_to_the_earlier_candidate(self):
        self.assertEqual(choose(["A Corp", "B Corp"], {"A Corp": 1, "B Corp": 1}, [])[0], "A Corp")

    def test_a_name_holding_another_counts_for_both(self):
        counts = {"Goldman Sachs": 2, "The Goldman Sachs Group": 1}
        self.assertEqual(choose(["Benefits", "Goldman Sachs"], counts, [])[0], "Goldman Sachs")

    def test_nothing_found_takes_the_first_candidate(self):
        self.assertEqual(choose(["A Corp", "B Corp"], {}, [])[0], "A Corp")

    def test_no_candidates_takes_the_model_top(self):
        self.assertEqual(choose([], {"Capital One": 4, "Visa": 1}, []), ("Capital One", "model"))

    def test_no_candidates_skips_a_job_title(self):
        self.assertEqual(choose([], {"Data Analyst": 4, "Visa": 1}, ["Data Analyst"]), ("Visa", "model"))

    def test_nothing_at_all(self):
        self.assertEqual(choose([], {}, []), ("", "none"))

    def test_hint_gives_way_to_the_models_shorter_name(self):
        counts = {"AI": 1, "C3 Code": 1, "C3 AI": 5, "Greenhouse": 1}
        self.assertEqual(choose(["C3 AI Ascend Internship Program: Summer 2027"], counts, [], hint=True), ("C3 AI", "model"))

    def test_hint_stays_when_the_models_name_is_about_something_else(self):
        self.assertEqual(choose(["Acme Cloud Platform"], {"Greenhouse": 4}, [], hint=True), ("Acme Cloud Platform", "candidate"))

    def test_hint_stays_when_the_model_found_nothing(self):
        self.assertEqual(choose(["Acme"], {}, [], hint=True), ("Acme", "candidate"))

    def test_hint_keeps_a_whole_name_the_model_also_found_most(self):
        counts = {"Acme Cloud Platform": 4, "Acme Cloud": 1}
        self.assertEqual(choose(["Acme Cloud Platform"], counts, [], hint=True), ("Acme Cloud Platform", "model"))


if __name__ == "__main__":
    unittest.main()
