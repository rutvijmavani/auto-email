"""Derived slots (design 4.2): worked out from the jobs and schools lists, never saved from a form."""
import os
import shutil
import sys
import tempfile
import unittest

import data_guard  # noqa: F401  (first: checks never see the real answers)

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")))

import derived  # noqa: E402
import derived_settings  # noqa: E402
import profile_file  # noqa: E402
import tables  # noqa: E402

JOBS = [{"employer": "Initech", "title": "Lead", "start": "2024-02"},
        {"employer": "Acme", "title": "Engineer", "start": "2020-01"}, {"employer": "", "title": ""}]
SCHOOLS = [{"school": "A", "degree": "B.S. Computer Science"}, {"school": "B", "degree": "MBA"},
           {"school": "C", "degree": "Diploma"}]
LEVELS = "highschool|high school|diploma|ged,associate|aa|as|aas,bachelor|bachelors|bs|ba|bsc|btech|be,master|masters|ms|ma|msc|mba|mtech|me,doctor|doctorate|phd|dphil|md|jd"


def pin_degree_levels(case):
    """The tests run on a fixed list of degree levels, whatever AUTOFILL_DEGREE_LEVELS says."""
    case.addCleanup(setattr, derived_settings, "DEGREE_LEVELS", derived_settings.DEGREE_LEVELS)
    derived_settings.DEGREE_LEVELS = LEVELS


class DerivedValues(unittest.TestCase):
    def setUp(self):
        pin_degree_levels(self)

    def test_values_come_from_the_lists(self):
        got = derived.compute({"jobs": JOBS, "schools": SCHOOLS})
        self.assertEqual(got["derived_latest_company"], "Initech")
        self.assertEqual(got["derived_latest_title"], "Lead")
        self.assertEqual(got["derived_job_count"], "2")      # the empty entry is not a job
        self.assertEqual(got["derived_highest_degree"], "MBA")

    def test_a_row_of_empty_cells_is_not_a_job(self):
        got = derived.compute({"jobs": [{"employer": None, "title": None}, {"employer": "Acme", "title": None}]})
        self.assertEqual(got["derived_job_count"], "1")
        self.assertEqual(got["derived_latest_company"], "Acme")

    def test_dots_and_case_do_not_matter(self):
        self.assertEqual(derived.compute({"schools": [{"degree": "b.s."}, {"degree": "High School"}]})
                         ["derived_highest_degree"], "b.s.")
        # a degree that is only "High School" still counts (two words, one alias)
        self.assertEqual(derived.compute({"schools": [{"degree": "High School"}]})["derived_highest_degree"],
                         "High School")

    def test_no_lists_gives_blank_and_zero(self):
        got = derived.compute({})
        self.assertEqual((got["derived_latest_company"], got["derived_job_count"], got["derived_highest_degree"]),
                         ("", "0", ""))


class DerivedInTheStore(unittest.TestCase):
    def setUp(self):
        pin_degree_levels(self)
        self.folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.folder, True)
        self.saved = tables.DATA
        self.addCleanup(setattr, tables, "DATA", self.saved)
        tables.DATA = self.folder
        profile_file.write_profile(self.folder, {"jobs": JOBS, "schools": SCHOOLS})

    def test_store_serves_the_value(self):
        self.assertEqual(tables.Store(tables.FileStorage()).value("derived_latest_company"), "Initech")

    def test_a_value_typed_on_a_form_is_not_saved(self):
        store = tables.Store(tables.FileStorage())
        store.set_value("derived_latest_company", "Typed Inc", "Current employer")
        self.assertEqual(store.value("derived_latest_company"), "Initech")   # at once, not only after a reload
        self.assertNotIn("derived_latest_company", profile_file.read_profile(self.folder))
        self.assertEqual(tables.Store(tables.FileStorage()).value("derived_latest_company"), "Initech")

    def test_a_change_in_the_list_shows_at_once(self):
        profile_file.write_profile(self.folder, {"jobs": [{"employer": "NewCo", "title": "CTO"}]})
        self.assertEqual(tables.Store(tables.FileStorage()).value("derived_latest_company"), "NewCo")


if __name__ == "__main__":
    unittest.main()
