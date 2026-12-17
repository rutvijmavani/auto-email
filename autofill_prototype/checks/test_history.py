"""The jobs and schools lists as the page receives them.  Run by checks/run.py."""
import os
import sys
import tempfile
import unittest

import data_guard  # noqa: F401  (first: checks never see the real answers)

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from history import read_history  # noqa: E402
from profile_file import write_profile  # noqa: E402


class HistoryLists(unittest.TestCase):
    def read(self, jobs):
        with tempfile.TemporaryDirectory() as folder:
            write_profile(folder, {"jobs": jobs})
            return read_history(folder)

    def test_dates_as_typed_by_hand(self):
        history = self.read([{"employer": "Initech", "start": "2024-02-15", "end": "Sep-25"},
                             {"employer": "Globex", "start": "6/2022", "end": "Present"}])
        first, second = history["work"]
        self.assertEqual((first["start_year"], first["start_month"], first["start_day"]), ("2024", "2", "15"))
        self.assertEqual((first["end_year"], first["end_month"], first["end_day"]), ("2025", "9", ""))
        self.assertEqual(second["start_month"], "6")
        self.assertNotIn("end_year", second)
        self.assertEqual(history["bad_dates"], [])
        self.assertEqual(history["school"], [])

    def test_a_date_it_cannot_read_is_named_and_left_out(self):
        history = self.read([{"employer": "Initech", "start": "last spring"}, {"employer": ""}])
        self.assertEqual(history["bad_dates"], ["last spring"])
        self.assertEqual(history["work"], [{"employer": "Initech", "current": "yes"}])  # no end date


if __name__ == "__main__":
    unittest.main()
