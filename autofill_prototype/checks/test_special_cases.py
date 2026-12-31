"""Company-history default "No" (design 4.5). The saved models are checked in test_model_store.py.
Run through run.py (it needs the server's own Python)."""
import os
import sys
import unittest
from unittest import mock

import data_guard  # noqa: F401  (first: checks never see the real answers)

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")))

import tables  # noqa: E402


class CompanyHistoryDefault(unittest.TestCase):
    def store(self, profile):
        store = tables.Store.__new__(tables.Store)   # only the profile is needed
        store.profile = profile
        return store

    @mock.patch.dict(tables.DEFAULTS, {"worked_here_before": "no"}, clear=True)   # not the run's environment
    def test_no_until_the_user_says_otherwise(self):
        self.assertEqual(self.store({}).value("worked_here_before"), "no")

    def test_the_users_own_value_wins(self):
        self.assertEqual(self.store({"worked_here_before": "yes"}).value("worked_here_before"), "yes")


if __name__ == "__main__":
    unittest.main()
