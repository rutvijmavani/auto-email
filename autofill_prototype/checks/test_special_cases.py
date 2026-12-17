"""Company-history default "No" (design 4.5) and the saved models, live and the one before (design 6).
Run through run.py (it needs the server's own Python)."""
import os
import sys
import tempfile
import unittest

import data_guard  # noqa: F401  (first: checks never see the real answers)

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")))

import night  # noqa: E402
import tables  # noqa: E402


class CompanyHistoryDefault(unittest.TestCase):
    def store(self, profile):
        store = tables.Store.__new__(tables.Store)   # only the profile is needed
        store.profile = profile
        return store

    def test_no_until_the_user_says_otherwise(self):
        self.assertEqual(self.store({}).value("worked_here_before"), "no")

    def test_the_users_own_value_wins(self):
        self.assertEqual(self.store({"worked_here_before": "yes"}).value("worked_here_before"), "yes")


class SavedModels(unittest.TestCase):
    def test_the_old_live_model_becomes_the_previous_one(self):
        with tempfile.TemporaryDirectory() as folder:
            live = os.path.join(folder, "model")
            os.mkdir(live)
            open(os.path.join(live, "old"), "w").close()
            night.keep_previous(live)
            self.assertFalse(os.path.exists(live))
            self.assertTrue(os.path.exists(os.path.join(live + ".previous", "old")))

    def test_only_one_previous_model_is_kept(self):
        with tempfile.TemporaryDirectory() as folder:
            live = os.path.join(folder, "model")
            for name in ("first", "second"):
                os.mkdir(live)
                open(os.path.join(live, name), "w").close()
                night.keep_previous(live)
            self.assertEqual(os.listdir(live + ".previous"), ["second"])

    def test_nothing_live_leaves_the_previous_model_alone(self):
        with tempfile.TemporaryDirectory() as folder:
            live = os.path.join(folder, "model")
            os.mkdir(live + ".previous")
            night.keep_previous(live)
            self.assertTrue(os.path.isdir(live + ".previous"))


if __name__ == "__main__":
    unittest.main()
