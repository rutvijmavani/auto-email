"""The company name the extension picks from a page's clues.  Run by checks/run.py."""
import json
import os
import subprocess
import unittest

import data_guard  # noqa: F401  (first: checks never see the real answers)

HERE = os.path.dirname(os.path.abspath(__file__))


class CompanyFromClues(unittest.TestCase):
    def test_each_recorded_page(self):
        out = subprocess.run(["node", os.path.join(HERE, "clues_check.js")], capture_output=True, text=True, check=True)
        for case in json.loads(out.stdout):
            with self.subTest(case["name"]):
                self.assertEqual(case["got"], case["expected"])

    def test_each_recorded_title(self):
        out = subprocess.run(["node", os.path.join(HERE, "clues_check.js")], capture_output=True, text=True, check=True)
        for case in json.loads(out.stdout):
            if case.get("expectedTitle") is None:
                continue
            with self.subTest(case["name"]):
                self.assertEqual(case["gotTitle"], case["expectedTitle"])


if __name__ == "__main__":
    unittest.main()
