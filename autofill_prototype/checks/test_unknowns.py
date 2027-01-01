"""Page shapes the fill did not understand: kept once, emailed once, never with answers.  Run by checks/run.py."""
import os
import sys
import tempfile
import threading
import time
import unittest

import data_guard  # noqa: F401  (first: checks never see the real answers)

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from unknowns import Unknowns, email_text  # noqa: E402

BODY = {"host": "Jobs.Example.com", "path": "/job/1/apply", "what": "school: no Add", "labels": ["Degree", "School"]}


class Recording(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.dir.name, "unknowns.jsonl")
        self.sent = []
        self.done = threading.Event()
        self.store = Unknowns(self.notify, self.path)

    def tearDown(self):
        self.assertTrue(self.idle(self.store))   # no email worker may still be writing its marker into the deleted folder
        self.dir.cleanup()

    @staticmethod
    def idle(store):
        """No email is under way. Looked at under the store's lock: the worker ends its send and writes its marker
        inside that lock, so once the lock is free and nothing is sending, the marker is on disk."""
        deadline = time.time() + 5
        while time.time() < deadline:
            with store.lock:
                if not store.sending:
                    return True
            time.sleep(0.01)
        return False

    def notify(self, subject, text):
        self.sent.append((subject, text))
        self.done.set()
        return True   # delivered

    def wait_sent(self, store):
        """The email worker of this store has finished (the email went out and its marker is written)."""
        self.assertTrue(self.done.wait(5))
        self.assertTrue(self.idle(store))

    def test_new_shape_is_kept_and_emailed(self):
        self.assertTrue(self.store.record(BODY))
        self.assertTrue(self.done.wait(5))
        self.assertIn("jobs.example.com", self.sent[0][0])
        self.assertIn("Degree, School", self.sent[0][1])

    def test_same_shape_on_another_job_page_is_not_repeated(self):
        self.store.record(BODY)
        self.wait_sent(self.store)
        self.assertFalse(self.store.record({**BODY, "path": "/job/2/apply", "labels": ["School", "Degree"]}))
        self.wait_sent(self.store)
        self.assertEqual(len(self.sent), 1)

    def test_remembered_after_restart(self):
        self.store.record(BODY)
        self.wait_sent(self.store)
        again = Unknowns(self.notify, self.path)
        self.assertFalse(again.record(BODY))
        self.wait_sent(again)
        self.assertEqual(len(self.sent), 1)

    def test_another_shape_is_new(self):
        self.store.record(BODY)
        self.assertTrue(self.store.record({**BODY, "labels": ["Employer"]}))

    def test_structure_and_problems_are_kept_and_in_the_email(self):
        body = {**BODY, "problems": [{"label": "Degree", "problem": 'no option like ""'}],
                "structure": {"url": "https://x/y", "boxes": [{"tag": "input", "type": "text", "label": "School", "required": True,
                                                              "parents": "div<form"}],
                              "buttons": [{"tag": "button", "text": "ADD EDUCATION", "parents": "div"}]}}
        self.store.record(body)
        self.assertTrue(self.done.wait(5))
        text = self.sent[0][1]
        for part in ("Degree: no option like", "School [input/text] required", "ADD EDUCATION"):
            self.assertIn(part, text)
        with open(self.path, encoding="utf-8") as f:
            self.assertIn("ADD EDUCATION", f.read())

    def test_what_the_page_showed_is_kept_and_in_the_email(self):
        evidence = {"box": "input:text/combobox", "open": "true", "busy": "false", "boxCharsNow": 6, "typedChars": 6,
                    "lookups": 3, "emptyLookups": 1, "extra": "dropped",
                    "seen": {"total": 2, "boxChars": 6, "choices": [{"text": "Boston, Suffolk, MA", "is": "first part"},
                                                                       {"text": "Boston College, Suffolk, MA", "is": ""}]}}
        self.store.record({**BODY, "problems": [{"label": "City", "problem": "not found", "evidence": evidence},
                                                 {"label": "Title", "problem": "no answer", "evidence": "junk"}]})
        self.assertTrue(self.done.wait(5))
        text = self.sent[0][1]
        for part in ("the page showed:", "typed 6 chars", "1. Boston, Suffolk, MA [box = first part]", "2. Boston College"):
            self.assertIn(part, text)
        with open(self.path, encoding="utf-8") as f:
            kept = f.read()
        self.assertIn('"typed_chars": 6', kept)
        self.assertNotIn("dropped", kept)

    def test_a_huge_structure_is_not_kept_whole(self):
        self.store.record({**BODY, "structure": {"url": "u", "boxes": [{"label": "x" * 100}] * 2000}})
        with open(self.path, encoding="utf-8") as f:
            self.assertIn("too large", f.read())


if __name__ == "__main__":
    unittest.main()
