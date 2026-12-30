"""
tests/test_quota_tpm_wait.py — tpm_wait_seconds waits until enough tokens have expired for the estimate to fit
"""
import os
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from db import quota  # noqa: E402

MODEL = "test-model"
LIMIT = 1000
NOW = 1_000_000.0   # the clock the quota module sees: fixed, so a slow runner cannot change the waits


class TestTpmWait(unittest.TestCase):
    def setUp(self):
        quota._tpm_token_log.pop(MODEL, None)
        patcher = patch.dict(quota.TPM_LIMITS, {MODEL: LIMIT})
        patcher.start()
        self.addCleanup(patcher.stop)
        clock = patch.object(quota.time, "time", return_value=NOW)
        clock.start()
        self.addCleanup(clock.stop)
        self.addCleanup(quota._tpm_token_log.pop, MODEL, None)

    def add(self, age_seconds, tokens):
        quota._tpm_token_log[MODEL].append((NOW - age_seconds, tokens))

    def test_room_now_means_no_wait(self):
        self.add(10, 100)
        self.assertEqual(quota.tpm_wait_seconds(MODEL, 100), 0.0)

    def test_it_waits_for_the_entry_that_frees_enough_room_not_only_the_oldest(self):
        self.add(50, 100)     # expires in ~10s but frees too little
        self.add(30, 100)     # expires in ~30s
        self.add(10, 700)     # expires in ~50s: only when it goes is there room for 300
        wait = quota.tpm_wait_seconds(MODEL, 300)
        self.assertGreater(wait, 49)
        self.assertLess(wait, 51)

    def test_the_first_entry_is_enough_when_it_frees_enough(self):
        self.add(50, 600)
        self.add(10, 400)
        wait = quota.tpm_wait_seconds(MODEL, 100)
        self.assertGreater(wait, 9)
        self.assertLess(wait, 11)

    def test_an_estimate_bigger_than_the_limit_waits_for_an_empty_window(self):
        self.add(50, 100)
        self.add(20, 100)
        wait = quota.tpm_wait_seconds(MODEL, LIMIT + 1)
        self.assertGreater(wait, 39)
        self.assertLess(wait, 41)


if __name__ == "__main__":
    unittest.main()
