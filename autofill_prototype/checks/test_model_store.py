"""The candidate slot, the live model and the learned stamps (design 6). Made-up data, no real model."""
import os
import shutil
import sys
import unittest

import data_guard  # noqa: F401  (first: checks never see the real answers)

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")))

model_store = tables = None


class FakeModel:
    def __init__(self, text):
        self.text = text

    def save_pretrained(self, folder):
        os.makedirs(folder)
        with open(os.path.join(folder, "weights.txt"), "w") as f:
            f.write(self.text)


def weights(folder):
    with open(os.path.join(folder, "weights.txt")) as f:
        return f.read()


def learned():
    return {r["new"]: r["learned"] for r in tables.read_pairs()}


class ModelStoreCheck(unittest.TestCase):
    def setUp(self):
        global model_store, tables
        import model_store as m, tables as t
        model_store, tables = m, t
        for folder in (m.LIVE, m.PREVIOUS, m.CANDIDATE):
            shutil.rmtree(folder, ignore_errors=True)
        tables.write_pairs([{"new": n, "saved": "x", "admin": "same", "learned": ""} for n in "abc"])

    def train(self, text, names):
        model_store.save_candidate(FakeModel(text))
        rows = [r for r in tables.read_pairs() if r["new"] in names]
        for r in rows:
            r["learned"] = model_store.CANDIDATE_STAMP
        tables.save_pair_columns(rows, "learned")

    def test_a_failed_candidate_is_kept_and_replaced_by_the_next_run(self):
        self.train("one", "a")
        self.train("two", "b")
        self.assertEqual(weights(model_store.CANDIDATE), "two")
        self.assertEqual(learned(), {"a": "candidate", "b": "candidate", "c": ""})

    def test_promotion_empties_the_slot_and_stamps_the_pairs(self):
        self.train("one", "a")
        stamp = model_store.promote()
        self.assertFalse(model_store.has(model_store.CANDIDATE))
        self.assertEqual(weights(model_store.LIVE), "one")
        self.assertEqual(model_store.stamp_of(model_store.LIVE), stamp)
        self.assertEqual(learned(), {"a": stamp, "b": "", "c": ""})

    def test_the_old_live_model_becomes_previous(self):
        self.train("one", "a")
        model_store.promote()
        self.train("two", "b")
        model_store.promote()
        self.assertEqual((weights(model_store.LIVE), weights(model_store.PREVIOUS)), ("two", "one"))

    def test_going_back_unlearns_only_what_the_live_model_added(self):
        self.train("one", "a")
        first = model_store.promote()
        self.train("two", "b")
        model_store.promote()
        self.train("three", "c")      # still a candidate: it is dropped too
        # two promotions in the same minute can share a stamp; make them differ as they would a night apart
        rows = [r for r in tables.read_pairs() if r["new"] == "a"]
        rows[0]["learned"] = "trained earlier"
        tables.save_pair_columns(rows, "learned")
        self.assertEqual(model_store.go_back(), 1)
        self.assertEqual(weights(model_store.LIVE), "one")
        self.assertFalse(model_store.has(model_store.CANDIDATE))
        self.assertEqual(learned()["a"], "trained earlier")
        self.assertEqual((learned()["b"], learned()["c"]), ("", ""))
        self.assertTrue(first)

    def test_going_back_is_refused_without_a_previous_model(self):
        self.train("one", "a")
        model_store.promote()
        self.assertIsNone(model_store.go_back())

    def test_start_over_deletes_the_models_and_clears_every_stamp(self):
        self.train("one", "a")
        model_store.promote()
        self.train("two", "b")
        self.assertEqual(model_store.start_over(), 2)
        self.assertFalse(any(model_store.has(f) for f in (model_store.LIVE, model_store.PREVIOUS, model_store.CANDIDATE)))
        self.assertEqual(set(learned().values()), {""})

    def test_heal_clears_the_stamps_of_a_model_that_was_deleted_by_hand(self):
        self.train("one", "a")
        shutil.rmtree(model_store.CANDIDATE)
        model_store.heal()
        self.assertEqual(learned()["a"], "")


if __name__ == "__main__":
    unittest.main()
