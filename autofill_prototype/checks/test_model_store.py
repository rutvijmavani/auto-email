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

    def make_live(self, text, stamp):
        FakeModel(text).save_pretrained(model_store.LIVE)
        with open(os.path.join(model_store.LIVE, model_store.STAMP_FILE), "w") as f:
            f.write(stamp)

    def journal(self, path, stamp):
        with open(path, "w", encoding="utf-8") as f:
            f.write(stamp)

    def test_a_promotion_stopped_after_live_moved_to_previous_is_finished(self):
        self.make_live("old", "old stamp")
        self.train("new", "a")
        with open(os.path.join(model_store.CANDIDATE, model_store.STAMP_FILE), "w") as f:
            f.write("s1")
        self.journal(model_store.PROMOTING, "s1")
        os.replace(model_store.LIVE, model_store.PREVIOUS)   # the stop: the first move is done, the second is not
        self.assertEqual(model_store.recover(), "promotion")
        self.assertEqual((weights(model_store.LIVE), weights(model_store.PREVIOUS)), ("new", "old"))
        self.assertFalse(model_store.has(model_store.CANDIDATE))
        self.assertEqual(learned()["a"], "s1")
        self.assertFalse(os.path.exists(model_store.PROMOTING))

    def test_a_promotion_stopped_before_the_pairs_were_stamped_is_finished(self):
        self.train("new", "a")
        with open(os.path.join(model_store.CANDIDATE, model_store.STAMP_FILE), "w") as f:
            f.write("s2")
        self.journal(model_store.PROMOTING, "s2")
        os.replace(model_store.CANDIDATE, model_store.LIVE)   # both folders moved, the pairs still say "candidate"
        self.assertEqual(model_store.recover(), "promotion")
        self.assertEqual(learned()["a"], "s2")
        self.assertFalse(os.path.exists(model_store.PROMOTING))

    def test_an_empty_promotion_journal_is_only_removed(self):
        self.train("new", "a")
        self.journal(model_store.PROMOTING, "")
        self.assertEqual(model_store.recover(), "")
        self.assertTrue(model_store.has(model_store.CANDIDATE))
        self.assertEqual(learned()["a"], "candidate")
        self.assertFalse(os.path.exists(model_store.PROMOTING))

    def test_going_back_stopped_after_live_was_deleted_is_finished(self):
        self.train("one", "a")
        model_store.promote()
        self.train("two", "b")
        stamp = model_store.promote()
        self.journal(model_store.GOING_BACK, stamp)
        shutil.rmtree(model_store.LIVE)   # the stop: the restamp and the delete are done, the move back is not
        model_store.restamp(stamp, "")
        self.assertEqual(model_store.recover(), "going back")
        self.assertEqual(weights(model_store.LIVE), "one")
        self.assertFalse(model_store.has(model_store.PREVIOUS))
        self.assertEqual(learned()["b"], "")
        self.assertFalse(os.path.exists(model_store.GOING_BACK))

    def test_a_going_back_journal_with_nothing_left_to_move_is_only_removed(self):
        self.make_live("one", "s3")
        self.journal(model_store.GOING_BACK, "s3")   # the previous model had already moved back
        self.assertEqual(model_store.recover(), "going back")   # it was a going back that had run through
        self.journal(model_store.GOING_BACK, "")
        self.assertEqual(model_store.recover(), "")
        self.assertEqual(weights(model_store.LIVE), "one")
        self.assertFalse(os.path.exists(model_store.GOING_BACK))


if __name__ == "__main__":
    unittest.main()
