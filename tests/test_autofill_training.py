"""
tests/test_autofill_training.py — cleanup of the training table (db/autofill_training.py, design 6)

  TestTrainingCleanup — old pairs a live model learned are deleted; pairs not yet learned never are
"""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from tests.conftest import cleanup_db  # noqa: E402  (pins the test database before db.connection loads)

from db import autofill_training  # noqa: E402
from db.connection import get_conn  # noqa: E402
from db.schema import init_db  # noqa: E402


class TestTrainingCleanup(unittest.TestCase):
    def setUp(self):
        init_db()
        cleanup_db()
        with get_conn() as conn:
            self.ids = [conn.execute("INSERT INTO autofill_wording (text, root_id) VALUES (%s, 1) RETURNING wording_id",
                                     (t,)).fetchone()["wording_id"] for t in ("A", "B", "C", "D", "E")]

    def tearDown(self):
        cleanup_db()

    def add(self, saved, days_old, learned):
        with get_conn() as conn:
            conn.execute("""INSERT INTO autofill_training (new_wording_id, saved_wording_id, learned, created_at)
                            VALUES (%s, %s, %s, now() - make_interval(days => %s))""",
                         (self.ids[0], self.ids[saved], learned, days_old))

    def left(self):
        with get_conn() as conn:
            return {r["saved_wording_id"] for r in conn.execute("SELECT saved_wording_id FROM autofill_training")}

    def test_only_old_learned_pairs_are_deleted(self):
        self.add(1, 100, "yes")   # old and learned: goes
        self.add(2, 100, None)    # old, never learned (rolled-back night): stays
        self.add(3, 5, "yes")     # learned but recent: stays
        self.add(4, 100, "candidate")   # old, only a candidate model has learned it: stays
        self.assertEqual(autofill_training.clean_old(90, "candidate"), 1)
        self.assertEqual(self.left(), {self.ids[2], self.ids[3], self.ids[4]})


if __name__ == "__main__":
    unittest.main()
