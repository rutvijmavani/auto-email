"""
tests/test_autofill_fill_log.py — the application log (autofill_fill_log/service.py, POST /autofill/fills)

  TestBuildRow — one fill from the browser becomes a row, or is refused when it cannot be right
  TestFillsEndpoint — the route: sign-in needed, rows stored for the signed-in user only, sent twice = stored once
"""
import os
import sys
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from tests.conftest import cleanup_db  # noqa: E402  (pins the test database before db.connection loads)

import api  # noqa: E402
from autofill_fill_log import service  # noqa: E402
from db.connection import get_conn  # noqa: E402
from db.schema import init_db  # noqa: E402

PASSWORD = "a long enough password"
DOMAIN = "@fill-log-test.example"
NOW_MS = int(time.time() * 1000)


def fill(fill_id="f1", **change):
    """A fill that makes sense: 10 questions, 8 filled (3 required of 4), 2 changed, 2 left."""
    row = {"fill_id": fill_id, "created_ms": NOW_MS - 1000, "fill_ms": 900, "server_ms": 400,
           "total_questions": 10, "required_questions": 4, "filled": 8, "filled_required": 3,
           "changed": 2, "left_blank": 2}
    row.update(change)
    return row


class TestBuildRow(unittest.TestCase):
    def build(self, raw):
        return service.build_row(raw, NOW_MS)

    def test_a_good_fill_becomes_a_row(self):
        row = self.build(fill())
        self.assertEqual((row["fill_id"], row["filled"], row["changed"]), ("f1", 8, 2))

    def test_what_is_not_a_fill_is_refused(self):
        for raw in (None, "text", [], 5):
            self.assertIsNone(self.build(raw))

    def test_a_bad_id_is_refused(self):
        for bad in ("", 5, None, "x" * (service.AUTOFILL_FILL_LOG_ID_MAX + 1), "a\x00b"):
            self.assertIsNone(self.build(fill(fill_id=bad)))

    def test_a_lone_surrogate_id_is_refused_but_real_unicode_is_kept(self):
        self.assertIsNone(self.build(fill(fill_id="a\ud800b")))
        self.assertEqual(self.build(fill(fill_id="fill-\U0001F600-é"))["fill_id"], "fill-\U0001F600-é")

    def test_a_missing_or_wrong_number_is_refused(self):
        for name in ("created_ms", "fill_ms", "server_ms") + service.COUNTS:
            raw = fill()
            del raw[name]
            self.assertIsNone(self.build(raw), name)
            for bad in (-1, 1.5, "3", True):
                self.assertIsNone(self.build(fill(**{name: bad})), "%s=%r" % (name, bad))
        for name in ("fill_ms", "server_ms") + service.COUNTS:   # too big to be true
            self.assertIsNone(self.build(fill(**{name: service.AUTOFILL_FILL_LOG_MAX_NUMBER + 1})), name)

    def test_the_parts_cannot_be_more_than_the_whole(self):
        for change in ({"left_blank": 3}, {"filled_required": 5}, {"required_questions": 11, "filled_required": 3},
                       {"changed": 9, "filled_required": 3},
                       # 4 required, only 1 filled and 2 left blank: 1 required one is unaccounted for
                       {"filled_required": 1},
                       {"filled": 7, "left_blank": 2, "filled_required": 3, "changed": 2}):
            self.assertIsNone(self.build(fill(**change)), change)

    def test_the_wait_cannot_be_longer_than_the_fill(self):
        self.assertEqual(self.build(fill(fill_ms=300, server_ms=900))["server_ms"], 300)

    def test_the_click_time_must_be_recent_and_not_in_the_future(self):
        old = NOW_MS - (service.AUTOFILL_FILL_LOG_MAX_AGE_DAYS + 1) * 86_400_000
        future = NOW_MS + (service.AUTOFILL_FILL_LOG_CLOCK_SKEW_MINUTES + 1) * 60_000
        self.assertIsNone(self.build(fill(created_ms=old)))
        self.assertIsNone(self.build(fill(created_ms=future)))


class TestFillsEndpoint(unittest.TestCase):
    def setUp(self):
        cleanup_db()
        init_db()
        with get_conn() as conn:
            conn.execute("DELETE FROM autofill_fill_log WHERE user_id IN (SELECT id FROM users WHERE email LIKE %s)",
                         ("%" + DOMAIN,))
            conn.execute("DELETE FROM users WHERE email LIKE %s", ("%" + DOMAIN,))
        self.client = api.app.test_client()
        self.ada = self.sign_up("ada")
        self.bob = self.sign_up("bob")

    def sign_up(self, name):
        reply = self.client.post("/auth/sign-up", json={"email": name + DOMAIN, "name": name, "password": PASSWORD})
        body = reply.get_json()
        return {"headers": {"Authorization": "Bearer " + body["token"]}, "id": body["user"]["id"]}

    def send(self, who, fills):
        return self.client.post("/autofill/fills", json={"fills": fills}, headers=who["headers"])

    def stored(self, who):
        with get_conn() as conn:
            return conn.execute("SELECT * FROM autofill_fill_log WHERE user_id = %s ORDER BY fill_id",
                                (who["id"],)).fetchall()

    def test_it_needs_a_signed_in_user(self):
        self.assertEqual(self.client.post("/autofill/fills", json={"fills": [fill()]}).status_code, 401)

    def test_the_fills_are_stored_for_the_signed_in_user_only(self):
        reply = self.send(self.ada, [fill("a1"), fill("a2")])
        self.assertEqual((reply.status_code, reply.get_json()), (200, {"new": 2, "skipped": 0, "taken": 2}))
        self.assertEqual([r["fill_id"] for r in self.stored(self.ada)], ["a1", "a2"])
        self.assertEqual(self.stored(self.bob), [])

    def test_the_numbers_and_the_click_time_are_kept(self):
        self.send(self.ada, [fill("a1")])
        row = self.stored(self.ada)[0]
        self.assertEqual((row["fill_ms"], row["server_ms"], row["total_questions"], row["changed"], row["left_blank"]),
                         (900, 400, 10, 2, 2))
        self.assertAlmostEqual(row["created_at"].timestamp() * 1000, NOW_MS - 1000, delta=2)

    def test_sending_again_stores_nothing_new(self):
        self.send(self.ada, [fill("a1")])
        again = self.send(self.ada, [fill("a1"), fill("a2")])
        self.assertEqual(again.get_json(), {"new": 1, "skipped": 0, "taken": 2})
        self.assertEqual(len(self.stored(self.ada)), 2)

    def test_two_users_may_use_the_same_fill_id(self):
        self.send(self.ada, [fill("same")])
        self.send(self.bob, [fill("same")])
        self.assertEqual((len(self.stored(self.ada)), len(self.stored(self.bob))), (1, 1))

    def test_a_bad_fill_is_skipped_and_the_others_are_kept(self):
        reply = self.send(self.ada, [fill("a1"), fill("bad", left_blank=99), "text"])
        self.assertEqual(reply.get_json(), {"new": 1, "skipped": 2, "taken": 3})
        self.assertEqual([r["fill_id"] for r in self.stored(self.ada)], ["a1"])

    def test_fills_past_the_limit_are_not_taken_so_the_sender_keeps_them(self):
        limit = service.AUTOFILL_FILL_LOG_MAX_FILLS
        reply = self.send(self.ada, [fill("f%d" % n) for n in range(limit + 3)])
        self.assertEqual(reply.get_json()["taken"], limit)
        self.assertEqual(len(self.stored(self.ada)), limit)

    def test_a_message_that_is_not_a_list_of_fills_is_refused(self):
        for body in ({"fills": "x"}, {"fills": {}}, {}, [1]):
            reply = self.client.post("/autofill/fills", json=body, headers=self.ada["headers"])
            self.assertEqual(reply.status_code, 400, body)

    def test_the_user_id_in_a_fill_is_ignored(self):
        self.send(self.ada, [fill("a1", user_id=self.bob["id"])])
        self.assertEqual((len(self.stored(self.ada)), len(self.stored(self.bob))), (1, 0))


if __name__ == "__main__":
    unittest.main()
