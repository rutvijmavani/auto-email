"""
tests/test_autofill_decision.py — the decision log written with /add-application (autofill_decision/service.py)

  TestBuildRows — a decision message becomes table A and table B rows; bad parts are cut, never fatal
  TestAddApplicationLog — the popup's decision is stored with the application, once, and only when sent
"""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from tests.conftest import cleanup_db  # noqa: E402  (pins the test database before db.connection loads)

import api  # noqa: E402
from autofill_decision import service  # noqa: E402
from db.connection import get_conn  # noqa: E402
from db.schema import init_db  # noqa: E402

PASSWORD = "a long enough password"
EMAIL = "ada@decision-test.example"

DECISION = {
    "company": {
        "guess": "Stripe", "decided_by": "model", "model_version": "gliner@0.5",
        "candidates": [
            {"name": "Stripe", "from_rule": "logoAlt", "rule_count": 2, "model_count": 5},
            {"name": "Stripe Press", "from_rule": "titleParts", "rule_count": 1, "model_count": 0},
        ],
    },
    "title": {"guess": "Software Engineer", "source": "votes",
              "candidates": [{"name": "Software Engineer", "rule_count": 3}]},
}


class TestBuildRows(unittest.TestCase):
    def build(self, raw, company="Stripe", title="Software Engineer"):
        return service.build_rows(7, raw, company, title)

    def test_left_as_guessed_is_not_changed(self):
        decision, candidates = self.build(DECISION)
        self.assertEqual((decision["company_changed"], decision["title_changed"]), (False, False))
        self.assertEqual((decision["company_decided_by"], decision["title_source"]), ("model", "votes"))
        self.assertEqual(len(candidates), 3)

    def test_any_difference_counts_as_changed(self):
        decision, _ = self.build(DECISION, company="Stripe Inc", title="software engineer")
        self.assertEqual((decision["company_changed"], decision["title_changed"]), (True, True))

    def test_only_the_guess_is_marked_picked(self):
        _, candidates = self.build(DECISION)
        picked = [(c["field"], c["name"]) for c in candidates if c["was_picked"]]
        self.assertEqual(picked, [("company", "Stripe"), ("title", "Software Engineer")])
        self.assertEqual(candidates[0]["application_id"], 7)

    def test_nothing_guessed_is_none_and_the_typed_name_is_a_change(self):
        decision, candidates = self.build({"company": {}, "title": {}})
        self.assertEqual((decision["company_decided_by"], decision["title_source"]), ("none", "none"))
        self.assertTrue(decision["company_changed"])
        self.assertEqual(candidates, [])

    def test_an_unknown_decided_by_becomes_none(self):
        decision, _ = self.build({"company": {"guess": "A", "decided_by": "made up"}}, company="A", title="")
        self.assertEqual(decision["company_decided_by"], "none")

    def test_bad_parts_are_cut_not_fatal(self):
        raw = {"company": {"guess": "A", "candidates": ["text", {"name": 5}, {"name": "A", "rule_count": -1,
                                                                           "model_count": True}]},
               "title": "not an object"}
        decision, candidates = self.build(raw, company="A", title="")
        self.assertEqual(len(candidates), 1)
        self.assertEqual((candidates[0]["rule_count"], candidates[0]["model_count"]), (None, None))
        self.assertEqual(decision["title_guess"], "")

    def test_a_long_name_is_compared_whole_not_after_it_is_cut(self):
        limit = service.AUTOFILL_DECISION_NAME_MAX
        guess = "x" * (limit + 50)
        same = self.build({"company": {"guess": guess}}, company=guess, title="")[0]
        other = self.build({"company": {"guess": guess}}, company="x" * limit, title="")[0]
        self.assertEqual((same["company_changed"], other["company_changed"]), (False, True))
        self.assertEqual(len(same["company_guess"]), limit)

    def test_two_long_candidates_that_differ_only_past_the_cut_are_not_both_picked(self):
        limit = service.AUTOFILL_DECISION_NAME_MAX
        winner, other = "y" * limit + "-one", "y" * limit + "-two"
        raw = {"company": {"guess": winner, "candidates": [{"name": winner}, {"name": other}]}}
        _, candidates = self.build(raw, company=winner, title="")
        self.assertEqual([c["was_picked"] for c in candidates], [True, False])
        self.assertTrue(all(len(c["name"]) == limit for c in candidates))   # only the stored copy is cut

    def test_text_the_database_cannot_hold_is_dropped_not_fatal(self):
        raw = {"company": {"guess": "Stripe", "model_version": "v\x00", "candidates": [
                   {"name": "Bad\x00name"}, {"name": "Lone\ud800"}, {"name": "Stripe", "from_rule": "r\x00"},
                   {"name": "Zoë \U0001F600"}]},
               "title": {"guess": "T", "source": "s\ud800"}}
        decision, candidates = self.build(raw, title="T")
        self.assertEqual([c["name"] for c in candidates], ["Stripe", "Zoë \U0001F600"])
        self.assertIsNone(candidates[0]["from_rule"])
        self.assertIsNone(decision["model_version"])
        self.assertEqual(decision["title_source"], "none")

    def test_a_count_too_big_for_the_database_is_dropped(self):
        self.assertEqual(service._count(service.INTEGER_MAX), service.INTEGER_MAX)
        for bad in (service.INTEGER_MAX + 1, -1, True, 1.5, "3"):
            self.assertIsNone(service._count(bad), bad)

    def test_not_a_decision_gives_nothing(self):
        self.assertIsNone(self.build("text"))
        self.assertIsNone(self.build(None))

    def test_the_candidate_list_is_capped(self):
        many = {"company": {"guess": "A", "candidates": [{"name": "n%d" % i} for i in range(500)]}}
        _, candidates = self.build(many, company="A", title="")
        self.assertEqual(len(candidates), service.AUTOFILL_DECISION_MAX_CANDIDATES)


class TestAddApplicationLog(unittest.TestCase):
    def setUp(self):
        cleanup_db()
        init_db()
        with get_conn() as conn:
            conn.execute("DELETE FROM applications WHERE user_id IN (SELECT id FROM users WHERE email LIKE %s)",
                         ("%@decision-test.example",))
            conn.execute("DELETE FROM users WHERE email LIKE %s", ("%@decision-test.example",))
        self.client = api.app.test_client()
        reply = self.client.post("/auth/sign-up", json={"email": EMAIL, "name": "Ada", "password": PASSWORD})
        self.headers = {"Authorization": "Bearer " + reply.get_json()["token"]}

    def add(self, url="https://example.com/jobs/1", **extra):
        body = {"company": "Stripe", "job_url": url, "job_title": "Software Engineer", **extra}
        return self.client.post("/add-application", json=body, headers=self.headers)

    def rows(self, application_id):
        with get_conn() as conn:
            a = conn.execute("SELECT * FROM autofill_decision WHERE application_id = %s", (application_id,)).fetchall()
            b = conn.execute("SELECT field, name, rule_count, model_count, was_picked FROM autofill_decision_candidate "
                             "WHERE application_id = %s ORDER BY id", (application_id,)).fetchall()
        return a, b

    def test_the_decision_is_stored_with_the_application(self):
        saved = self.add(decision=DECISION)
        self.assertEqual(saved.status_code, 201)
        a, b = self.rows(saved.get_json()["id"])
        self.assertEqual((len(a), len(b)), (1, 3))
        self.assertEqual((a[0]["company_guess"], a[0]["company_changed"], a[0]["company_decided_by"]),
                         ("Stripe", False, "model"))
        self.assertEqual((b[0]["name"], b[0]["rule_count"], b[0]["model_count"], b[0]["was_picked"]),
                         ("Stripe", 2, 5, True))

    def test_the_users_edit_is_recorded_as_a_change(self):
        saved = self.add(company="Stripe Payments", decision=DECISION)
        a, _ = self.rows(saved.get_json()["id"])
        self.assertEqual((a[0]["company_final"], a[0]["company_changed"]), ("Stripe Payments", True))

    def test_nothing_is_stored_without_a_decision(self):
        saved = self.add()
        self.assertEqual(self.rows(saved.get_json()["id"]), ([], []))

    def test_a_duplicate_does_not_write_a_second_log(self):
        first = self.add(decision=DECISION)
        again = self.add(decision=DECISION)
        self.assertEqual((again.status_code, again.get_json()["id"]), (200, first.get_json()["id"]))
        a, b = self.rows(first.get_json()["id"])
        self.assertEqual((len(a), len(b)), (1, 3))

    def test_a_broken_decision_does_not_fail_the_application(self):
        saved = self.add(decision={"company": {"guess": "x" * 5000, "candidates": 3}})
        self.assertEqual(saved.status_code, 201)


if __name__ == "__main__":
    unittest.main()
