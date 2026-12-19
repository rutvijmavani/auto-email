"""
tests/test_auth_api.py — the sign-in routes of api.py and the guard on /add-application

  TestAuthRoutes        — sign-up, sign-in, /auth/me, sign-out through the real Flask app
  TestAddApplicationAuth — 401 without sign-in; the saved row belongs to the signed-in user, not to the body's user_id
"""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from tests.conftest import cleanup_db  # noqa: E402  (pins the test database before db.connection loads)

import api  # noqa: E402
from db.connection import get_conn  # noqa: E402
from db.schema import init_db  # noqa: E402

PASSWORD = "a long enough password"
EMAIL = "ada@api-test.example"


class ApiCase(unittest.TestCase):
    def setUp(self):
        cleanup_db()
        init_db()
        with get_conn() as conn:
            conn.execute("DELETE FROM applications WHERE user_id IN (SELECT id FROM users WHERE email LIKE %s)",
                         ("%@api-test.example",))
            conn.execute("DELETE FROM users WHERE email LIKE %s", ("%@api-test.example",))
        self.client = api.app.test_client()

    def sign_up(self, email=EMAIL):
        return self.client.post("/auth/sign-up", json={"email": email, "name": "Ada", "password": PASSWORD})

    def bearer(self, token):
        return {"Authorization": "Bearer " + token}


class TestAuthRoutes(ApiCase):
    def test_sign_up_then_me_then_sign_out(self):
        reply = self.sign_up()
        self.assertEqual(reply.status_code, 200)
        token = reply.get_json()["token"]
        me = self.client.get("/auth/me", headers=self.bearer(token))
        self.assertEqual((me.status_code, me.get_json()["role"]), (200, "user"))
        self.client.post("/auth/sign-out", headers=self.bearer(token))
        self.assertEqual(self.client.get("/auth/me", headers=self.bearer(token)).status_code, 401)

    def test_sign_in_and_the_errors(self):
        self.sign_up()
        ok = self.client.post("/auth/sign-in", json={"email": EMAIL, "password": PASSWORD})
        wrong = self.client.post("/auth/sign-in", json={"email": EMAIL, "password": "wrong password!"})
        again = self.sign_up()
        self.assertEqual((ok.status_code, wrong.status_code, again.status_code), (200, 401, 409))
        self.assertNotIn("password_hash", str(ok.get_json()))

    def test_a_sign_up_cannot_ask_for_admin(self):
        reply = self.client.post("/auth/sign-up", json={"email": EMAIL, "name": "Ada", "password": PASSWORD,
                                                        "role": "admin"})
        self.assertEqual(reply.get_json()["user"]["role"], "user")

    def test_the_browser_may_send_the_authorization_header(self):
        reply = self.client.options("/auth/sign-in")
        self.assertIn("Authorization", reply.headers["Access-Control-Allow-Headers"])


class TestAddApplicationAuth(ApiCase):
    def add(self, token=None, **extra):
        body = {"company": "Acme", "job_url": "https://example.com/jobs/1", "job_title": "Engineer"}
        body.update(extra)
        return self.client.post("/add-application", json=body, headers=self.bearer(token) if token else {})

    def test_refused_without_a_sign_in(self):
        self.assertEqual(self.add().status_code, 401)
        self.assertEqual(self.add("made-up-token").status_code, 401)

    def test_the_row_belongs_to_the_signed_in_user_not_to_the_body(self):
        reply = self.sign_up()
        token, mine = reply.get_json()["token"], reply.get_json()["user"]["id"]
        saved = self.add(token, user_id=mine + 999)
        self.assertEqual(saved.status_code, 201)
        with get_conn() as conn:
            row = conn.execute("SELECT user_id FROM applications WHERE id = %s", (saved.get_json()["id"],)).fetchone()
        self.assertEqual(row["user_id"], mine)


if __name__ == "__main__":
    unittest.main()
