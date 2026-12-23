"""
tests/test_auth_gate.py — the Streamlit sign-in gate (frontend/auth_gate.py), run with Streamlit's AppTest

  TestAuthGate — page stops with a form when signed out; sign-up opens it; admin pages refuse normal users
  TestCookie   — a refresh (new session, cookie from the browser) stays signed in; sign-out ignores the old cookie
"""
import os
import sys
import unittest
from unittest import mock

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
sys.path.insert(0, ROOT)

from tests.conftest import cleanup_db  # noqa: E402  (pins the test database before db.connection loads)

from streamlit.testing.v1 import AppTest  # noqa: E402

from auth import service  # noqa: E402
from db.connection import get_conn  # noqa: E402
from db.schema import init_db  # noqa: E402

PASSWORD = "a long enough password"
PAGE = """
import sys
sys.path.insert(0, {root!r})
import streamlit as st
from frontend.auth_gate import require_sign_in
user = require_sign_in({role!r})
st.write("PAGE-OPEN " + user["email"])
"""


class GateCase(unittest.TestCase):
    def setUp(self):
        cleanup_db()
        init_db()
        with get_conn() as conn:
            conn.execute("DELETE FROM users WHERE email LIKE %s", ("%@gate-test.example",))

    def page(self, role=None):
        return AppTest.from_string(PAGE.format(root=os.path.abspath(ROOT), role=role), default_timeout=30)

    def opened(self, at):
        return any("PAGE-OPEN" in m.value for m in at.markdown)

    def run_page(self, at):
        """Run the page and fail the test if the script raised: a crash must not pass as 'page not opened'."""
        at.run()
        self.assertEqual(len(at.exception), 0, [e.value for e in at.exception])
        return at



class TestAuthGate(GateCase):
    def test_signed_out_shows_the_form_and_not_the_page(self):
        at = self.run_page(self.page())
        self.assertFalse(self.opened(at))
        self.assertEqual(len(at.tabs), 2)

    def test_sign_up_opens_the_page(self):
        at = self.run_page(self.page())
        at.text_input(key="sign_up_email").set_value("new@gate-test.example")
        at.text_input(key="sign_up_password").set_value(PASSWORD)
        name = [t for t in at.text_input if t.label == "Name"][0]
        name.set_value("New Person")
        [b for b in at.button if b.label == "Create account"][0].click()
        self.run_page(at)
        self.assertTrue(self.opened(at))

    def test_a_signed_in_normal_user_is_refused_an_admin_page(self):
        token = service.sign_up("plain@gate-test.example", "Plain", PASSWORD)["token"]
        at = self.page("admin")
        at.session_state["auth_token"] = token
        self.run_page(at)
        self.assertFalse(self.opened(at))
        self.assertTrue(any("admin" in e.value for e in at.error))

    def test_an_admin_gets_the_admin_page(self):
        service.sign_up("boss@gate-test.example", "Boss", PASSWORD)
        service.set_role("boss@gate-test.example", "admin")
        token = service.sign_in("boss@gate-test.example", PASSWORD)["token"]
        at = self.page("admin")
        at.session_state["auth_token"] = token
        self.run_page(at)
        self.assertTrue(self.opened(at))


class TestCookie(GateCase):
    def test_a_refresh_with_a_good_cookie_stays_signed_in(self):
        token = service.sign_up("cookie@gate-test.example", "Cookie", PASSWORD)["token"]
        with mock.patch("frontend.auth_cookie.read", return_value=token):
            self.assertTrue(self.opened(self.run_page(self.page())))

    def test_a_bad_cookie_shows_the_form(self):
        with mock.patch("frontend.auth_cookie.read", return_value="not-a-real-token"):
            self.assertFalse(self.opened(self.run_page(self.page())))

    def test_sign_in_writes_the_cookie(self):
        service.sign_up("writer@gate-test.example", "Writer", PASSWORD)
        with mock.patch("frontend.auth_cookie.write") as write:
            at = self.run_page(self.page())
            at.text_input[0].set_value("writer@gate-test.example")
            at.text_input[1].set_value(PASSWORD)
            [b for b in at.button if b.label == "Sign in"][0].click()
            self.run_page(at)
            self.assertTrue(self.opened(at))
            write.assert_called_once_with(at.session_state["auth_token"])

    def test_sign_out_deletes_the_cookie_and_ignores_the_old_one(self):
        token = service.sign_up("out@gate-test.example", "Out", PASSWORD)["token"]
        with mock.patch("frontend.auth_cookie.read", return_value=token), \
                mock.patch("frontend.auth_cookie.delete") as delete:
            at = self.run_page(self.page())
            [b for b in at.button if b.label == "Sign out"][0].click()
            self.run_page(at)
            self.assertFalse(self.opened(at))
            delete.assert_called_once()


if __name__ == "__main__":
    unittest.main()
