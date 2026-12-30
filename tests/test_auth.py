"""
tests/test_auth.py — sign-up, sign-in, roles and the server check

  TestPasswords    — hash and verify
  TestSignUpIn     — sign-up, sign-in, wrong passwords, lock-out, sign-out, expiry
  TestRoles        — sign-up never makes an admin, set_role, the CHECK on the column
  TestServerCheck  — require_role on a Flask route: 401 not signed in, 403 not admin, 200 allowed

Runs only on the test database (tests/_db_guard.py).
"""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from tests.conftest import cleanup_db  # noqa: E402  (pins the test database before db.connection loads)

from flask import Flask, g, jsonify  # noqa: E402

from auth import service  # noqa: E402
from auth.flask_guard import require_role  # noqa: E402
from auth.passwords import hash_password, verify_password  # noqa: E402
from config import AUTH_MAX_FAILED_SIGNINS, AUTH_MAX_SIGNUPS  # noqa: E402
from cryptography.fernet import Fernet  # noqa: E402
from db.auth import find_user_by_email  # noqa: E402
from db.gmail_tokens import upsert_token  # noqa: E402
from db.connection import get_conn  # noqa: E402
from db.schema import init_db  # noqa: E402

PASSWORD = "a long enough password"


class AuthCase(unittest.TestCase):
    def setUp(self):
        cleanup_db()
        init_db()
        with get_conn() as conn:
            conn.execute("DELETE FROM users WHERE email LIKE %s", ("%@auth-test.example",))

    def new_user(self, email="ada@auth-test.example"):
        return service.sign_up(email, "Ada", PASSWORD)


class TestPasswords(unittest.TestCase):
    def test_right_password_matches_and_wrong_does_not(self):
        stored = hash_password(PASSWORD)
        self.assertTrue(verify_password(PASSWORD, stored))
        self.assertFalse(verify_password(PASSWORD + "x", stored))

    def test_same_password_gives_different_hashes(self):
        self.assertNotEqual(hash_password(PASSWORD), hash_password(PASSWORD))

    def test_missing_or_damaged_hash_is_a_no(self):
        for stored in (None, "", "nonsense", "scrypt$x$y$z", "md5$1$2$3"):
            self.assertFalse(verify_password(PASSWORD, stored))


class TestSignUpIn(AuthCase):
    def test_sign_up_signs_in_and_the_token_finds_the_user(self):
        made = self.new_user()
        user = service.user_for_token(made["token"])
        self.assertEqual((user["email"], user["name"], user["role"]), ("ada@auth-test.example", "Ada", "user"))

    def test_sign_ups_over_the_limit_are_refused_before_any_account_is_made(self):
        for n in range(AUTH_MAX_SIGNUPS):
            self.new_user("user%d@auth-test.example" % n)
        with self.assertRaises(service.AuthError) as raised:
            self.new_user("one-too-many@auth-test.example")
        self.assertEqual(raised.exception.status, 429)
        self.assertIsNone(find_user_by_email("one-too-many@auth-test.example"))

    def test_sign_up_never_takes_an_account_number_the_form_map_names(self):
        first = self.new_user("first@auth-test.example")["user"]["id"]
        with mock.patch("db.auth.RESERVED_USER_IDS", frozenset({first + 1})):
            second = self.new_user("second@auth-test.example")["user"]["id"]
        self.assertEqual(second, first + 2)

    def test_a_mailbox_binding_is_written_only_while_the_starting_sign_in_lives(self):
        made = self.new_user()
        key, uid = service.session_key(made["token"]), made["user"]["id"]
        with mock.patch.dict(os.environ, {"GMAIL_TOKEN_ENCRYPTION_KEY": Fernet.generate_key().decode()}), \
                mock.patch("db.gmail_tokens._fernet", None):
            self.assertTrue(upsert_token(uid, "ada@gmail.example", "refresh", "1", "2030-01-01T00:00:00+00:00", key))
            service.set_password("ada@auth-test.example", PASSWORD + "2")   # ends every sign-in
            self.assertFalse(upsert_token(uid, "other@gmail.example", "refresh", "1", "2030-01-01T00:00:00+00:00", key))
        with get_conn() as conn:
            row = conn.execute("SELECT gmail_email FROM gmail_tokens WHERE user_id = %s", (uid,)).fetchone()
        self.assertEqual(row["gmail_email"], "ada@gmail.example")

    def test_sign_in_works_with_any_letter_case_in_the_email(self):
        self.new_user()
        self.assertIsNotNone(service.user_for_token(service.sign_in("ADA@auth-test.example", PASSWORD)["token"]))

    def test_second_sign_up_with_the_same_email_is_refused(self):
        self.new_user()
        with self.assertRaises(service.AuthError) as ctx:
            self.new_user("Ada@auth-test.example")
        self.assertEqual(ctx.exception.status, 409)

    def test_bad_input_is_refused(self):
        for email, name, password in (("not-an-email", "A", PASSWORD), ("b@auth-test.example", " ", PASSWORD),
                                      ("b@auth-test.example", "B", "short")):
            with self.assertRaises(service.AuthError):
                service.sign_up(email, name, password)

    def test_a_too_long_email_is_refused_before_the_pattern_runs(self):
        too_long = "a" + "." * service.AUTH_EMAIL_MAX_LENGTH + "@x.example"
        for call in (lambda: service.sign_in(too_long, PASSWORD), lambda: service.sign_up(too_long, "A", PASSWORD)):
            with self.assertRaises(service.AuthError) as ctx:
                call()
            self.assertEqual(ctx.exception.status, 400)

    def test_a_password_that_cannot_be_encoded_is_a_400_but_real_unicode_works(self):
        with self.assertRaises(service.AuthError) as ctx:
            service.sign_up("d@auth-test.example", "D", "long enough \ud800 password")
        self.assertEqual(ctx.exception.status, 400)
        self.assertIn("token", service.sign_up("e@auth-test.example", "E", "pässwörd-\U0001F600-long"))

    def test_fields_that_are_not_text_are_a_400_not_a_crash(self):
        self.new_user()
        for call in (lambda: service.sign_in(["ada@auth-test.example"], PASSWORD),
                     lambda: service.sign_in("ada@auth-test.example", 12345678901234),
                     lambda: service.sign_up("c@auth-test.example", {"a": 1}, PASSWORD),
                     lambda: service.sign_up("c@auth-test.example", "C", ["x"] * 20)):
            with self.assertRaises(service.AuthError) as ctx:
                call()
            self.assertEqual(ctx.exception.status, 400)

    def test_a_sign_in_checked_before_a_reset_cannot_start_a_session_after_it(self):
        self.new_user()
        user = service.store.find_user_by_email("ada@auth-test.example")   # what sign-in read, then...
        service.set_password("ada@auth-test.example", "a different password")   # ...the reset happens
        with self.assertRaises(service.AuthError) as ctx:
            service._start_session(user, user["password_hash"])
        self.assertEqual(ctx.exception.status, 401)
        with get_conn() as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) AS n FROM auth_session").fetchone()["n"], 0)

    def test_the_email_case_cannot_make_a_second_account(self):
        self.new_user()
        self.assertIsNone(service.store.create_user("ADA@auth-test.example", "Other", "hash"))

    def test_wrong_password_and_unknown_email_get_the_same_answer(self):
        self.new_user()
        answers = []
        for email, password in (("ada@auth-test.example", "wrong password!"), ("nobody@auth-test.example", PASSWORD)):
            with self.assertRaises(service.AuthError) as ctx:
                service.sign_in(email, password)
            answers.append((str(ctx.exception), ctx.exception.status))
        self.assertEqual(answers[0], answers[1])

    def test_too_many_wrong_passwords_lock_even_the_right_one_out(self):
        self.new_user()
        for _ in range(AUTH_MAX_FAILED_SIGNINS):
            with self.assertRaises(service.AuthError):
                service.sign_in("ada@auth-test.example", "wrong password!")
        with self.assertRaises(service.AuthError) as ctx:
            service.sign_in("ada@auth-test.example", PASSWORD)
        self.assertEqual(ctx.exception.status, 429)

    def test_a_right_password_clears_the_wrong_ones(self):
        self.new_user()
        with self.assertRaises(service.AuthError):
            service.sign_in("ada@auth-test.example", "wrong password!")
        service.sign_in("ada@auth-test.example", PASSWORD)
        with get_conn() as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) AS n FROM auth_failed_signin").fetchone()["n"], 0)

    def test_sign_out_ends_that_sign_in_only(self):
        first, second = self.new_user(), service.sign_in("ada@auth-test.example", PASSWORD)
        service.sign_out(first["token"])
        self.assertIsNone(service.user_for_token(first["token"]))
        self.assertIsNotNone(service.user_for_token(second["token"]))

    def test_an_expired_sign_in_stops_working(self):
        made = self.new_user()
        with get_conn() as conn:
            conn.execute("UPDATE auth_session SET expires_at = NOW() - INTERVAL '1 minute'")
        self.assertIsNone(service.user_for_token(made["token"]))

    def test_a_switched_off_user_cannot_sign_in_or_use_a_token(self):
        made = self.new_user()
        with get_conn() as conn:
            conn.execute("UPDATE users SET is_active = FALSE WHERE email = 'ada@auth-test.example'")
        self.assertIsNone(service.user_for_token(made["token"]))
        with self.assertRaises(service.AuthError):
            service.sign_in("ada@auth-test.example", PASSWORD)

    def test_token_is_not_stored_as_it_is(self):
        made = self.new_user()
        with get_conn() as conn:
            hashes = [r["token_hash"] for r in conn.execute("SELECT token_hash FROM auth_session").fetchall()]
        self.assertNotIn(made["token"], hashes)

    def test_set_password_gives_an_old_user_a_first_password_and_signs_them_out(self):
        with get_conn() as conn:
            conn.execute("INSERT INTO users (email, name) VALUES ('old@auth-test.example', 'Old')")
        with self.assertRaises(service.AuthError):
            service.sign_in("old@auth-test.example", PASSWORD)
        service.set_password("old@auth-test.example", PASSWORD)
        self.assertIsNotNone(service.user_for_token(service.sign_in("old@auth-test.example", PASSWORD)["token"]))


class TestSessionKey(AuthCase):
    """Something started by a sign-in (the Gmail link) can check later that the same sign-in still stands."""

    def test_the_key_names_the_user_until_the_sign_in_ends(self):
        made = self.new_user()
        key = service.session_key(made["token"])
        self.assertEqual(service.session_user_id(key), made["user"]["id"])
        service.sign_out(made["token"])
        self.assertIsNone(service.session_user_id(key))

    def test_a_password_reset_ends_the_sign_in_the_key_names(self):
        made = self.new_user()
        key = service.session_key(made["token"])
        service.set_password("ada@auth-test.example", "another long password")
        self.assertIsNone(service.session_user_id(key))

    def test_no_key_names_nobody(self):
        self.assertIsNone(service.session_user_id(None))


class TestRoles(AuthCase):
    def test_sign_up_makes_a_normal_user(self):
        self.assertEqual(self.new_user()["user"]["role"], "user")

    def test_set_role_makes_an_admin_and_back(self):
        made = self.new_user()
        service.set_role("ada@auth-test.example", "admin")
        token = service.sign_in("ada@auth-test.example", PASSWORD)["token"]
        self.assertEqual(service.user_for_token(token)["role"], "admin")
        service.set_role("ada@auth-test.example", "user")
        self.assertEqual(service.user_for_token(token)["role"], "user")

    def test_making_an_admin_ends_the_sign_ins_opened_before(self):
        made = self.new_user()
        service.set_role("ada@auth-test.example", "admin")
        self.assertIsNone(service.user_for_token(made["token"]))

    def test_unknown_role_and_unknown_user_are_refused(self):
        self.new_user()
        with self.assertRaises(service.AuthError):
            service.set_role("ada@auth-test.example", "superuser")
        with self.assertRaises(service.AuthError):
            service.set_role("nobody@auth-test.example", "admin")

    def test_the_database_itself_refuses_a_bad_role(self):
        self.new_user()
        with self.assertRaises(Exception):
            with get_conn() as conn:
                conn.execute("UPDATE users SET role = 'root' WHERE email = 'ada@auth-test.example'")


class TestServerCheck(AuthCase):
    def setUp(self):
        super().setUp()
        app = Flask(__name__)

        @app.route("/anyone")
        @require_role()
        def anyone():
            return jsonify(g.user["email"])

        @app.route("/admin-only")
        @require_role("admin")
        def admin_only():
            return jsonify("done")

        self.client = app.test_client()

    def get(self, path, token=None):
        headers = {"Authorization": "Bearer " + token} if token else {}
        return self.client.get(path, headers=headers).status_code

    def test_not_signed_in_is_401(self):
        self.assertEqual(self.get("/anyone"), 401)
        self.assertEqual(self.get("/anyone", "made-up-token"), 401)
        self.assertEqual(self.get("/admin-only"), 401)

    def test_a_normal_user_gets_in_but_not_to_admin_work(self):
        token = self.new_user()["token"]
        self.assertEqual(self.get("/anyone", token), 200)
        self.assertEqual(self.get("/admin-only", token), 403)

    def test_an_admin_gets_in_everywhere(self):
        self.new_user()
        service.set_role("ada@auth-test.example", "admin")
        token = service.sign_in("ada@auth-test.example", PASSWORD)["token"]
        self.assertEqual(self.get("/admin-only", token), 200)

    def test_taking_the_role_away_works_at_once(self):
        self.new_user()
        service.set_role("ada@auth-test.example", "admin")
        token = service.sign_in("ada@auth-test.example", PASSWORD)["token"]
        service.set_role("ada@auth-test.example", "user")
        self.assertEqual(self.get("/admin-only", token), 403)


if __name__ == "__main__":
    unittest.main()
