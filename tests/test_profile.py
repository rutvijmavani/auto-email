"""
tests/test_profile.py — the profile page's rules (user_profile/service.py) and the page itself

  TestService — save keeps other answers, version only moves on a change, resume checks, one user cannot see another's
  TestPage    — the page shows saved answers, saving writes them, an empty form adds no blank keys
"""
import os
import sys
import unittest

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
sys.path.insert(0, ROOT)

from tests.conftest import cleanup_db  # noqa: E402  (pins the test database before db.connection loads)

from streamlit.testing.v1 import AppTest  # noqa: E402

from auth import service as auth  # noqa: E402
from db.connection import get_conn  # noqa: E402
from db.schema import init_db  # noqa: E402
from user_profile import service  # noqa: E402

PASSWORD = "a long enough password"


class ProfileCase(unittest.TestCase):
    def setUp(self):
        cleanup_db()
        init_db()
        with get_conn() as conn:
            conn.execute("DELETE FROM users WHERE email LIKE %s", ("%@profile-test.example",))
        self.ada = auth.sign_up("ada@profile-test.example", "Ada", PASSWORD)
        self.bob = auth.sign_up("bob@profile-test.example", "Bob", PASSWORD)
        self.ada_id, self.bob_id = self.ada["user"]["id"], self.bob["user"]["id"]


class TestService(ProfileCase):
    def test_save_merges_and_keeps_other_answers(self):
        service.save(self.ada_id, {"first_name": "Ada", "q7": "kept"})
        service.save(self.ada_id, {"first_name": "Adaline"})
        self.assertEqual(service.read(self.ada_id), {"first_name": "Adaline", "q7": "kept"})

    def test_same_values_are_not_a_change(self):
        self.assertTrue(service.save(self.ada_id, {"city": "Austin"}))
        self.assertFalse(service.save(self.ada_id, {"city": "Austin"}))
        with get_conn() as conn:
            version = conn.execute("SELECT version FROM autofill_profile WHERE user_id = %s",
                                   (self.ada_id,)).fetchone()["version"]
        self.assertEqual(version, 1)

    def test_users_have_separate_profiles(self):
        service.save(self.ada_id, {"city": "Austin"})
        self.assertEqual(service.read(self.bob_id), {})

    def test_resume_saved_replaced_and_private(self):
        service.save_resume(self.ada_id, "cv.pdf", "application/pdf", b"%PDF one")
        service.save_resume(self.ada_id, "cv2.pdf", "application/pdf", b"%PDF two")
        self.assertEqual(service.read_resume(self.ada_id)["data"], b"%PDF two")
        self.assertEqual(service.resume_info(self.ada_id)["filename"], "cv2.pdf")
        self.assertIsNone(service.read_resume(self.bob_id))

    def test_resume_refused_when_wrong_type_empty_or_too_big(self):
        for name, data in (("cv.exe", b"x"), ("noending", b"x"), ("cv.pdf", b""), ("cv.pdf", b"x" * (5 * 1024 * 1024 + 1))):
            with self.assertRaises(service.ProfileError, msg=name):
                service.save_resume(self.ada_id, name, "application/pdf", data)
        self.assertIsNone(service.resume_info(self.ada_id))

    def test_question_texts_and_keys(self):
        with get_conn() as conn:
            conn.execute("INSERT INTO autofill_wording (text, root_id) VALUES ('Why us?', 'q7') ON CONFLICT DO NOTHING")
        self.assertEqual(service.question_texts(["q7"]), {"q7": "Why us?"})
        self.assertEqual(service.question_texts([]), {})
        self.assertTrue(service.is_question_key("q12"))
        self.assertFalse(service.is_question_key("quote"))
        self.assertFalse(service.is_question_key("q"))


PAGE = os.path.abspath(os.path.join(ROOT, "frontend", "pages", "4_Profile.py"))


class TestPage(ProfileCase):
    def page(self, who):
        at = AppTest.from_file(PAGE, default_timeout=30)
        at.session_state["auth_token"] = who["token"]
        return self.run_page(at)

    def run_page(self, at):
        """Run the page and fail the test if the script raised."""
        at.run()
        self.assertEqual(len(at.exception), 0, [e.value for e in at.exception])
        return at

    def test_saved_answers_are_shown_and_saving_writes_them(self):
        service.save(self.ada_id, {"first_name": "Ada", "sponsorship": "no"})
        at = self.page(self.ada)
        self.assertEqual(at.text_input(key="f_first_name").value, "Ada")
        self.assertEqual(at.selectbox(key="f_sponsorship").value, "no")
        at.text_input(key="f_city").set_value("Austin")
        at.selectbox(key="f_authorized").set_value("yes")
        [b for b in at.button if b.label == "Save profile"][0].click()
        self.run_page(at)
        saved = service.read(self.ada_id)
        self.assertEqual((saved["city"], saved["authorized"], saved["sponsorship"]), ("Austin", "yes", "no"))

    def test_an_untouched_empty_form_adds_no_blank_answers(self):
        at = self.page(self.bob)
        [b for b in at.button if b.label == "Save profile"][0].click()
        self.run_page(at)
        self.assertEqual(list(service.read(self.bob_id)), [])

    def test_a_signed_out_visitor_does_not_see_the_profile(self):
        at = self.page({"token": "not-a-real-token"})
        self.assertEqual([t for t in at.text_input if t.key == "f_first_name"], [])


if __name__ == "__main__":
    unittest.main()
