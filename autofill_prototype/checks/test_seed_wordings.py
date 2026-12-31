"""Seeded wordings: common wordings fill from the saved facts (design 4, settled 2026-12-08)."""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

import derived  # noqa: E402
import seed_wordings  # noqa: E402

SPEC = ("email=Email|Email address|E-mail|E-mail address,first_name=First name|Given name,"
        "last_name=Last name|Family name|Surname,phone=Phone|Phone number|Mobile number,"
        "linkedin=LinkedIn URL|LinkedIn profile,derived_full_name=Full name|Your name|Name")
PROFILE = {"first_name": "Ada", "last_name": "Lovelace", "email": "ada@example.test", "q152": "typed"}


def seed(learned, profile=PROFILE):
    return seed_wordings.apply(learned, lambda r: r in profile, lambda r: bool(profile.get(r)))


class SeedWordings(unittest.TestCase):
    def setUp(self):   # the same list whatever AUTOFILL_SEED_WORDINGS says on this PC
        self.original = seed_wordings.SPEC
        seed_wordings.SPEC = SPEC

    def tearDown(self):
        seed_wordings.SPEC = self.original

    def test_a_wording_on_the_list_is_seeded(self):
        self.assertTrue(seed_wordings.is_seeded("e-mail"))
        self.assertFalse(seed_wordings.is_seeded("Something else"))

    def test_two_wordings_of_one_seeded_root_are_seeded_together(self):
        self.assertTrue(seed_wordings.seeded_together("email", "E-mail address"))
        self.assertFalse(seed_wordings.seeded_together("Email", "Phone"))
        self.assertFalse(seed_wordings.seeded_together("Email", "Something else"))

    def test_missing_wording_gets_a_link(self):
        learned = []
        self.assertTrue(seed(learned))
        self.assertIn({"wording": "Email", "root": "email"}, learned)

    def test_empty_question_root_of_its_own_is_moved(self):
        learned = [{"wording": "Email", "root": "q9"}]
        seed(learned)
        self.assertEqual(learned[0]["root"], "email")

    def test_question_root_that_holds_an_answer_is_kept(self):
        learned = [{"wording": "Email", "root": "q152"}]
        seed(learned)
        self.assertEqual(learned[0]["root"], "q152")

    def test_second_pass_changes_nothing(self):
        learned = []
        seed(learned)
        self.assertFalse(seed(learned))

    def test_root_the_profile_lacks_is_not_seeded(self):
        learned = []
        seed(learned, {"first_name": "Ada"})
        self.assertNotIn("email", [r["root"] for r in learned])

    def test_full_name_is_both_names_or_nothing(self):
        self.assertEqual(derived.compute(PROFILE)["derived_full_name"], "Ada Lovelace")
        self.assertEqual(derived.compute({"first_name": "Ada"})["derived_full_name"], "")


if __name__ == "__main__":
    unittest.main()
