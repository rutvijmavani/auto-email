"""
tests/test_oracle_detail.py — Oracle HCM job-detail fetch keeps the listing teaser when the reply is malformed
"""
import os
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from jobs.ats import oracle_hcm  # noqa: E402

JOB = {"title": "Engineer", "description": "teaser", "_detail_url": "https://x.example/detail"}


class TestFetchJobDetail(unittest.TestCase):
    def fetch(self, reply):
        with patch("jobs.ats.oracle_hcm.fetch_json", return_value=reply):
            return oracle_hcm.fetch_job_detail(dict(JOB))

    def test_a_good_record_replaces_the_teaser(self):
        job = self.fetch({"items": [{"ExternalDescriptionStr": "<p>Build things</p>"}]})
        self.assertIn("Build things", job["description"])

    def test_an_escaped_tag_inside_real_html_stays_as_text(self):
        job = self.fetch({"items": [{"ExternalDescriptionStr": "<p>Use the &lt;String&gt; type</p>"}]})
        self.assertIn("<String>", job["description"])

    def test_markup_sent_wholly_escaped_is_read_as_markup(self):
        job = self.fetch({"items": [{"ExternalDescriptionStr": "&lt;p&gt;Build things&lt;/p&gt;"}]})
        self.assertEqual(job["description"], "Build things")

    def test_escaped_markup_after_leading_text_is_read_as_markup(self):
        job = self.fetch({"items": [{"ExternalDescriptionStr": "Overview &lt;p&gt;Build things&lt;/p&gt;"}]})
        self.assertNotIn("<p>", job["description"])
        self.assertIn("Build things", job["description"])

    def test_a_less_than_sign_before_a_letter_in_plain_text_stays_text(self):
        self.assertEqual(oracle_hcm._field_text("if a&lt;b and c"), "if a<b and c")

    def test_a_field_that_decodes_to_blank_is_left_out(self):
        self.assertEqual(oracle_hcm._field_text("&nbsp;"), "")

    def test_an_escaped_literal_in_a_plain_text_field_stays_text(self):
        job = self.fetch({"items": [{"ExternalDescriptionStr": "Use the &lt;String&gt; type"}]})
        self.assertIn("<String>", job["description"])

    def test_a_reply_that_is_not_the_expected_shape_keeps_the_teaser(self):
        for reply in (None, [], "text", {"items": None}, {"items": "x"}, {"items": []}, {"items": [None]},
                      {"items": ["text"]}, {"items": [[]]}):
            self.assertEqual(self.fetch(reply)["description"], "teaser", reply)

    def test_a_description_that_is_not_text_is_skipped_not_fatal(self):
        job = self.fetch({"items": [{"CorporateDescriptionStr": 5, "ExternalDescriptionStr": ["x"],
                                     "ExternalResponsibilitiesStr": "<p>Real text</p>"}]})
        self.assertIn("Real text", job["description"])

    def test_a_record_with_no_text_keeps_the_teaser(self):
        self.assertEqual(self.fetch({"items": [{"CorporateDescriptionStr": 5}]})["description"], "teaser")


if __name__ == "__main__":
    unittest.main()
