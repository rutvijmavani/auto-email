"""
tests/test_published_email.py - the published-email finder (jobs/published_email.py), no network

  TestReading   - names of any alphabet, mailto lists, damaged hidden addresses, ambiguous blocks
  TestFetching  - redirects checked against the robots.txt of the host they lead to, failures vs blocked vs none
"""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from jobs import published_email as pe  # noqa: E402


class FakeResponse:
    def __init__(self, status=200, body="", headers=None):
        self.status_code, self.headers, self._body, self.encoding = status, headers or {}, body.encode(), "utf-8"

    def iter_content(self, chunk_size=65536):
        yield self._body

    def close(self):
        pass


class FakeSession:
    """Answers by URL; records every URL asked for."""

    def __init__(self, answers):
        self.answers, self.asked, self.headers = answers, [], {}

    def get(self, url, **kwargs):
        assert kwargs.get("allow_redirects") is False and kwargs.get("stream") is True
        self.asked.append(url)
        answer = self.answers.get(url)
        if isinstance(answer, Exception):
            raise answer
        return answer or FakeResponse(404)


def html(body):
    return FakeResponse(200, body, {"Content-Type": "text/html"})


class TestReading(unittest.TestCase):
    def test_a_name_in_another_alphabet_matches(self):
        page = '<p>李 明 <a href="mailto:li@acme.com">li@acme.com</a></p>'
        self.assertEqual(pe.emails_on_page(page, "acme.com", "李 明"), [{"email": "li@acme.com", "named": True}])

    def test_a_mailto_list_is_checked_address_by_address(self):
        page = '<a href="mailto:a@acme.com,b@evil.com">write</a>'
        self.assertEqual([r["email"] for r in pe.emails_on_page(page, "acme.com")], ["a@acme.com"])

    def test_a_block_with_two_addresses_gives_no_name(self):
        page = "<p>Jane Doe a@acme.com and b@acme.com</p>"
        self.assertFalse(any(r["named"] for r in pe.emails_on_page(page, "acme.com", "Jane Doe")))

    def test_a_damaged_hidden_address_does_not_stop_the_page(self):
        page = '<span data-cfemail="zz">x</span><a href="mailto:hr@acme.com">hr</a>'
        self.assertEqual([r["email"] for r in pe.emails_on_page(page, "acme.com")], ["hr@acme.com"])


class TestFetching(unittest.TestCase):
    def find(self, answers):
        session = FakeSession(answers)
        with mock.patch.object(pe, "make_safe_session", return_value=session):
            return pe.find_published_emails("acme.com"), session

    def test_a_redirect_is_checked_against_robots_of_its_own_host(self):
        result, session = self.find({
            "https://acme.com/robots.txt": FakeResponse(404),
            "https://acme.com/": FakeResponse(302, "", {"Location": "https://other.com/home"}),
            "https://other.com/robots.txt": FakeResponse(200, "User-agent: *\nDisallow: /"),
            "https://other.com/home": html("hr@acme.com"),
        })
        self.assertIn("https://other.com/robots.txt", session.asked)
        self.assertNotIn("https://other.com/home", session.asked)
        self.assertEqual(result.blocked, ["https://acme.com/"])
        self.assertEqual(result.emails, [])

    def test_a_page_that_prints_an_address_is_found(self):
        result, _ = self.find({"https://acme.com/robots.txt": FakeResponse(404),
                               "https://acme.com/": html('<a href="mailto:hr@acme.com">hr</a>')})
        self.assertEqual([(r["email"], r["page"]) for r in result.emails], [("hr@acme.com", "https://acme.com/")])
        self.assertEqual((result.failed, result.blocked), ([], []))

    def test_a_failed_read_is_not_reported_as_nothing_published(self):
        result, _ = self.find({"https://acme.com/robots.txt": FakeResponse(404),
                               "https://acme.com/": TimeoutError("slow")})
        self.assertEqual(len(result.failed), 1)
        self.assertEqual(result.emails, [])

    def test_a_server_error_is_a_failure_but_a_missing_page_is_not(self):
        result, _ = self.find({"https://acme.com/robots.txt": FakeResponse(404), "https://acme.com/": FakeResponse(503)})
        self.assertEqual(result.failed, [("https://acme.com/", "HTTP 503")])
        result, _ = self.find({"https://acme.com/robots.txt": FakeResponse(404)})
        self.assertEqual(result.failed, [])


if __name__ == "__main__":
    unittest.main()
