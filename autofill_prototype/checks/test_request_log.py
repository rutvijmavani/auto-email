"""The server's log says what happened to each question, and never what the answers are."""
import os
import sys
import unittest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")))

import request_log  # noqa: E402

SECRET = "Zanzibar-1234"


class RequestLog(unittest.TestCase):
    def lines(self, call):
        with self.assertLogs(request_log.logger, level="INFO") as caught:
            call()
        return "\n".join(caught.output)

    def test_fill_names_each_question_and_how_it_was_matched_but_not_the_answer(self):
        body = {"company": "Acme", "questions": [{"id": "a", "label": "Phone"}, {"id": "b", "label": "Gender"}]}
        result = {"answers": [{"id": "a", "value": SECRET, "how": "stored"}, {"id": "b", "value": "", "how": "no match"}]}
        text = self.lines(lambda: (request_log.arrived("/fill", body), request_log.done("/fill", body, result, 1.2)))
        self.assertIn("answered 1 of 2 questions", text)
        self.assertIn("Phone", text)
        self.assertIn("no match", text)
        self.assertNotIn(SECRET, text)

    def test_save_counts_answers_but_does_not_show_them(self):
        body = {"company": "Acme", "answers": [{"label": "Phone", "value": SECRET}]}
        text = self.lines(lambda: (request_log.arrived("/save", body), request_log.done("/save", body, {"saved": 1}, 0.1)))
        self.assertIn("kept 1 of 1 answers", text)
        self.assertNotIn(SECRET, text)

    def test_a_line_from_the_extension_is_written_with_where_and_what(self):
        body = {"where": "popup (page)", "what": "the popup request reached this page", "level": "warn", "host": "x.oraclecloud.com"}
        with self.assertLogs(request_log.logger, level="WARNING") as caught:
            request_log.arrived("/log", body)
            request_log.done("/log", body, {"ok": True}, 0.0)
        text = "\n".join(caught.output)
        self.assertIn("[extension] popup (page) @ x.oraclecloud.com: the popup request reached this page", text)
        self.assertEqual(len(caught.output), 1)

    def test_a_long_line_from_the_extension_is_cut(self):
        limit = request_log.LOG_TEXT_MAX
        text = self.lines(lambda: request_log.arrived("/log", {"where": "w", "what": "x" * (2 * limit)}))
        self.assertIn("x" * limit, text)
        self.assertNotIn("x" * (limit + 1), text)   # fails if the cut is removed

    def test_a_refused_request_is_logged(self):
        text = self.lines(lambda: request_log.refused("/fill", "example.test", "https://example.test"))
        self.assertIn("refused /fill", text)


if __name__ == "__main__":
    unittest.main()
