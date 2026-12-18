"""The VM's receiver of the PC server's log lines: private address only, valid lines only."""
import json
import unittest

from scripts import autofill_log_receiver as receiver


def line(level="ERROR", msg="boom", **extra):
    return json.dumps({"time": "t", "logger": "autofill_server", "level": level, "msg": msg, **extra})


class Receiver(unittest.TestCase):
    def test_only_loopback_and_tailscale_addresses_are_allowed(self):
        self.assertTrue(receiver.private_address("127.0.0.1"))
        self.assertTrue(receiver.private_address("100.101.102.103"))
        self.assertFalse(receiver.private_address("0.0.0.0"))
        self.assertFalse(receiver.private_address("203.0.113.5"))
        self.assertFalse(receiver.private_address(""))

    def test_a_log_line_keeps_its_level_and_marks_it_came_from_the_pc(self):
        level, text = receiver.parse_line(line("WARNING", "slow"), 8000)
        self.assertEqual(level, 30)
        self.assertIn("[pc t autofill_server] slow", text)

    def test_text_that_is_not_a_log_line_is_dropped(self):
        for raw in ("hello", "[1,2]", json.dumps({"level": "LOUD", "msg": "x"}), json.dumps({"level": "INFO"})):
            self.assertIsNone(receiver.parse_line(raw, 8000))

    def test_a_very_long_message_is_cut(self):
        _, text = receiver.parse_line(line(msg="x" * 100), 20)
        self.assertEqual(len(text), 20)


if __name__ == "__main__":
    unittest.main()
