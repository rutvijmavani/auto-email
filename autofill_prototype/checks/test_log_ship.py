"""The PC's log lines reach the VM once each, in order, and none is lost when the VM is off."""
import logging
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")))

import log_ship  # noqa: E402

LOGGER = logging.getLogger("test_log_ship")


class Sender:
    def __init__(self):
        self.up = True
        self.lose_reply = False   # the VM writes the batch, but the answer never arrives
        self.bodies = []
        self.ids = []

    def __call__(self, url, body, batch_id=""):
        if not self.up:
            raise OSError("no route to the VM")
        self.bodies.append(body)
        self.ids.append(batch_id)
        if self.lose_reply:
            raise OSError("the reply was lost")
        return True


class LogShip(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.log = os.path.join(self.dir.name, "autofill_server.log")
        self.state = os.path.join(self.dir.name, "state.json")
        self.sender = Sender()
        self.shipper = log_ship.LogShipper(self.log, self.state, "http://vm/lines", LOGGER, post=self.sender)
        self.write("old line\n")
        self.shipper.ship_once()   # the first run only notes where the log ends
        self.assertEqual(self.sender.bodies, [])

    def tearDown(self):
        self.dir.cleanup()

    def write(self, text):
        with open(self.log, "ab") as f:
            f.write(text.encode())

    def sent(self):
        return b"".join(self.sender.bodies).decode()

    def test_new_lines_go_once(self):
        self.write("a\nb\n")
        while self.shipper.ship_once():
            pass
        while self.shipper.ship_once():
            pass
        self.assertEqual(self.sent(), "a\nb\n")

    def test_a_half_written_line_waits(self):
        self.write("a\nhalf")
        while self.shipper.ship_once():
            pass
        self.assertEqual(self.sent(), "a\n")
        self.write(" done\n")
        while self.shipper.ship_once():
            pass
        self.assertEqual(self.sent(), "a\nhalf done\n")

    def test_nothing_is_lost_while_the_vm_is_off_and_a_restart_goes_on_from_the_same_place(self):
        self.sender.up = False
        self.write("a\n")
        self.assertFalse(self.shipper.ship_once())
        self.write("b\n")
        self.sender.up = True
        restarted = log_ship.LogShipper(self.log, self.state, "http://vm/lines", LOGGER, post=self.sender)
        while restarted.ship_once():
            pass
        self.assertEqual(self.sent(), "a\nb\n")

    def test_a_lost_reply_resends_the_same_batch_with_the_same_id_and_new_lines_get_another(self):
        self.sender.lose_reply = True
        self.write("a\n")
        self.assertFalse(self.shipper.ship_once())
        self.write("b\n")
        self.sender.lose_reply = False
        restarted = log_ship.LogShipper(self.log, self.state, "http://vm/lines", LOGGER, post=self.sender)
        while restarted.ship_once():
            pass
        self.assertEqual(self.sender.bodies, [b"a\n", b"a\n", b"b\n"])
        self.assertTrue(all(self.sender.ids))
        self.assertEqual(self.sender.ids[0], self.sender.ids[1])
        self.assertNotEqual(self.sender.ids[1], self.sender.ids[2])

    def test_midnight_rotation_sends_the_rest_of_the_old_file_then_the_new_one(self):
        self.write("before\n")
        os.rename(self.log, self.log + ".2026-12-16")
        self.write("after\n")
        while self.shipper.ship_once():
            pass
        self.assertEqual(self.sent(), "before\nafter\n")

    def test_a_log_emptied_and_grown_past_the_saved_place_starts_over_under_a_new_id(self):
        self.write("a1\n")
        while self.shipper.ship_once():
            pass
        first_id = self.sender.ids[-1]
        with open(self.log, "wb") as f:   # emptied, and written again to a size past the saved place
            f.write(b"new one\nnew two\nnew three\n")
        while self.shipper.ship_once():
            pass
        self.assertEqual(self.sender.bodies[-1], b"new one\nnew two\nnew three\n")
        self.assertNotEqual(self.sender.ids[-1], first_id)

    def test_the_vm_being_off_is_said_once(self):
        self.sender.up = False
        self.write("a\n")
        with self.assertLogs(LOGGER, level="WARNING") as caught:
            self.shipper.ship_once()
            self.shipper.ship_once()
        self.assertEqual(len(caught.output), 1)


if __name__ == "__main__":
    unittest.main()
