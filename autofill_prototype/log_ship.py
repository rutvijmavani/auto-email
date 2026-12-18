"""Sends this server's log lines to the VM, so its 15-minute log monitor reads them too.

The server writes logs/autofill_server.log. This reads what is new in it and posts whole lines to the
receiver on the VM (scripts/autofill_log_receiver.py) over the private Tailscale link. How far it got is
kept in a small file, so a restart, a midnight rotation or an unreachable VM loses nothing: the lines
are sent once the VM answers. With no address set (log_ship_settings.URL) nothing is sent.
"""
import json
import os
import threading
import urllib.request

import log_ship_settings as settings


def post_lines(url, body):
    """Sends the lines; True when the VM took them."""
    request = urllib.request.Request(url, data=body, method="POST", headers={"Content-Type": "text/plain; charset=utf-8"})
    with urllib.request.urlopen(request, timeout=settings.TIMEOUT_SECONDS) as response:
        return 200 <= response.status < 300


class LogShipper:
    def __init__(self, log_path, state_path, url, logger, post=post_lines):
        self.log_path = log_path
        self.state_path = state_path
        self.url = url
        self.logger = logger
        self.post = post
        self.down = False   # said once when the VM cannot be reached, once when it is back

    # -- where we stopped ---------------------------------------------------
    def _load(self):
        try:
            with open(self.state_path, encoding="utf-8") as f:
                state = json.load(f)
            return int(state["inode"]), int(state["offset"])
        except (OSError, ValueError, KeyError, TypeError):
            return None, 0

    def _save(self, inode, offset):
        tmp = self.state_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"inode": inode, "offset": offset}, f)
        os.replace(tmp, self.state_path)

    # -- what is new --------------------------------------------------------
    def _file_with_inode(self, inode):
        """The log, or its midnight backup (<log>.<date>), whichever still has this inode."""
        folder, name = os.path.split(self.log_path)
        candidates = [self.log_path] + sorted(
            (os.path.join(folder, n) for n in os.listdir(folder) if n.startswith(name + ".")), reverse=True)
        for path in candidates:
            try:
                if os.stat(path).st_ino == inode:
                    return path
            except OSError:
                continue
        return None

    def _read(self, path, offset):
        """Whole lines after offset, at most MAX_BYTES, as (bytes, new offset)."""
        with open(path, "rb") as f:
            f.seek(offset)
            chunk = f.read(settings.MAX_BYTES)
        end = chunk.rfind(b"\n") + 1   # a line still being written is left for the next round
        return chunk[:end], offset + end

    def ship_once(self):
        """Sends one batch; returns True when there may be more waiting."""
        try:
            now = os.stat(self.log_path).st_ino
        except OSError:
            return False
        inode, offset = self._load()
        if inode is None:
            inode = now   # first run: the lines written from now on
            offset = os.path.getsize(self.log_path)
            self._save(inode, offset)
            return False
        path = self.log_path if inode == now else self._file_with_inode(inode)
        if path is None:   # the file we followed is gone: start the new one
            self._save(now, 0)
            return True
        if os.path.getsize(path) < offset:   # the file was emptied: start over
            offset = 0
        body, new_offset = self._read(path, offset)
        if not body:
            if inode != now:   # the old file is finished: follow the new one
                self._save(now, 0)
                return True
            return False
        if not self._send(body):
            return False
        self._save(inode, new_offset)
        return True

    def _send(self, body):
        try:
            ok = self.post(self.url, body)
        except Exception as e:   # the VM or the link is down: try again next round
            ok = False
            reason = repr(e)
        else:
            reason = "the VM refused them"
        if not ok and not self.down:
            self.down = True
            self.logger.warning("log lines not sent to the VM (%s); they are kept and sent when it answers", reason)
        elif ok and self.down:
            self.down = False
            self.logger.info("log lines are reaching the VM again")
        return ok

    def run(self, stop):
        while not stop.is_set():
            try:
                while self.ship_once():
                    pass
            except Exception:
                self.logger.error("log shipping failed", exc_info=True)
            stop.wait(settings.EVERY_SECONDS)


def start(log_path, state_path, logger):
    """Starts the sending thread when an address is set; returns the stop event (or None)."""
    if not settings.URL:
        logger.info("log lines stay on this PC (AUTOFILL_LOG_SHIP_URL is not set)")
        return None
    stop = threading.Event()
    shipper = LogShipper(log_path, state_path, settings.URL, logger)
    threading.Thread(target=shipper.run, args=(stop,), daemon=True, name="log-ship").start()
    logger.info("log lines are sent to %s", settings.URL)
    return stop
