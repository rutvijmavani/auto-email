"""Receives the local autofill server's log lines on the VM, so log_monitor.py reads them too.

The PC's server (autofill_prototype/log_ship.py) posts its log lines here over the private Tailscale
link. Each line is written again through this VM's own logging, at the level it had, into
logs/autofill_pc_server.log, which the 15-minute monitor already scans (every logs/*.log).

Only listens on a loopback or Tailscale address (100.64.0.0/10): there is no sign-in, the private link
is the proof of who sends. A line that is not a log line of the project's format is dropped.

Run:  python scripts/autofill_log_receiver.py     (systemd: autofill-log-receiver.service)
"""
import ipaddress
import json
import logging
import os
import socket
import sys
import threading
import time
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import config  # noqa: E402
from logger import get_logger, init_logging  # noqa: E402

logger = get_logger("autofill_pc_server")
TAILSCALE_NET = ipaddress.ip_network("100.64.0.0/10")
PATH = "/lines"
LEVELS = {"DEBUG": logging.DEBUG, "INFO": logging.INFO, "WARNING": logging.WARNING,
          "ERROR": logging.ERROR, "CRITICAL": logging.CRITICAL}


def private_address(host):
    """True for a loopback or Tailscale address: the only places this may listen."""
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        return False
    return address.is_loopback or address in TAILSCALE_NET


def parse_line(raw, max_chars):
    """(level number, text) for one log line of the project's format, else None."""
    try:
        record = json.loads(raw)
    except ValueError:
        return None
    if (not isinstance(record, dict) or not isinstance(record.get("level"), str) or record["level"] not in LEVELS
            or not isinstance(record.get("msg"), str)):
        return None
    text = "[pc %s %s] %s" % (record.get("time", "?"), record.get("logger", "?"), record["msg"])
    for key in ("exc", "stack"):   # the traceback, or the call stack the logger adds to warnings
        if isinstance(record.get(key), str) and record[key]:
            text += "\n" + record[key]
    return LEVELS[record["level"]], text[:max_chars]


def load_state(path):
    """(batch ids already written, {batch id: records of it already written}) as kept by save_state; empty when
    there is no readable file."""
    try:
        with open(path, encoding="utf-8") as f:
            state = json.load(f)
        recent = [b for b in state["recent"] if isinstance(b, str)]
        partial = {b: n for b, n in state["partial"].items() if isinstance(n, int)}
        return recent, partial
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return [], {}


def save_state(path, recent, partial):
    """Keeps the batch ids over a restart, so a retry of a batch written just before it is still skipped."""
    tmp = path + ".tmp"
    try:
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"recent": list(recent), "partial": partial}, f)
        os.replace(tmp, path)
    except OSError:
        logger.warning("autofill log receiver: could not keep its batch ids in %s", path, exc_info=True)


class WriteFailed(Exception):
    """A log handler could not write a line (logging itself swallows such errors, which would lose the line)."""


class _Failures:
    """Makes a handler's write error visible: the handler's own handleError only prints it."""

    def __init__(self):
        self.local = threading.local()

    def watch(self, log):
        while log:
            for handler in log.handlers:
                if not getattr(handler, "_failure_watch", False):
                    handler._failure_watch = True
                    handler.handleError = self._wrap(handler.handleError)
            log = log.parent if log.propagate else None

    def _wrap(self, original):
        def handle(record):
            self.local.failed = True
            original(record)
        return handle

    def reset(self):
        self.local.failed = False

    def failed(self):
        return getattr(self.local, "failed", False)


failures = _Failures()


def write_lines(body, max_chars, start=0, on_progress=None):
    """Writes each valid line to this VM's log; returns (written, dropped). A line counts only after it was
    written: WriteFailed when a handler could not write it, so the sender keeps its lines and tries again.
    start: records (non-blank lines) already handled by an earlier try of this batch, skipped now.
    on_progress(n): called after record number n was handled, so a retry can go on after it."""
    failures.watch(logger)
    written = dropped = number = 0
    for segment in body.split(b"\n"):   # only a newline ends a record (a message may hold other line separators)
        raw = segment.decode("utf-8", "replace")
        if not raw.strip():
            continue
        number += 1
        if number <= start:
            continue
        parsed = parse_line(raw, max_chars)
        if parsed is None:
            dropped += 1
        else:
            failures.reset()
            logger.log(parsed[0], "%s", parsed[1])
            if failures.failed():
                raise WriteFailed("a log handler could not write the line")
            written += 1
        if on_progress:
            on_progress(number)
    return written, dropped


class Server(ThreadingHTTPServer):
    """The same server on an IPv6 address when the host is one (::1)."""

    def __init__(self, address, handler):
        if ":" in address[0]:
            self.address_family = socket.AF_INET6
        super().__init__(address, handler)


class Handler(BaseHTTPRequestHandler):
    timeout = config.AUTOFILL_LOG_RECEIVER_TIMEOUT_S   # the limit of ONE socket read; the whole request has its own (below)
    recent = deque(maxlen=config.AUTOFILL_LOG_RECEIVER_RECENT_BATCHES)   # batch ids already written
    partial = {}   # batch id -> records of it already written, for a retry of a batch that failed half way
    write_lock = threading.Lock()   # one batch at a time: an overlapping retry waits and then sees the outcome
    state_path = config.AUTOFILL_LOG_RECEIVER_STATE_FILE

    def setup(self):
        super().setup()
        self.started = time.monotonic()
        # One deadline for the whole request, headers and body: a sender that sends a byte at a time never
        # keeps a thread longer than this.
        self.deadline = threading.Timer(config.AUTOFILL_LOG_RECEIVER_TOTAL_TIMEOUT_S, self._expire)
        self.deadline.daemon = True
        self.deadline.start()

    def _expire(self):
        try:
            self.connection.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass

    def finish(self):
        self.deadline.cancel()
        super().finish()

    def reply(self, code, body):
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        if self.path != PATH:
            return self.reply(404, {"error": "not found"})
        try:
            size = int(self.headers.get("Content-Length", ""))
        except ValueError:
            return self.reply(411, {"error": "length required"})
        if size < 0 or size > config.AUTOFILL_LOG_RECEIVER_MAX_BYTES:
            return self.reply(413, {"error": "too large"})
        batch = self.headers.get("X-Batch-Id", "")
        body = self.rfile.read(size)
        if len(body) != size:   # the sender stopped early: a cut batch is never written or remembered
            return self.reply(400, {"error": "body shorter than its length"})
        # The lock waits only as long as the request has left of its total time: a stuck writer never parks every
        # other request behind it for good; the sender keeps its lines and sends them again.
        left = config.AUTOFILL_LOG_RECEIVER_TOTAL_TIMEOUT_S - (time.monotonic() - self.started)
        if left <= 0 or not self.write_lock.acquire(timeout=left):
            return self.reply(503, {"error": "busy"})
        try:
            if batch and batch in self.recent:   # a retry of lines already written: say so, write nothing twice
                return self.reply(200, {"written": 0, "dropped": 0, "duplicate": True})
            try:
                written, dropped = write_lines(body, config.AUTOFILL_LOG_RECEIVER_MAX_MSG_CHARS,
                                               self.partial.get(batch, 0) if batch else 0, self._progress(batch))
            except WriteFailed as e:
                save_state(self.state_path, self.recent, self.partial)   # how far it got survives a restart
                return self.reply(500, {"error": str(e)})   # not 2xx: the sender keeps the lines and sends them again
            if batch:
                self.recent.append(batch)
                self.partial.pop(batch, None)
                save_state(self.state_path, self.recent, self.partial)
        finally:
            self.write_lock.release()
        if dropped:
            logger.warning("autofill log receiver: %d of %d lines were not log lines and were dropped",
                           dropped, written + dropped)
        self.reply(200, {"written": written, "dropped": dropped})

    def _progress(self, batch):
        """Remembers how far a batch got; only as many batches as `recent` keeps."""
        def note(number):
            if batch:
                self.partial[batch] = number
                while len(self.partial) > self.recent.maxlen:
                    self.partial.pop(next(iter(self.partial)))
        return note

    def log_message(self, *args):
        pass


def main():
    init_logging("autofill_pc_server")
    host = config.AUTOFILL_LOG_RECEIVER_HOST
    if not host:   # opt-in: with no address set the service ends cleanly, so systemd does not restart it
        logger.info("AUTOFILL_LOG_RECEIVER_HOST is not set: the log receiver is off")
        return 0
    if not private_address(host):
        logger.error("AUTOFILL_LOG_RECEIVER_HOST=%r is not a loopback or Tailscale address: not starting", host)
        return 1
    recent, partial = load_state(Handler.state_path)
    Handler.recent.extend(recent)
    Handler.partial.update(partial)
    logger.info("receiving the PC server's log lines on http://%s:%d%s", host, config.AUTOFILL_LOG_RECEIVER_PORT, PATH)
    Server((host, config.AUTOFILL_LOG_RECEIVER_PORT), Handler).serve_forever()
    return 0


if __name__ == "__main__":
    sys.exit(main())
