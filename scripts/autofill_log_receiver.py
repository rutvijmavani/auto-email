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
import socket
import sys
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


def write_lines(body, max_chars):
    """Writes each valid line to this VM's log; returns (written, dropped)."""
    written = dropped = 0
    for segment in body.split(b"\n"):   # only a newline ends a record (a message may hold other line separators)
        raw = segment.decode("utf-8", "replace")
        if not raw.strip():
            continue
        parsed = parse_line(raw, max_chars)
        if parsed is None:
            dropped += 1
            continue
        logger.log(parsed[0], "%s", parsed[1])
        written += 1
    return written, dropped


class Server(ThreadingHTTPServer):
    """The same server on an IPv6 address when the host is one (::1)."""

    def __init__(self, address, handler):
        if ":" in address[0]:
            self.address_family = socket.AF_INET6
        super().__init__(address, handler)


class Handler(BaseHTTPRequestHandler):
    timeout = config.AUTOFILL_LOG_RECEIVER_TIMEOUT_S   # a stalled sender ends its own connection, not a thread forever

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
        written, dropped = write_lines(self.rfile.read(size), config.AUTOFILL_LOG_RECEIVER_MAX_MSG_CHARS)
        if dropped:
            logger.warning("autofill log receiver: %d of %d lines were not log lines and were dropped",
                           dropped, written + dropped)
        self.reply(200, {"written": written, "dropped": dropped})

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
    logger.info("receiving the PC server's log lines on http://%s:%d%s", host, config.AUTOFILL_LOG_RECEIVER_PORT, PATH)
    Server((host, config.AUTOFILL_LOG_RECEIVER_PORT), Handler).serve_forever()
    return 0


if __name__ == "__main__":
    sys.exit(main())
