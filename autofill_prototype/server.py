"""Local autofill prototype server. Runs only on this PC; answers the Chrome extension.

Run:  <venv python> autofill_prototype/server.py
This file is only the web part. matching.py answers the questions, tables.py keeps the data
(autofill_prototype/data), history.py reads your jobs and schools.
"""
import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from company_model import CompanyReader
from company_pick import choose, tally
from company_settings import VERSION as COMPANY_MODEL_VERSION
import request_log
import request_shape
from history import read_history
import log_ship
import model_store
from logger import LOG_DIR, init_logging
from matching import Matcher
from notify import send
from tables import DATA
from unknowns import Unknowns

PORT = int(os.environ.get("AUTOFILL_PORT", "5055"))
MAX_BODY_BYTES = int(os.environ.get("AUTOFILL_MAX_BODY_BYTES", "5000000"))
TIMEOUT_SECONDS = float(os.environ.get("AUTOFILL_REQUEST_TIMEOUT_S", "30"))   # one read from the sender may not take longer
MODEL_LOAD_TRIES = int(os.environ.get("AUTOFILL_MODEL_LOAD_TRIES", "3"))   # a promotion may move the model folder while it loads
MODEL_LOAD_WAIT_SECONDS = float(os.environ.get("AUTOFILL_MODEL_LOAD_WAIT_S", "2"))
ROUTES = ("/fill", "/save", "/choose", "/history", "/company", "/unknown", "/step", "/log")


class Handler(BaseHTTPRequestHandler):
    timeout = TIMEOUT_SECONDS   # every socket read: a sender that stops halfway frees its thread
    matcher = None
    reader = None
    unknowns = None
    lock = threading.Lock()

    def reply(self, code, body):
        data = json.dumps(body).encode()
        try:
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        except ConnectionError:
            pass   # the browser stopped waiting and closed the connection: nobody is left to answer

    def allowed(self):
        """Only this PC, and never a web page: browsers send the page's Origin with a POST."""
        host = self.headers.get("Host", "").split(":")[0]
        origin = self.headers.get("Origin", "")
        return host in ("127.0.0.1", "localhost") and (not origin or origin.startswith("chrome-extension://"))

    def do_GET(self):
        self.reply(200 if self.allowed() else 403, {"ok": self.allowed()})

    def run(self, body):
        """The answer to one request (the part that differs per route)."""
        if self.path == "/unknown":   # its own lock inside; a fill must not wait for it
            return {"new": self.unknowns.record(body)}
        if self.path in ("/step", "/log"):   # only written to the log (request_log.py)
            return {"ok": True}
        if self.path == "/company":   # the reader has its own lock: a slow read must not hold up a fill
            text, candidates, titles = body.get("text") or "", body.get("candidates") or [], body.get("titles") or []
            counts = self.reader.count(text)
            name, how = choose(candidates, counts, titles, hint=bool(body.get("hint")))
            return {"company": name, "how": how, "model_version": COMPANY_MODEL_VERSION,
                    "candidates": tally(candidates, counts)}
        with self.lock:
            if self.path == "/fill":
                return self.matcher.fill(body.get("company", ""), body["questions"])
            if self.path == "/history":
                return read_history(DATA)
            if self.path == "/choose":
                return self.matcher.pick(body.get("company", ""), body)
            return self.matcher.save(body.get("company", ""), body["answers"])

    def body_size(self):
        """The announced body length, or a sentence saying why it cannot be read."""
        try:
            size = int(self.headers.get("Content-Length", ""))
        except ValueError:
            return "Content-Length is missing or not a number"
        if size < 0:
            return "Content-Length cannot be negative"
        if size > MAX_BODY_BYTES:
            return "the request is too big (%d bytes, the limit is %d)" % (size, MAX_BODY_BYTES)
        return size

    def do_POST(self):
        if not self.allowed() or self.path not in ROUTES:
            request_log.refused(self.path, self.headers.get("Host"), self.headers.get("Origin"))
            return self.reply(403, {"error": "not allowed"})
        try:
            size = self.body_size()
            if isinstance(size, str):
                request_log.rejected(self.path, size)
                return self.reply(413 if "too big" in size else 400, {"error": size})
            try:
                body = json.loads(self.rfile.read(size))
            except (ValueError, TimeoutError, OSError):   # not JSON, or the sender stopped sending (see TIMEOUT_SECONDS)
                body = None
            wrong = request_shape.problem(self.path, body)
            if wrong:   # said before anything uses the body
                request_log.rejected(self.path, wrong)
                return self.reply(400, {"error": wrong})
            started = time.time()
            request_log.arrived(self.path, body)
            result = self.run(body)
            request_log.done(self.path, body, result, time.time() - started)
            self.reply(200, result)
        except PermissionError as e:
            request_log.failed(self.path, e)
            self.reply(500, {"error": "close the CSV file in Excel, then try again (%s)" % e.filename})
        except Exception as e:
            request_log.failed(self.path, e)
            self.reply(500, {"error": repr(e)})

    def log_message(self, *args):
        pass


def load_matcher():
    """The matcher, loaded again (it picks the model folder each time) when a night run's promotion moves the folder
    while it loads; still failing after MODEL_LOAD_TRIES, the server stops and asks to be started again."""
    for attempt in range(1, MODEL_LOAD_TRIES + 1):
        try:
            return Matcher()
        except FileNotFoundError as e:
            request_log.logger.warning("the model folder moved while loading (try %d of %d): %s", attempt, MODEL_LOAD_TRIES,
                                       e.filename)
            time.sleep(MODEL_LOAD_WAIT_SECONDS)
    raise SystemExit("The model could not be loaded: a night run is changing it. Start the server again in a minute.")


if __name__ == "__main__":
    init_logging("autofill_server")
    model_store.recover_if_idle()   # a promotion the last night run did not finish, before the model loads
    Handler.matcher = load_matcher()
    Handler.reader = CompanyReader()
    Handler.unknowns = Unknowns(send)
    # Load the company model now, so the first page does not wait for it (it took over two minutes).
    threading.Thread(target=Handler.reader.count, args=("",), daemon=True).start()
    log_ship.start(os.path.join(str(LOG_DIR), "autofill_server.log"), os.path.join(str(DATA), "log_ship_state.json"),
                   request_log.logger)
    request_log.logger.info("listening on http://127.0.0.1:%d  (data: %s)", PORT, DATA)
    ThreadingHTTPServer(("127.0.0.1", PORT), Handler).serve_forever()
