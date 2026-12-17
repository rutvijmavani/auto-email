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
from history import read_history
from matching import Matcher
from notify import send
from tables import DATA
from unknowns import Unknowns

PORT = int(os.environ.get("AUTOFILL_PORT", "5055"))


class Handler(BaseHTTPRequestHandler):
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

    def do_POST(self):
        if not self.allowed() or self.path not in ("/fill", "/save", "/choose", "/history", "/company", "/unknown"):
            return self.reply(403, {"error": "not allowed"})
        try:
            body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))))
            started = time.time()
            if self.path == "/unknown":   # its own lock inside; a fill must not wait for it
                return self.reply(200, {"new": self.unknowns.record(body)})
            if self.path == "/company":   # the reader has its own lock: a slow read must not hold up a fill
                counts = self.reader.count(body.get("text", ""))
                name, how = choose(body.get("candidates", []), counts, body.get("titles", []))
                print("/company: %.1f s (%s) picked %r from %r; job titles seen %r"
                      % (time.time() - started, how, name, body.get("candidates", []), body.get("titles", [])), flush=True)
                return self.reply(200, {"company": name, "how": how, "model_version": COMPANY_MODEL_VERSION,
                                        "candidates": tally(body.get("candidates", []), counts)})
            with self.lock:
                if self.path == "/fill":
                    result = self.matcher.fill(body.get("company", ""), body["questions"])
                elif self.path == "/history":
                    result = read_history(DATA)
                elif self.path == "/choose":
                    result = self.matcher.pick(body.get("company", ""), body)
                else:
                    result = self.matcher.save(body.get("company", ""), body["answers"])
            print("%s: %.1f s" % (self.path, time.time() - started), flush=True)
            self.reply(200, result)
        except PermissionError as e:
            self.reply(500, {"error": "close the CSV file in Excel, then try again (%s)" % e.filename})
        except Exception as e:
            print(repr(e), flush=True)
            self.reply(500, {"error": repr(e)})

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    Handler.matcher = Matcher()
    Handler.reader = CompanyReader()
    Handler.unknowns = Unknowns(send)
    # Load the company model now, so the first page does not wait for it (it took over two minutes).
    threading.Thread(target=Handler.reader.count, args=("",), daemon=True).start()
    print("listening on http://127.0.0.1:%d  (data: %s)" % (PORT, DATA), flush=True)
    ThreadingHTTPServer(("127.0.0.1", PORT), Handler).serve_forever()
