"""Reads a page's text for company names with GLiNER, through a helper process (company_worker.py).

GLiNER takes about 0.85 GB. It is started when a page first needs it and closed after it has been
idle for AUTOFILL_COMPANY_IDLE_S, because only closing a process gives all of its memory back.
This file only runs and closes that process; choosing among the names is company_pick.py.
"""
import json
import os
import subprocess
import sys
import threading

HERE = os.path.dirname(os.path.abspath(__file__))
IDLE_SECONDS = float(os.environ.get("AUTOFILL_COMPANY_IDLE_S", "300"))
READ_SECONDS = float(os.environ.get("AUTOFILL_COMPANY_READ_S", "600"))   # the longest wait for one answer (the first one loads the model)


class CompanyReader:
    def __init__(self):
        self.lock = threading.Lock()   # one page at a time, and never a read while closing
        self.process = None
        self.timer = None
        self.generation = 0   # which idle period the running timer belongs to

    def _start(self):
        if self.process is None or self.process.poll() is not None:
            self.process = subprocess.Popen(
                [sys.executable, os.path.join(HERE, "company_worker.py")],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, encoding="utf-8", bufsize=1)
        return self.process

    def _discard(self, process):
        """Ends a worker that stopped answering (or died) and forgets it, so the next page starts a fresh one."""
        if process.poll() is None:
            process.kill()
        process.wait()
        if self.process is process:
            self.process = None

    def _close(self, generation):
        with self.lock:
            if generation != self.generation:   # the worker was used again after this timer was set
                return
            if self.process and self.process.poll() is None:
                self.process.stdin.close()
                self.process.wait()
            self.process = None

    def _restart_idle_timer(self):
        if self.timer:
            self.timer.cancel()
        self.generation += 1
        self.timer = threading.Timer(IDLE_SECONDS, self._close, args=(self.generation,))
        self.timer.daemon = True
        self.timer.start()

    def count(self, text):
        """{name: times found}, in the order first found."""
        with self.lock:
            process = self._start()
            deadline = threading.Timer(READ_SECONDS, process.kill)   # a stuck worker is killed: the read then ends
            deadline.daemon = True
            deadline.start()
            try:
                process.stdin.write(json.dumps({"text": text}) + "\n")
                process.stdin.flush()
                line = process.stdout.readline()
            except OSError:   # the pipe broke: the worker is gone
                line = ""
            finally:
                deadline.cancel()
            if not line:
                self._discard(process)
                raise RuntimeError("the company reader stopped or did not answer in %.0f s" % READ_SECONDS)
            self._restart_idle_timer()
            return dict((name, n) for name, n in json.loads(line)["counts"])
