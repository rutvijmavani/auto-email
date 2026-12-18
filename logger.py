# logger.py — Centralized logging for the recruiter pipeline
#
# Usage in any module:
#   from logger import get_logger
#   logger = get_logger(__name__)
#   logger.debug("Checking slug: %s", slug)
#   logger.info("Detection complete for %s", company)
#   logger.warning("Serper credits low: %d remaining", credits)
#   logger.error("API fetch failed for %s: %s", company, e)
#
# Log files written to (all in logs/):
#
#   Scheduler       → scheduler.log               (active, rotates at midnight)
#     TimedRotatingFileHandler — rotates to scheduler.log.YYYY-MM-DD at
#     midnight so each day's entries are in a clearly-named file.
#     backupCount=0: _cleanup_old_logs() owns 14-day retention for backups.
#
#   Daily commands  → {command}_YYYY-MM-DD.log   (14-day retention)
#     monitor, outreach, sync, nightly, monday, weekly,
#     detect, verify_filled, find, …
#
#   Monthly commands → {command}_YYYY-MM.log      (35-day retention)
#     monthly, enrich, build_ats_slug_list
#
#   Catch-all       → pipeline_YYYY-MM-DD.log     (14-day retention)
#     every command also writes here — useful for grepping
#     across all commands in a single day
#
# Retention is controlled by LOG_RETENTION_DAILY_DAYS /
# LOG_RETENTION_MONTHLY_DAYS in config.py and enforced by
# _cleanup_old_logs() which runs once per process at startup.
# See _cleanup_old_logs() docstring for the full retention table.
#
# Format: 2026-03-12 09:14:32.401 | DEBUG | jobs.serper | Slug rejected: ...

import json
import logging
import logging.handlers
import os
import re
import sys
import threading
import time
import traceback
from datetime import datetime, timedelta
from pathlib import Path

# ─────────────────────────────────────────
# CONFIG
# ─────────────────────────────────────────

LOG_DIR   = Path(__file__).parent / "logs"
LOG_LEVEL = logging.DEBUG   # verbose during testing — change to INFO for prod

LOG_FORMAT  = "%(asctime)s.%(msecs)03d | %(levelname)-8s | %(name)s | %(message)s"
DATE_FORMAT = "%Y-%m-%d %H:%M:%S"

# Commands whose logs accumulate for a full month.
# These use YYYY-MM filenames and get LOG_RETENTION_MONTHLY_DAYS retention.
# Everything else uses YYYY-MM-DD and gets LOG_RETENTION_DAILY_DAYS retention.
_MONTHLY_COMMANDS = frozenset({
    "monthly", "enrich", "build_ats_slug_list", "sync_dol_lca",
    "process_uscis_h1b", "fuzzy_match_uscis_dol",
})

# Long-running processes that use TimedRotatingFileHandler (rotates at midnight)
# instead of a dated filename so the file doesn't grow unbounded for weeks.
# Log files: scheduler.log, api.log → rotate to scheduler.log.YYYY-MM-DD etc.
_LONG_RUNNING_COMMANDS = frozenset({
    "scheduler", "api", "email_processor",
    "domain_enrichment_worker", "discover_h1b_ats_worker", "head_check_worker",
    # WL/F-WDLOG: always-on daemons that used to write <name>_<start date>.log forever.
    "watchdog", "manager", "h1b_llm_worker", "llama_server_wrapper",
    "mobile_relay_drain_worker", "detail_drainer", "tunnel_manager",
    "autofill_server",   # the local autofill server stays up for days: logs/autofill_server.log
    "autofill_pc_server",   # the VM's receiver of that server's lines: logs/autofill_pc_server.log
})

# Subset of _LONG_RUNNING_COMMANDS that get extended retention (LOG_RETENTION_WORKER_DAYS).
# These workers run sporadically in multi-hour batches — 14-day retention is too short
# to compare runs across the 90-day staleness cycle.
_WORKER_COMMANDS = frozenset({
    "domain_enrichment_worker", "discover_h1b_ats_worker", "head_check_worker",
})

# Map CLI flag → log filename prefix
# Pipeline sets this via init_logging(command="monitor") at startup
_active_command: str = "pipeline"

# Module-level guard — init_logging() called only once per process
_initialized: bool = False


# ─────────────────────────────────────────
# JSON FORMATTER
# ─────────────────────────────────────────

# Per-logger:level dedup guard — same key suppresses repeated stack injections
# for _STACK_DEDUP_TTL seconds, preventing tight-loop floods from bloating logs.
_STACK_DEDUP_TTL: float = 60.0   # seconds per unique logger:level key
_STACK_DEDUP_MAX: int   = 500    # purge all entries when dict exceeds this
_STACK_SEEN: dict[str, float] = {}
_STACK_LOCK = threading.Lock()


class SharedTimedRotatingFileHandler(logging.handlers.TimedRotatingFileHandler):
    """
    Midnight rotation that is safe when many processes log to ONE file (RO / F-ROTRACE).

    The scheduler and its ~12 pool workers each open their own handler on scheduler.log.
    With the stock handler every process renames the file at midnight, so a late process
    renames (or, on POSIX, overwrites the backup with) the file another process just
    created, and processes that never roll keep writing into the renamed backup, so one
    day ends up split across two files.  This handler fixes both:
      * rollover renames only a file last written BEFORE the boundary just crossed, never
        overwrites an existing backup, and runs under an flock (Linux) so two processes
        cannot both rename;
      * before each emit it reopens the stream if the path no longer points at the file
        it holds (another process rotated), like WatchedFileHandler.
    """

    def _lock_path(self) -> str:
        return self.baseFilename + ".rotate.lock"

    def shouldRollover(self, record) -> bool:
        self._reopen_if_moved()
        return super().shouldRollover(record)

    def _reopen_if_moved(self) -> None:
        if self.stream is None or os.name == "nt":
            return
        try:
            path_stat = os.stat(self.baseFilename)
        except FileNotFoundError:
            path_stat = None
        except OSError:
            return
        try:
            cur = os.fstat(self.stream.fileno())
        except (OSError, ValueError):
            return
        if path_stat is None or (path_stat.st_dev, path_stat.st_ino) != (cur.st_dev, cur.st_ino):
            self.stream.close()
            self.stream = self._open()

    def doRollover(self) -> None:
        if self.stream:
            self.stream.close()
            self.stream = None
        lock_fh = None
        try:
            try:
                import fcntl
                lock_fh = open(self._lock_path(), "a")
                fcntl.flock(lock_fh, fcntl.LOCK_EX)
            except (ImportError, OSError):
                lock_fh = None          # Windows / unwritable dir: best effort, no lock
            boundary = self.rolloverAt
            dfn = self.rotation_filename(
                self.baseFilename + "." + time.strftime(self.suffix, time.localtime(boundary - self.interval)))
            try:
                # Rename only the previous period's file; a base file written at/after the
                # boundary was already created by another process's rollover.
                if (os.path.exists(self.baseFilename)
                        and os.path.getmtime(self.baseFilename) < boundary
                        and not os.path.exists(dfn)):
                    self.rotate(self.baseFilename, dfn)
            except OSError:
                pass
        finally:
            if lock_fh is not None:
                try:
                    lock_fh.close()     # closing releases the flock
                except OSError:
                    pass
        if not self.delay:
            self.stream = self._open()
        now = int(time.time())
        nxt = self.computeRollover(now)
        while nxt <= now:
            nxt += self.interval
        self.rolloverAt = nxt


def _auto_stack() -> str:
    """Return the current call stack with logging-internal frames trimmed off the bottom."""
    frames = traceback.extract_stack()
    while frames:
        fname = frames[-1].filename
        if (
            (os.sep + "logging" + os.sep + "__init__") in fname
            or fname.endswith(os.sep + "logger.py")
            or fname == __file__
        ):
            frames = frames[:-1]
        else:
            break
    return "".join(traceback.format_list(frames))


class JsonFormatter(logging.Formatter):
    """Emit one JSON object per log line for file handlers."""
    def format(self, record: logging.LogRecord) -> str:
        payload: dict = {
            "time":   self.formatTime(record, "%Y-%m-%d %H:%M:%S"),
            "tz":     time.strftime("%z", time.localtime(record.created)),   # LOGTZ: "time" is local, say which zone
            "pid":    record.process,                                          # NOPID
            "ms":     record.msecs,
            "level":  record.levelname,
            "logger": record.name,
            "msg":    record.getMessage(),
        }
        if record.exc_info:
            payload["exc"] = self.formatException(record.exc_info)
        # Auto-inject call stack for WARNING+ when no exception traceback is present.
        # Dedup guard prevents the same logger:level from flooding logs — once per
        # 60 s per unique key.  Dict is purged when it exceeds _STACK_DEDUP_MAX entries.
        elif record.levelno >= logging.WARNING:
            dedup_key = f"{record.name}:{record.levelno}"
            _now = time.time()
            _inject = False
            with _STACK_LOCK:
                if _now - _STACK_SEEN.get(dedup_key, 0.0) >= _STACK_DEDUP_TTL:
                    if len(_STACK_SEEN) >= _STACK_DEDUP_MAX:
                        _STACK_SEEN.clear()
                    _STACK_SEEN[dedup_key] = _now
                    _inject = True
            if _inject:
                payload["stack"] = _auto_stack()
        # EA: ensure_ascii=False keeps "—" etc. greppable; files are opened as utf-8.
        return json.dumps(payload, ensure_ascii=False)


# ─────────────────────────────────────────
# INTERNAL HELPERS
# ─────────────────────────────────────────

# Filename patterns — used by _cleanup_old_logs().
#
# Monthly:  something_YYYY-MM.log
#             e.g. monthly_2026-04.log, enrich_2026-04.log
# Daily:    something_YYYY-MM-DD.log
#             e.g. monitor_2026-04-01.log, enrich_ats_companies_2026-04-01.log
#             NOTE: build_ats_slug_list_YYYY-MM-DD.log also matches this but
#             is a monthly-run command → gets monthly retention (35d) via
#             cmd_name lookup in _MONTHLY_COMMANDS inside _cleanup_old_logs().
# Rotation: something.log.YYYY-MM-DD
#             TimedRotatingFileHandler backups for long-running processes
#             e.g. pipeline.log.2026-05-01, scheduler_2026-05-06.log.2026-05-10
# Plain:    something.log (no date)
#             Long-running process logs: scheduler.log, fullscan.log, pipeline.log
#             Deleted once mtime ages past the daily retention window.
# LOGDEL: names removed by the latest _cleanup_old_logs() run, logged by the caller.
_CLEANUP_NAMES: list = []

_MONTHLY_LOG_RE   = re.compile(r'^(.+)_\d{4}-\d{2}\.log$')
_DAILY_LOG_RE     = re.compile(r'^(.+)_\d{4}-\d{2}-\d{2}\.log$')
_ROTATION_LOG_RE  = re.compile(r'^.+\.log\.\d{4}-\d{2}-\d{2}$')


def _cleanup_old_logs() -> tuple[int, int]:
    """
    Delete log files that have exceeded their retention window.
    Returns (deleted_count, error_count).

    WHY THIS EXISTS
    ───────────────
    TimedRotatingFileHandler only prunes old backup files when the *same*
    running process crosses midnight and triggers a rotation.  Every pipeline
    command (monitor, detect, enrich …) runs as a short-lived cron process
    that terminates in minutes — the handler is never alive at midnight, so
    rotation and cleanup never fire.  Logs from months ago accumulate forever.

    This function is called once per process at the top of init_logging() and
    uses mtime (last-written time) to decide what to delete.

    Retention (mirrors LOG_RETENTION_* in config.py):

      *_YYYY-MM.log             monthly commands (monthly, enrich,         35d
                                build_ats_slug_list) — one file per month

      *_YYYY-MM-DD.log          daily commands (monitor, sync, outreach…)  14d
                                EXCEPT: if the command prefix is in
                                _MONTHLY_COMMANDS the file is treated as
                                a monthly-run in legacy YYYY-MM-DD format
                                (e.g. build_ats_slug_list_YYYY-MM-DD.log)
                                and gets 35d retention.

      *.log.YYYY-MM-DD          TimedRotatingFileHandler rotation backups
                                for long-running processes:
                                  scheduler, api, email_processor          14d
                                  domain_enrichment_worker,
                                  discover_h1b_ats_worker                  30d
                                    (longer: sporadic runs, 90d staleness
                                     cycle means you need weeks of history)

      *.log  (no date suffix)   Plain logs from long-running processes:
                                  scheduler.log, api.log                   14d
                                  domain_enrichment_worker.log             30d
                                Only deleted once the process stops writing
                                (mtime ages out naturally).
    """
    if not LOG_DIR.exists():
        return 0, 0

    # Import retention constants from config — fall back to safe defaults if
    # config is unavailable (e.g., during unit tests that import logger directly).
    try:
        from config import (
            LOG_RETENTION_DAILY_DAYS, LOG_RETENTION_MONTHLY_DAYS,
            LOG_RETENTION_WORKER_DAYS,
        )
    except ImportError:
        LOG_RETENTION_DAILY_DAYS   = 14
        LOG_RETENTION_MONTHLY_DAYS = 35
        LOG_RETENTION_WORKER_DAYS  = 30

    now            = datetime.now()
    daily_cutoff   = now - timedelta(days=LOG_RETENTION_DAILY_DAYS)
    monthly_cutoff = now - timedelta(days=LOG_RETENTION_MONTHLY_DAYS)
    worker_cutoff  = now - timedelta(days=LOG_RETENTION_WORKER_DAYS)

    deleted, errors = 0, 0
    _CLEANUP_NAMES.clear()
    for entry in LOG_DIR.iterdir():
        if not entry.is_file():
            continue
        try:
            mtime = datetime.fromtimestamp(entry.stat().st_mtime)
            name  = entry.name

            m = _MONTHLY_LOG_RE.match(name)
            if m:
                # e.g. monthly_2026-04.log, enrich_2026-04.log
                if mtime < monthly_cutoff:
                    entry.unlink(missing_ok=True)
                    deleted += 1
                    _CLEANUP_NAMES.append(name)
                continue

            m = _DAILY_LOG_RE.match(name)
            if m:
                # Extract the command name (everything before _YYYY-MM-DD).
                # build_ats_slug_list_YYYY-MM-DD.log is a monthly-run command
                # written in legacy YYYY-MM-DD format — give it monthly retention.
                cmd_name = m.group(1)
                cutoff   = (monthly_cutoff if cmd_name in _MONTHLY_COMMANDS
                            else daily_cutoff)
                if mtime < cutoff:
                    entry.unlink(missing_ok=True)
                    deleted += 1
                    _CLEANUP_NAMES.append(name)
                continue

            if _ROTATION_LOG_RE.match(name):
                # TimedRotatingFileHandler backups from long-running processes:
                #   pipeline.log.2026-05-01
                #   scheduler_2026-05-06.log.2026-05-10
                #   domain_enrichment_worker.log.2026-08-13
                # Worker processes get extended retention (30d vs 14d).
                is_worker = any(name.startswith(w) for w in _WORKER_COMMANDS)
                cutoff = worker_cutoff if is_worker else daily_cutoff
                if mtime < cutoff:
                    entry.unlink(missing_ok=True)
                    deleted += 1
                    _CLEANUP_NAMES.append(name)
                continue

            if name.endswith(".log"):
                # Plain undated logs: scheduler.log, fullscan.log, pipeline.log
                # These are written by long-running processes whose mtime is
                # always "now" while the process runs.  They are only deleted
                # once the process stops and the file stops being written to.
                is_worker = any(name.startswith(w) for w in _WORKER_COMMANDS)
                cutoff = worker_cutoff if is_worker else daily_cutoff
                if mtime < cutoff:
                    entry.unlink(missing_ok=True)
                    deleted += 1
                    _CLEANUP_NAMES.append(name)

        except OSError:
            errors += 1

    return deleted, errors


# ─────────────────────────────────────────
# PUBLIC API
# ─────────────────────────────────────────

def init_logging(command: str = "pipeline") -> None:
    """
    Call once at the top of each pipeline entry point.

    Args:
        command: short name matching the CLI flag, e.g.
                 "monitor"            → logs/monitor_YYYY-MM-DD.log
                 "detect"             → logs/detect_YYYY-MM-DD.log
                 "sync"               → logs/sync_YYYY-MM-DD.log
                 "scheduler"          → logs/scheduler.log (rotates nightly)
                 "api"               → logs/api.log (rotates nightly)
                 "monthly"            → logs/monthly_YYYY-MM.log
                 "enrich"             → logs/enrich_YYYY-MM.log
                 "build_ats_slug_list"→ logs/build_ats_slug_list_YYYY-MM.log

    Monthly commands (in _MONTHLY_COMMANDS) use YYYY-MM filenames so all
    runs within the same month append to the same file.  Everything else
    uses YYYY-MM-DD (one file per day).

    A catch-all pipeline_YYYY-MM-DD.log is always written alongside the
    command-specific file — useful for grepping across all commands in a day.
    """
    global _active_command, _initialized
    if _initialized:
        return

    _active_command = command
    _initialized    = True

    LOG_DIR.mkdir(parents=True, exist_ok=True)

    # Run cleanup before configuring handlers so the stats can be logged below.
    # Stamp _last_log_cleanup so cleanup_logs_if_due() treats this as the last
    # run and waits a full 24h before triggering again.
    global _last_log_cleanup
    _deleted, _errors = _cleanup_old_logs()
    _last_log_cleanup = time.time()

    root = logging.getLogger()
    root.setLevel(LOG_LEVEL)

    # Remove any handlers added by third-party libs before we configure
    root.handlers.clear()

    human_formatter = logging.Formatter(LOG_FORMAT, datefmt=DATE_FORMAT)
    json_formatter  = JsonFormatter()

    # ── 1. Console handler ──────────────────────────────────────────
    # Only active when running interactively (TTY present).
    # Under cron, stdout is NOT a TTY, so we skip this handler.
    # Console stays human-readable (pipe-delimited) for operator UX.
    # File handlers always use JSON so log files are machine-parseable.
    # sys.stdout is None under pythonw.exe / other no-console launchers
    # (e.g. the mobile relay's Startup-folder auto-launch) — guard against
    # that so init_logging() doesn't crash before any handler is attached.
    if sys.stdout is not None and sys.stdout.isatty():
        console = logging.StreamHandler(sys.stdout)
        console.setLevel(LOG_LEVEL)
        console.setFormatter(human_formatter)
        root.addHandler(console)

    # ── 2. Command-specific log file ────────────────────────────────
    # The scheduler is the only long-running process that reliably crosses
    # midnight, so it uses TimedRotatingFileHandler on a fixed base name
    # (scheduler.log).  At midnight the handler renames the file to
    # scheduler.log.YYYY-MM-DD and opens a fresh scheduler.log, keeping
    # each day's entries in a separate file with an unambiguous name.
    # backupCount=0 disables the handler's own deletion — _cleanup_old_logs()
    # owns the 14-day retention for *.log.YYYY-MM-DD files.
    #
    # All other commands are short-lived cron processes that terminate in
    # minutes and are never alive at midnight, so TimedRotatingFileHandler
    # would never fire for them.  They use plain FileHandler on a dated
    # filename; _cleanup_old_logs() handles deletion at startup instead.
    if command in _LONG_RUNNING_COMMANDS:
        # Multi-instance workers (e.g. domain_enrichment_worker@1, @2) inject
        # WORKER_INSTANCE=%i via their systemd unit. Include the instance suffix
        # in the filename so each instance gets its own file and TimedRotatingFileHandler
        # — two handlers on the same path race on midnight rotation.
        _instance = os.environ.get("WORKER_INSTANCE", "")
        _suffix = f"_{_instance}" if _instance else ""
        command_file = LOG_DIR / f"{command}{_suffix}.log"
        file_handler = SharedTimedRotatingFileHandler(
            command_file,
            when="midnight",
            backupCount=0,       # _cleanup_old_logs() handles deletion
            encoding="utf-8",
        )
    else:
        date_fmt     = "%Y-%m" if command in _MONTHLY_COMMANDS else "%Y-%m-%d"
        today        = datetime.now().strftime(date_fmt)
        command_file = LOG_DIR / f"{command}_{today}.log"
        file_handler = logging.FileHandler(command_file, mode="a", encoding="utf-8")

    file_handler.setLevel(LOG_LEVEL)
    file_handler.setFormatter(json_formatter)

    # ── 3. Catch-all pipeline_YYYY-MM-DD.log ────────────────────────
    # Always-on daily file — useful for grepping across all commands.
    # Dated format ensures it is subject to the same 14-day cleanup
    # as other daily logs.  One file per calendar day.
    today_daily   = datetime.now().strftime("%Y-%m-%d")
    pipeline_file = LOG_DIR / f"pipeline_{today_daily}.log"

    # Guard: when command == "pipeline" both paths resolve to the same file.
    # Adding two FileHandlers to the same path would duplicate every log line.
    # In that case skip the command-specific handler and rely on the catchall.
    if command_file != pipeline_file:
        root.addHandler(file_handler)

    # Long-running processes use TimedRotatingFileHandler that already captures
    # everything. Attaching a plain FileHandler for pipeline_<date>.log would
    # cause it to grow indefinitely (never rotated). Skip the catch-all for
    # long-running commands so output goes only through their rotating log.
    if command not in _LONG_RUNNING_COMMANDS:
        catchall = logging.FileHandler(pipeline_file, mode="a", encoding="utf-8")
        catchall.setLevel(LOG_LEVEL)
        catchall.setFormatter(json_formatter)
        root.addHandler(catchall)

    # ── 4. Silence noisy third-party loggers ───────────────────────
    # These would flood DEBUG output with HTTP wire traces.
    for noisy in ("urllib3", "requests", "urllib3.connectionpool",
                  "google.auth", "google.oauth2", "gspread"):
        logging.getLogger(noisy).setLevel(logging.WARNING)

    _log = logging.getLogger(__name__)
    _log.info(
        "Logging initialised — command=%s level=DEBUG file=%s",
        command, command_file.name
    )
    if _deleted or _errors:
        _log.info(
            "Log cleanup ran at startup — deleted=%d errors=%d files=%s",
            _deleted, _errors, ",".join(_CLEANUP_NAMES[:50]),
        )


_last_log_cleanup: float = 0.0
_LOG_CLEANUP_INTERVAL_S: float = 86400.0  # 24 h


def cleanup_logs_if_due() -> None:
    """
    Prune rotated log files older than 14 days if 24 hours have elapsed since
    the last run. Intended for long-running processes (scheduler) that are never
    restarted and would otherwise never re-trigger the startup cleanup in
    init_logging(). Safe to call frequently — is a no-op until the interval elapses.
    """
    global _last_log_cleanup
    now = time.time()
    if now - _last_log_cleanup < _LOG_CLEANUP_INTERVAL_S:
        return
    _log = logging.getLogger(__name__)
    try:
        deleted, errors = _cleanup_old_logs()
        _last_log_cleanup = now  # only advance after success so failures retry
        if deleted or errors:
            _log.info(
                "logger: periodic log cleanup — deleted=%d errors=%d files=%s",
                deleted, errors, ",".join(_CLEANUP_NAMES[:50]),
            )
    except Exception as _exc:
        _log.warning("logger: periodic log cleanup failed — will retry next interval: %s", _exc)


def get_logger(name: str) -> logging.Logger:
    """
    Return a logger for the given module.

    Use as:
        logger = get_logger(__name__)

    This works correctly whether or not init_logging() has been
    called yet — the root logger will pick up handlers lazily.
    """
    return logging.getLogger(name)
