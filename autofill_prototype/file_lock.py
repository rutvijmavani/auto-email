"""One process at a time on a file, across processes (the training run and the resets must not overlap)."""
import contextlib
import os
import time

try:
    import msvcrt
except ImportError:   # not Windows
    msvcrt = None
    import fcntl


WAIT_SECONDS = 30.0   # how long waiting() tries before giving up
POLL_SECONDS = 0.05


def _lock(f):
    if msvcrt:
        msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
    else:
        fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)


def _unlock(f):
    if msvcrt:
        f.seek(0)
        msvcrt.locking(f.fileno(), msvcrt.LK_UNLCK, 1)
    else:
        fcntl.flock(f, fcntl.LOCK_UN)


@contextlib.contextmanager
def exclusive(path, busy_message):
    """Holds the lock on `path` while the block runs; SystemExit(busy_message) when another process holds it.
    The lock goes when the process ends, so a crash never leaves it stuck."""
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "a+b") as f:
        f.seek(0)
        try:
            _lock(f)
        except OSError:
            raise SystemExit(busy_message)
        try:
            yield
        finally:
            _unlock(f)


@contextlib.contextmanager
def waiting(path, busy_message):
    """Like exclusive(), but waits (up to WAIT_SECONDS) for the other process to let go: for a short
    read-change-write of a shared file, held only for that. TimeoutError(busy_message) when it never lets go
    (not SystemExit: a server request must be able to answer with an error)."""
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "a+b") as f:
        deadline = time.monotonic() + WAIT_SECONDS
        while True:
            f.seek(0)
            try:
                _lock(f)
                break
            except OSError:
                if time.monotonic() >= deadline:
                    raise TimeoutError(busy_message)
                time.sleep(POLL_SECONDS)
        try:
            yield
        finally:
            _unlock(f)
