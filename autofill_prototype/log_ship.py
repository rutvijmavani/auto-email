"""Sends this server's log lines to the VM, so its 15-minute log monitor reads them too.

The server writes logs/autofill_server.log. This reads what is new in it and posts whole lines to the
receiver on the VM (scripts/autofill_log_receiver.py) over the private Tailscale link. How far it got is
kept in a small file, so a restart, a midnight rotation or an unreachable VM loses nothing: the lines
are sent once the VM answers. With no address set (log_ship_settings.URL) nothing is sent.
"""
import hashlib
import json
import os
import threading
import urllib.error
import urllib.request

import log_ship_settings as settings


BATCH_HEADER = "X-Batch-Id"   # the receiver skips a batch id it already wrote (a retry after a lost reply)
ROTATED = object()   # the file opened is not the one with the saved inode (rotated just now): nothing is learned from it
NOT_GIVEN = object()   # _save: no fingerprint was taken earlier


def fingerprint(body):
    """Identifies the bytes of a batch, so a retry under the same id can prove it sends the same bytes."""
    return hashlib.sha256(body).hexdigest()


def post_lines(url, body, batch_id=""):
    """Sends the lines; True when the VM took them."""
    request = urllib.request.Request(url, data=body, method="POST", headers={
        "Content-Type": "text/plain; charset=utf-8", BATCH_HEADER: batch_id})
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
        self.generation = 0   # counts the times the followed file was emptied; part of every batch id
        self.limit = settings.MAX_BYTES   # the most bytes of one request; halved when the receiver says 413
        self.too_big = False   # the last send was refused by the receiver as too large (HTTP 413)
        self.tail = None   # fingerprint of the bytes just before the saved offset (None: not known, e.g. an old state)

    # -- where we stopped ---------------------------------------------------
    def _load(self):
        try:
            with open(self.state_path, encoding="utf-8") as f:
                state = json.load(f)
            pending = state.get("pending_end")
            self.generation = int(state.get("generation", 0))
            self.tail = state.get("tail")
            return (int(state["inode"]), int(state["offset"]), None if pending is None else int(pending),
                    state.get("pending_digest"), state.get("pending_tail"))
        except (OSError, ValueError, KeyError, TypeError):
            return None, 0, None, None, None

    def _save(self, inode, offset, pending_end=None, digest=None, pending_tail=None, tail=NOT_GIVEN):
        """pending_end: the end of a batch being sent, digest: the fingerprint of its bytes, pending_tail: the
        fingerprint of the bytes just before that end, taken before the send. They are kept until the VM answers,
        so a retry (also after a restart) sends exactly the same lines under the same id, even if the file has
        grown since; if the bytes are not the same any more, it is not a retry. tail: the fingerprint to keep for
        `offset` when it was taken earlier (the answer of a send); not given, it is taken from the file now."""
        tmp = self.state_path + ".tmp"
        if tail is NOT_GIVEN:
            tail = self._tail_digest(inode, offset)
        self.tail = None if tail is ROTATED else tail
        state = {"inode": inode, "offset": offset, "generation": self.generation}
        if self.tail:
            state["tail"] = self.tail
        if pending_end is not None:
            state["pending_end"] = pending_end
            if digest is not None:
                state["pending_digest"] = digest
            if pending_tail and pending_tail is not ROTATED:
                state["pending_tail"] = pending_tail
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(state, f)
        os.replace(tmp, self.state_path)

    # -- what is new --------------------------------------------------------
    def _tail_digest(self, inode, offset):
        """Fingerprint of the (at most TAIL_BYTES) bytes just before `offset` in the file with this inode; None at
        the start of a file or when the file is shorter than the offset. ROTATED when the file with this inode
        cannot be read now (it was rotated or moved since it was looked up). Kept with the offset: a log that was
        emptied and has grown past the offset again no longer has these bytes there."""
        if offset <= 0:
            return None
        path = self._file_with_inode(inode)
        if path is None:
            return ROTATED
        try:
            with open(path, "rb") as f:
                if os.fstat(f.fileno()).st_ino != inode:
                    return ROTATED
                start = max(0, offset - settings.TAIL_BYTES)
                f.seek(start)
                data = f.read(offset - start)
        except OSError:
            return ROTATED
        return fingerprint(data) if len(data) == offset - start else None

    def _same_tail(self, inode, offset):
        """False when the bytes before the saved offset are not the ones that were there (the file was replaced);
        ROTATED when that cannot be told now, which is not a change: the next round looks again."""
        if self.tail is None or offset == 0:
            return True
        digest = self._tail_digest(inode, offset)
        return digest if digest is ROTATED else digest == self.tail

    def _backups(self):
        """The midnight backups (<log>.<date>), oldest first."""
        folder, name = os.path.split(self.log_path)
        return sorted(os.path.join(folder, n) for n in os.listdir(folder) if n.startswith(name + "."))

    def _file_with_inode(self, inode):
        """The log, or its midnight backup, whichever still has this inode."""
        for path in [self.log_path] + self._backups()[::-1]:
            try:
                if os.stat(path).st_ino == inode:
                    return path
            except OSError:
                continue
        return None

    def _inode_after(self, inode, now):
        """The file to follow once the one with this inode is finished: the next backup in date order, so no
        backup is skipped, else the live log. If the followed file is gone, the oldest backup that is left."""
        followed = self._file_with_inode(inode)
        for path in self._backups():
            if followed is None or path > followed:
                try:
                    return os.stat(path).st_ino
                except OSError:
                    continue
        return now

    @staticmethod
    def _size_of(path, inode):
        """The size of the file at `path`, read from the opened file so it is the one with this inode; ROTATED
        when it cannot be opened or holds another inode (renamed since it was looked up)."""
        try:
            with open(path, "rb") as f:
                status = os.fstat(f.fileno())
        except OSError:
            return ROTATED
        return status.st_size if status.st_ino == inode else ROTATED

    def _read_pending(self, path, offset, end, inode):
        """Exactly the bytes [offset, end) of a batch that was being sent; None when the file is too short (the
        batch cannot be rebuilt); ROTATED when the file opened is not the one with this inode (rotated since it
        was looked up: the batch is kept and the next round looks again)."""
        with open(path, "rb") as f:
            if os.fstat(f.fileno()).st_ino != inode:
                return ROTATED
            f.seek(offset)
            body = f.read(end - offset)
        return body if len(body) == end - offset else None

    def _read(self, path, offset, inode):
        """Whole lines after offset, at most MAX_BYTES, as (bytes, new offset); None when the file opened is
        not the one with this inode (it was rotated since it was looked up), so nothing is read or saved."""
        with open(path, "rb") as f:
            if os.fstat(f.fileno()).st_ino != inode:
                return None
            f.seek(offset)
            chunk = f.read(self.limit)
            end = chunk.rfind(b"\n") + 1   # a line still being written is left for the next round
            if end or len(chunk) < self.limit:
                return chunk[:end], offset + end
            # A record longer than the batch size, which a 413 may have halved: one within the configured
            # maximum is sent alone.
            f.seek(offset)
            whole = f.read(settings.MAX_BYTES)
            newline = whole.find(b"\n")
            if newline >= 0:
                return whole[:newline + 1], offset + newline + 1
            if len(whole) < settings.MAX_BYTES:
                return b"", offset   # the end of that record is not written yet
            # One record longer than a whole request cannot be sent intact (the receiver would refuse the
            # request or drop the cut record), so it is skipped; it must not block every line after it.
            position = offset + len(whole)
            while True:
                more = f.read(self.limit)
                if not more:
                    return b"", offset   # the end of that record is not written yet
                newline = more.find(b"\n")
                if newline >= 0:
                    skipped = position + newline + 1
                    break
                position += len(more)
        self.logger.warning("a log line of %d bytes is longer than one request (%d) and was not sent to the VM",
                            skipped - offset, settings.MAX_BYTES)
        return b"", skipped

    def ship_once(self):
        """Sends one batch; returns True when there may be more waiting."""
        try:
            now = os.stat(self.log_path).st_ino
        except OSError:
            return False
        inode, offset, pending_end, digest, pending_tail = self._load()
        if inode is None:
            inode = now   # first run: the lines written from now on
            offset = os.path.getsize(self.log_path)
            self._save(inode, offset)
            return False
        path = self.log_path if inode == now else self._file_with_inode(inode)
        if path is None:   # the file we followed is gone: go on with the oldest one left (a new generation, so
            self.generation += 1   # a file that later reuses an inode number cannot repeat an old batch id)
            self._save(self._inode_after(inode, now), 0)
            return True
        same = self._same_tail(inode, offset)
        if same is ROTATED:   # rotated since it was looked up: the cursor and any pending batch are kept, the next
            return False      # round looks again
        size = self._size_of(path, inode)
        if size is ROTATED:   # the file at this path is not the one with the saved inode now: look again next round
            return False
        if size < offset or not same:   # the file was emptied (and may
            # have grown past the offset again): start over, as a new generation of batch ids
            self.generation += 1
            offset, pending_end = 0, None
            self._save(inode, 0)
        if pending_end is not None:   # a batch was sent and not answered: the same bytes again, the same id
            body = self._read_pending(path, offset, pending_end, inode)
            if body is ROTATED:
                return False
            if body is not None and digest is None:
                # Saved before fingerprints existed: the bytes cannot be proved to be the same ones. The same range
                # goes again under a new generation, so its id cannot be one the VM may already hold for other bytes.
                self.generation += 1
                end_tail = self._end_tail(inode, pending_end, body)
                self._save(inode, offset, pending_end, fingerprint(body), end_tail)
                return self._send_and_save(inode, offset, pending_end, body, end_tail)
            if body is not None and fingerprint(body) == digest:
                return self._send_and_save(inode, offset, pending_end, body, pending_tail)
            # The file is shorter than the batch end, or holds other bytes there: it was emptied and has grown
            # again, so the saved offset means nothing now. Start over as a new generation of batch ids.
            self.generation += 1
            offset = 0
            self._save(inode, 0)
        read = self._read(path, offset, inode)
        if read is None:   # rotated between the look-up and the open: the next round looks again
            return False
        body, new_offset = read
        if not body:
            if new_offset != offset:   # a record that cannot be sent was skipped
                self._save(inode, new_offset)
                return True
            if inode != now:   # the old file is finished: follow the next one (a new generation, as above)
                self.generation += 1
                self._save(self._inode_after(inode, now), 0)
                return True
            return False
        end_tail = self._end_tail(inode, new_offset, body)   # taken now: a rewrite during the send must show later
        self._save(inode, offset, new_offset, fingerprint(body), end_tail)   # remembered before sending: a retry sends exactly this range
        return self._send_and_save(inode, offset, new_offset, body, end_tail)

    def _end_tail(self, inode, end, body):
        """The fingerprint of the bytes just before `end`, from the batch itself when it is long enough."""
        if len(body) >= settings.TAIL_BYTES:
            return fingerprint(body[-settings.TAIL_BYTES:])
        return self._tail_digest(inode, end)

    def _send_and_save(self, inode, offset, end, body, end_tail=None):
        if not self._send(body, "%d:%d:%d:%d" % (inode, self.generation, offset, end)):   # same lines, same id
            several = body.count(b"\n") > 1
            if self.too_big and several and len(body) > settings.MIN_BYTES:
                # Refused by size, so certainly not written: the same lines are rebuilt in smaller batches
                # (whole lines, new ids) from the same start; the pending end is dropped from the state.
                self.limit = max(settings.MIN_BYTES, len(body) // 2)
                self._save(inode, offset)
                return True
            if self.too_big and not several:   # one record alone is refused: it must not block the lines after it
                self.logger.warning("a log line of %d bytes was refused by the receiver as too large and was not "
                                    "sent to the VM", len(body))
                self._save(inode, end)
                return True
            return False
        self._save(inode, end, tail=NOT_GIVEN if end_tail is None else end_tail)   # the fingerprint from before the send
        return True

    def _send(self, body, batch_id):
        self.too_big = False
        try:
            ok = self.post(self.url, body, batch_id)
        except Exception as e:   # the VM or the link is down: try again next round
            ok = False
            reason = repr(e)
            self.too_big = isinstance(e, urllib.error.HTTPError) and e.code == 413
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
