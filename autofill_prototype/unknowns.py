"""Page shapes the extension did not understand: kept once each, and you are emailed when one is new.

The extension sends structure only (site, what went wrong, the problems left, how the page is built:
its boxes and buttons with their kinds and labels), never your answers.
Records go to <data dir>/unknowns.jsonl; the same shape is never recorded or emailed twice.
(Later this moves to a table on the VM, step 8 of the build order; the email stays.)
"""
import hashlib
import json
import os
import threading

from request_log import logger
from tables import DATA

FILE = os.path.join(DATA, "unknowns.jsonl")
LABELS_MAX = 12
TEXT_MAX = 200
PROBLEMS_MAX = 40
EVIDENCE_CHOICES_MAX = 12   # choices kept per failure (the extension sends fewer)
STRUCTURE_MAX = 60000   # characters of the page structure kept; a longer one is cut off, not refused
EMAIL_ITEMS_MAX = 40    # boxes and buttons listed in the email (the file has them all)


def _clean(body):
    text = lambda value: str(value or "")[:TEXT_MAX]
    return {
        "host": text(body.get("host")).lower(),
        "path": text(body.get("path")),
        "what": text(body.get("what")),
        "labels": [text(label) for label in (body.get("labels") or [])[:LABELS_MAX]],
        "problems": [{"label": text(p.get("label")), "problem": text(p.get("problem")),
                      "evidence": _evidence(p.get("evidence"))}
                     for p in (body.get("problems") or [])[:PROBLEMS_MAX] if isinstance(p, dict)],
        "structure": _structure(body.get("structure")),
    }


def _number(value):
    return value if isinstance(value, int) and not isinstance(value, bool) else 0


def _evidence(value):
    """What the page showed when a box failed (extension evidence.js), as plain fields: kept as sent.

    Fixed shape, so each field can become a column when this moves to Postgres:
      box, open, busy (text); box_chars_now, typed_chars, lookups, empty_lookups (numbers);
      seen = {total, box_chars, choices: [{text, is}]} or None, with is = "", "same", "start", "first part".
    Lengths and the page's own choices only, never an answer.
    """
    if not isinstance(value, dict):
        return None
    text = lambda v: str(v or "")[:TEXT_MAX]
    seen = value.get("seen")
    if isinstance(seen, dict):
        seen = {"total": _number(seen.get("total")), "box_chars": _number(seen.get("boxChars")),
                "choices": [{"text": text(c.get("text")), "is": text(c.get("is"))}
                            for c in (seen.get("choices") or [])[:EVIDENCE_CHOICES_MAX] if isinstance(c, dict)]}
    else:
        seen = None
    return {"box": text(value.get("box")), "open": text(value.get("open")), "busy": text(value.get("busy")),
            "box_chars_now": _number(value.get("boxCharsNow")), "typed_chars": _number(value.get("typedChars")),
            "lookups": _number(value.get("lookups")), "empty_lookups": _number(value.get("emptyLookups")),
            "seen": seen}


def evidence_text(e):
    """The evidence as one readable line (the email and the server log)."""
    if not e:
        return ""
    parts = ["box %s, %d chars now" % (e["box"], e["box_chars_now"]), "typed %d chars" % e["typed_chars"],
             "%d looks at the list (%d empty)" % (e["lookups"], e["empty_lookups"])]
    if e["open"] or e["busy"]:
        parts.append("list open=%s busy=%s" % (e["open"] or "?", e["busy"] or "?"))
    seen = e["seen"]
    if seen:
        listed = " ; ".join("%d. %s%s" % (i + 1, c["text"], " [box = %s]" % c["is"] if c["is"] else "")
                            for i, c in enumerate(seen["choices"]))
        parts.append("last choices seen (%d, box %d chars then): %s" % (seen["total"], seen["box_chars"], listed))
    else:
        parts.append("no choices were ever seen")
    return " | ".join(parts)


def _structure(value):
    """The page structure as sent, unless it is far too big (then a note, so the record stays small)."""
    if not isinstance(value, dict):
        return {}
    if len(json.dumps(value)) > STRUCTURE_MAX:
        return {"url": str(value.get("url", ""))[:TEXT_MAX], "note": "too large to keep"}
    return value


def _signature(record):
    """The same site, the same trouble and the same boxes are one shape (the page's own path varies per job)."""
    key = json.dumps([record["host"], record["what"], sorted(record["labels"])])
    return hashlib.sha1(key.encode()).hexdigest()


def _box_line(box):
    kind = "/".join(part for part in (box.get("tag"), box.get("type"), box.get("role"), box.get("widget")) if part)
    flags = ", ".join(name for name in ("required", "disabled") if box.get(name))
    extra = ", ".join("%s=%s" % (name, box[name]) for name in ("popup", "autocomplete") if box.get(name))
    choices = ("  choices: %s" % ", ".join(box["choices"])) if box.get("choices") else ""
    return "  - %s [%s]%s%s%s   in %s" % (box.get("label") or "(no label)", kind, " " + flags if flags else "",
                                         " " + extra if extra else "", choices, box.get("parents", ""))


def _button_line(button):
    kind = "/".join(part for part in (button.get("tag"), button.get("type"), button.get("role")) if part)
    return "  - %r [%s]%s   in %s" % (button.get("text", ""), kind, " disabled" if button.get("disabled") else "",
                                    button.get("parents", ""))


def email_text(record):
    structure = record.get("structure") or {}
    boxes = structure.get("boxes", [])
    buttons = structure.get("buttons", [])
    lines = [
        "The autofill did not understand a page. Structure only, no answers:",
        "",
        "Site: %s" % record["host"],
        "Page: %s" % record["path"],
        "What happened: %s" % record["what"],
        "Boxes named: %s" % (", ".join(record["labels"]) or "none"),
    ]
    if record.get("problems"):
        lines += ["", "Left for you:"]
        for p in record["problems"]:
            lines.append("  - %s: %s" % (p["label"], p["problem"]))
            if p.get("evidence"):
                lines.append("      the page showed: %s" % evidence_text(p["evidence"]))
    if boxes:
        lines += ["", "Boxes on the page (%d):" % len(boxes)] + [_box_line(b) for b in boxes[:EMAIL_ITEMS_MAX]]
    if buttons:
        lines += ["", "Buttons on the page (%d):" % len(buttons)] + [_button_line(b) for b in buttons[:EMAIL_ITEMS_MAX]]
    lines += ["", "The full record is in unknowns.jsonl in the autofill data folder."]
    return "\n".join(lines)


class Unknowns:
    def __init__(self, notify, path=FILE):
        self.path = path
        self.notify = notify   # notify(subject, text): sends the email
        self.lock = threading.Lock()
        self.pending = {}   # signature -> the record whose email was not sent yet: tried again when it recurs
        self.sending = set()   # signatures with an email under way
        self.seen = self._load()

    def _load(self):
        """The signatures kept. A record cut short (the server stopped while writing) is reported and left out,
        and its line is ended, so the next record starts on a line of its own."""
        if not os.path.exists(self.path):
            return set()
        seen, unreadable, emailed = set(), 0, set()
        with open(self.path, encoding="utf-8") as f:
            for line in f:
                if not line.strip():
                    continue
                try:
                    saved = json.loads(line)
                    signature = saved["signature"]
                except (ValueError, KeyError, TypeError):
                    unreadable += 1
                    continue
                seen.add(signature)
                if saved.get("emailed"):   # the line written once the email went out
                    emailed.add(signature)
                else:
                    self.pending[signature] = saved
        for signature in emailed:
            self.pending.pop(signature, None)
        if unreadable:
            logger.warning("%d unreadable record(s) in %s were left out", unreadable, self.path)
        with open(self.path, "rb+") as f:
            f.seek(0, os.SEEK_END)
            if f.tell():
                f.seek(-1, os.SEEK_END)
                if f.read(1) != b"\n":
                    f.write(b"\n")
        return seen

    def record(self, body):
        """Keeps a new shape and emails it; says whether it was new."""
        record = _clean(body)
        record["signature"] = _signature(record)
        signature = record["signature"]
        with self.lock:
            new = signature not in self.seen
            if new:
                self._append(record)
                self.seen.add(signature)
                self.pending[signature] = record
            to_send = self.pending.get(signature) if signature not in self.sending else None
            if to_send:
                self.sending.add(signature)
        if new:
            logger.info("new page shape on %s (%s): kept in %s, emailing", record["host"], record["what"], self.path)
        # the email is slow and may fail: neither may hold up the fill. A shape whose email failed is tried
        # again each time it comes back, until one goes out.
        if to_send:
            threading.Thread(target=self._email, args=(to_send,), daemon=True).start()
        return new

    def _append(self, entry):
        os.makedirs(os.path.dirname(self.path), exist_ok=True)
        with open(self.path, "a", encoding="utf-8") as f:
            f.write(json.dumps(entry) + "\n")

    def _email(self, record):
        signature = record["signature"]
        sent = False
        try:
            sent = self.notify("Autofill: new page shape on %s" % record["host"], email_text(record))
        finally:
            with self.lock:
                self.sending.discard(signature)
                if sent:
                    self.pending.pop(signature, None)
                    self._append({"signature": signature, "emailed": True})   # a restart does not send it again
        logger.info("email about the page shape on %s: %s", record["host"], "sent" if sent else "NOT sent (see the warning above)")
