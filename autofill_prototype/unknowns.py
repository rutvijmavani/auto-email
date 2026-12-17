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

from tables import DATA

FILE = os.path.join(DATA, "unknowns.jsonl")
LABELS_MAX = 12
TEXT_MAX = 200
PROBLEMS_MAX = 40
STRUCTURE_MAX = 60000   # characters of the page structure kept; a longer one is cut off, not refused
EMAIL_ITEMS_MAX = 40    # boxes and buttons listed in the email (the file has them all)


def _clean(body):
    text = lambda value: str(value or "")[:TEXT_MAX]
    return {
        "host": text(body.get("host")).lower(),
        "path": text(body.get("path")),
        "what": text(body.get("what")),
        "labels": [text(label) for label in (body.get("labels") or [])[:LABELS_MAX]],
        "problems": [{"label": text(p.get("label")), "problem": text(p.get("problem"))}
                     for p in (body.get("problems") or [])[:PROBLEMS_MAX] if isinstance(p, dict)],
        "structure": _structure(body.get("structure")),
    }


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
        lines += ["", "Left for you:"] + ["  - %s: %s" % (p["label"], p["problem"]) for p in record["problems"]]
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
        self.seen = self._load()

    def _load(self):
        if not os.path.exists(self.path):
            return set()
        with open(self.path, encoding="utf-8") as f:
            return {json.loads(line)["signature"] for line in f if line.strip()}

    def record(self, body):
        """Keeps a new shape and emails it; says whether it was new."""
        record = _clean(body)
        record["signature"] = _signature(record)
        with self.lock:
            if record["signature"] in self.seen:
                return False
            os.makedirs(os.path.dirname(self.path), exist_ok=True)
            with open(self.path, "a", encoding="utf-8") as f:
                f.write(json.dumps(record) + "\n")
            self.seen.add(record["signature"])
        # the email is slow and may fail: neither may hold up the fill
        threading.Thread(target=self.notify, args=("Autofill: new page shape on %s" % record["host"], email_text(record)),
                         daemon=True).start()
        return True
