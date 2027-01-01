"""What the server writes in its log for each request: what came in, what it did, how long it took.

Never an answer: the log holds counts, the company, question wordings and how each was matched
(logs/autofill_server_*.log through the project's logger; the same lines show on the screen).
Each request writes two lines, so a request that hangs or crashes is still seen: "-> /fill ..." when it
arrives and "<- /fill ..." when it is done.
"""
import os
import sys
import traceback

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from logger import get_logger  # noqa: E402

logger = get_logger("autofill_server")

SHOWN_MAX = 60   # characters of a wording or a company name in one line


def _cut(text):
    return str(text or "")[:SHOWN_MAX]


LEVELS = {"info": logger.info, "warn": logger.warning, "error": logger.error}
LOG_TEXT_MAX = 20000  # characters of one line the extension wants in the log (a whole fill's result fits)


def extension_line(body):
    """A line the extension asks to have written (a step it took, or one that went wrong): one line, no answers."""
    write = LEVELS.get(body.get("level"), logger.info)
    write("[extension] %s @ %s: %s", str(body.get("where") or "?")[:SHOWN_MAX], _cut(body.get("host")),
          " ".join(str(body.get("what") or "").split())[:LOG_TEXT_MAX])


def arrived(path, body):
    """The line written when a request comes in."""
    if path == "/log":
        return extension_line(body)
    company = _cut(body.get("company"))
    if path == "/fill":
        what = "%d questions" % len(body.get("questions") or [])
    elif path == "/save":
        what = "%d answers" % len(body.get("answers") or [])
    elif path == "/choose":
        what = "list %r, %d choices" % (_cut(body.get("label")), len(body.get("options") or []))
    elif path == "/company":
        what = "%d candidates %r" % (len(body.get("candidates") or []), body.get("candidates") or [])
    elif path == "/unknown":
        what = "%s: %s" % (_cut(body.get("host")), _cut(body.get("what")))
    elif path == "/step":
        click = body.get("click") or {}
        what = "%s: a click on %r (id %r) was judged %r (via %s, answers seen going out: %s, page reloaded: %s)" % (
            _cut(body.get("host")), _cut(click.get("text")), _cut(click.get("id")), body.get("verdict"),
            body.get("via"), body.get("sent"), body.get("afterReload"))
    else:
        what = ""
    logger.info("-> %s company=%r %s", path, company, what)


def _fill_lines(body, result):
    asked = {q["id"]: q for q in body.get("questions") or []}
    answers = result.get("answers") or []
    filled = [a for a in answers if a.get("value")]
    logger.info("<- /fill answered %d of %d questions (%d stay blank)",
                len(filled), len(asked), len(asked) - len(filled))
    for a in answers:   # one line per question, so "why was this left blank" can be read here
        logger.info("   %-60s %s", _cut((asked.get(a["id"]) or {}).get("label")), a.get("how"))


def done(path, body, result, seconds):
    """The line written when a request has been answered."""
    if path == "/log":
        return   # the line itself was the whole request
    if path == "/fill":
        _fill_lines(body, result)
    elif path == "/save":
        logger.info("<- /save kept %d of %d answers for %r", result.get("saved", 0),
                    len(body.get("answers") or []), _cut(body.get("company")))
    elif path == "/choose":
        logger.info("<- /choose %s for list %r", result.get("method") or "no choice made", _cut(body.get("label")))
    elif path == "/history":
        logger.info("<- /history %d jobs, %d schools", len(result.get("work") or []), len(result.get("school") or []))
    elif path == "/unknown":
        logger.info("<- /unknown %s", "new page shape" if result.get("new") else "seen before")
    elif path == "/company":
        logger.info("<- /company picked %r (%s)", result.get("company"), result.get("how"))
    logger.info("   %s took %.1f s", path, seconds)


def refused(path, host, origin):
    logger.warning("refused %s (Host %r, Origin %r): only this PC and the extension may ask", path, host, origin)


def rejected(path, reason):
    """A request that was turned away before it was used; `reason` is a sentence of ours (field names, sizes)."""
    logger.warning("%s rejected: %s", path, reason)


def failed(path, error):
    """A request that crashed. The exception's own text can hold an answer, so the log gets its type and the
    places in the code it passed through, never its message or the values in those frames."""
    frames = traceback.extract_tb(error.__traceback__)[-6:]
    where = " <- ".join("%s:%d %s" % (os.path.basename(f.filename), f.lineno, f.name) for f in reversed(frames))
    logger.error("%s failed: %s at %s", path, type(error).__name__, where or "?")
