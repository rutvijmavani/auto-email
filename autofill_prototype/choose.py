"""Which choice in a form's list means the stored answer (design doc, section 13).

The extension tries the same text first; this is asked only when that fails.
States and countries are looked up; any other list goes to the NLI model. Blank is better than wrong.
"""
import os
import re
from functools import lru_cache

NLI_THRESHOLD = float(os.environ.get("AUTOFILL_NLI_THRESHOLD", "0.5"))
# the model compares one choice at a time, so a longer list would slow the fill
NLI_MAX_CHOICES = int(os.environ.get("AUTOFILL_NLI_MAX_CHOICES", "20"))
COUNTRY_ALIASES = {"usa": "US", "united states of america": "US", "uk": "GB"}
KIND_WORDS = {"state": re.compile(r"\bstate\b", re.I), "country": re.compile(r"\bcountry\b", re.I)}


def key(text):
    return re.sub(r"\s+", " ", (text or "").replace(".", "")).strip().lower()


@lru_cache(maxsize=None)
def places(kind):
    """Every way of writing a US state or a country -> its code."""
    if kind == "state":
        import geonamescache
        states = geonamescache.GeonamesCache().get_us_states()
        return {key(w): code for code, s in states.items() for w in (code, s["name"])}
    import pycountry
    names = {key(getattr(c, a)): c.alpha_2 for c in pycountry.countries
             for a in ("alpha_2", "alpha_3", "name", "official_name", "common_name") if hasattr(c, a)}
    names.update(COUNTRY_ALIASES)
    return names


def place(text, kind):
    """The code the text names, or None. "(US) New Jersey", "NJ - New Jersey", "United States +1"."""
    bare = re.sub(r"\([^)]*\)|\+\d[\d-]*", " ", text or "")
    codes = {places(kind).get(key(part)) for part in re.split(r"\s[-–—]\s", bare) if key(part)}
    # every part must name the same place: "Newark - New Jersey" is not the state
    return codes.pop() if len(codes) == 1 else None


def choose(question, value, root, options, nli):
    """(choice, method), or (None, "") to leave it blank.

    nli: list of (premise, hypothesis) -> how sure each premise implies its hypothesis (0 to 1).
    """
    options = list(dict.fromkeys(o for o in options if o))
    for kind, words in KIND_WORDS.items():
        code = place(value, kind) if root == kind or words.search(question) else None
        if code:  # a state or country: the lookup's word is final, the model is not asked
            found = [o for o in options if place(o, kind) == code]
            return (found[0], "lookup") if len(found) == 1 else (None, "")
    if not value or not options or len(options) > NLI_MAX_CHOICES:
        return None, ""

    def say(answer):
        return "Question: %s Answer: %s." % (question, answer)

    scores = nli([(say(value), say(o)) for o in options] + [(say(o), say(value)) for o in options])
    best = [max(scores[i], scores[i + len(options)]) for i in range(len(options))]
    sure = [o for o, s in zip(options, best) if s >= NLI_THRESHOLD]
    return (sure[0], "nli") if len(sure) == 1 else (None, "")
