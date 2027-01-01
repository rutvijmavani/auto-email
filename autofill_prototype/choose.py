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
LOCATION_ROOTS = {"city", "location"}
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
    # [^()]*: a scan for the closing bracket stops at the next opening one, so a text of many "(" stays linear.
    bare = re.sub(r"\([^()]*\)|\+\d[\d-]*", " ", text or "")
    codes = {places(kind).get(key(part)) for part in re.split(r"\s[-–—]\s", bare) if key(part)}
    # every part must name the same place: "Newark - New Jersey" is not the state
    return codes.pop() if len(codes) == 1 else None


def states_and_country(parts):
    """(the states, the country) the components after the city name. With two or more components the last one
    that names a country is the country ("Toronto, ON, CA" is Canada, not California), and the rest are states;
    one component alone is a state when it can be one ("Boston, MA")."""
    country = place(parts[-1], "country") if len(parts) >= 2 else None
    states = parts[:-1] if country else parts
    return {place(part, "state") for part in states} - {None}, country


def in_home_state(value, options, home_state):
    """The one place of a list of "City, ST, Country" results that is the saved city in the saved state.
    A search box answers "Boston" with Boston in several states and countries; the saved state tells which.
    The state written in the answer itself ("Boston, MA") wins over the profile's."""
    city, *rest = [part.strip() for part in (value or "").split(",")]
    # the state is the one component of the result that names a state ("Boston, MA, USA"); the saved state
    # is used only when the result names none
    named, country = states_and_country(rest)
    if len(named) > 1:
        return None
    wanted = next(iter(named), None) or place(home_state, "state")
    if not city or not wanted:
        return None
    found = []
    for o in options:
        states, o_country = states_and_country([part.strip() for part in o.split(",")[1:]])
        # a country written in the saved answer must be the option's too, when the option names one
        if key(o.split(",")[0]) == key(city) and wanted in states and (not country or not o_country or country == o_country):
            found.append(o)
    return found[0] if len(found) == 1 else None


def choose(question, value, root, options, nli, home_state=""):
    """(choice, method), or (None, "") to leave it blank.

    nli: list of (premise, hypothesis) -> how sure each premise implies its hypothesis (0 to 1).
    home_state: the profile's state, to tell apart places of the same name.
    """
    options = list(dict.fromkeys(o for o in options if o))
    near = in_home_state(value, options, home_state) if root in LOCATION_ROOTS else None
    if near:
        return near, "home"
    # a root that is itself a kind decides it; the question's words decide only when the root is no kind
    kinds = [root] if root in KIND_WORDS else [k for k, w in KIND_WORDS.items() if w.search(question)]
    for kind in kinds:
        code = place(value, kind)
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
