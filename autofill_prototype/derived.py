"""Derived slots (design 4.2): read-only answers worked out from the jobs and schools lists.

  derived_latest_company   the employer of the first (most recent) job
  derived_latest_title     the title of that job
  derived_full_name        first name and last name together
  derived_job_count        how many jobs are listed
  derived_highest_degree   the highest degree among the schools (levels come from config)

compute() gives the values; Store writes them into the profile as data and refuses to change them
from a form: the fix is made in the list on the profile page.
"""
import re

import derived_settings as settings

PREFIX = "derived_"


def _entries(profile, name):
    return [e for e in profile.get(name) or [] if isinstance(e, dict) and any(str(v).strip() for v in e.values())]


def _first(entry, *names):
    return next((str(entry[n]).strip() for n in names if str(entry.get(n) or "").strip()), "")


def _latest(profile, *names):
    jobs = _entries(profile, "jobs")
    return _first(jobs[0], *names) if jobs else ""


def _words(text):
    """Lower-case words with dots dropped, so "B.S." and "BS" read the same."""
    return re.findall(r"[a-z0-9]+", text.lower().replace(".", ""))


def _levels():
    return [[_words(alias) for alias in level.split("|") if alias.strip()]
            for level in settings.DEGREE_LEVELS.split(",") if level.strip()]


def _is_level(degree, level):
    """Whether the degree names one of the level's words; an alias of two words ("high school") is a phrase."""
    padded = " %s " % " ".join(_words(degree))
    return any(alias and " %s " % " ".join(alias) in padded for alias in level)


def _highest_degree(profile):
    best, best_rank = "", -1
    for school in _entries(profile, "schools"):
        degree = _first(school, "degree")
        rank = max((i for i, level in enumerate(_levels()) if _is_level(degree, level)), default=-1)
        if degree and rank > best_rank:
            best, best_rank = degree, rank
    return best


def _full_name(profile):
    """First and last name, both or nothing."""
    parts = [str(profile.get(k) or "").strip() for k in ("first_name", "last_name")]
    return " ".join(parts) if all(parts) else ""


RULES = {
    PREFIX + "full_name": _full_name,
    PREFIX + "latest_company": lambda p: _latest(p, "employer", "company"),
    PREFIX + "latest_title": lambda p: _latest(p, "title"),
    PREFIX + "job_count": lambda p: str(len(_entries(p, "jobs"))),
    PREFIX + "highest_degree": _highest_degree,
}


def is_derived(root):
    return root in RULES


def compute(profile):
    """{derived root: value} for the profile as it is now."""
    return {root: rule(profile) for root, rule in RULES.items()}
