"""Picks the company from the rules' candidate names and the names the model found in the page.

Pure rules, no model here (the model is company_model.py), so they are easy to test.
docs/autofill-company-name-design.md, section 3.

A model name is "about" a candidate when it says the same thing: the same letters, or one holds the
other as whole words ("Goldman Sachs" is inside "The Goldman Sachs Group"). A candidate's score is
the number of times the model found names about it. The highest score wins; a tie goes to the
earlier candidate, because the rules put the best-supported name first. With no candidates, the name
the model found most often wins, unless it is a job title.
"""
import re


def _words(name):
    return re.findall(r"[^\W_]+", name.lower())


def _flat(name):
    return "".join(_words(name))


def _holds(big, small):
    """small is a run of neighbouring whole words inside big."""
    return any(big[at:at + len(small)] == small for at in range(len(big) - len(small) + 1))


def about(a, b):
    """Two names that say the same thing, or one holds the other as whole words."""
    wa, wb = _words(a), _words(b)
    if not wa or not wb:
        return False
    return _flat(a) == _flat(b) or _holds(wa, wb) or _holds(wb, wa)


def score(candidate, counts):
    return sum(n for name, n in counts.items() if about(candidate, name))


def tally(candidates, counts):
    """Every name the pick looked at, with how many times the model found a name about it:
    the rules' candidates in their order, or, when the rules gave none, the model's own names."""
    if candidates:
        return [{"name": c, "model_count": score(c, counts)} for c in candidates]
    return [{"name": name, "model_count": n} for name, n in counts.items()]


def _model_top(counts, titles):
    """The name the model found most often that is no job title ('' when none). First found wins ties."""
    job_titles = {_flat(t) for t in titles}
    for name, _ in sorted(counts.items(), key=lambda item: -item[1]):
        if _flat(name) not in job_titles:
            return name
    return ""


def choose(candidates, counts, titles, hint=False):
    """candidates: names in the rules' order. counts: {model name: times found}, first found first.
    titles: the job's titles. hint: the one candidate is only a hint (it may be a longer label than the
    name): the model's own top name is used when it says the same thing as the candidate.
    Returns (name, how); how is candidate, model or none."""
    if candidates and hint:
        top = _model_top(counts, titles)
        return (top, "model") if top and about(top, candidates[0]) else (candidates[0], "candidate")
    if candidates:
        best = max(range(len(candidates)), key=lambda i: (score(candidates[i], counts), -i))
        return candidates[best], "candidate"
    top = _model_top(counts, titles)
    return (top, "model") if top else ("", "none")
