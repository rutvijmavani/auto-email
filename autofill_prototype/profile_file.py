"""Everything about you, in one file: profile.json in the data folder.

  {"first_name": "...", "q10": "...",   one answer per name (q.. = a question seen on a form)
   "jobs": [...], "schools": [...]}     the lists history.py reads

It stands for the one JSON profile per user that the design keeps in the database.
"""
import json
import os

NAME = "profile.json"
def has_content(entry):
    """A row of a list (a job, a school) that holds something: an empty cell (null, "", spaces) is nothing."""
    return isinstance(entry, dict) and any(v is not None and str(v).strip() for v in entry.values())


LISTS = ("jobs", "schools")  # every other name in the file is an answer


def read_profile(folder):
    """The whole profile; {} when there is none yet. A file that cannot be read stops the request,
    so it is never written over."""
    path = os.path.join(folder, NAME)
    if not os.path.exists(path):
        return {}
    with open(path, encoding="utf-8-sig") as f:
        try:
            return json.load(f)
        except ValueError as e:
            raise ValueError("%s is not valid JSON: %s" % (NAME, e)) from e


def _dump(path, data):
    with open(path + ".tmp", "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, ensure_ascii=False)
    os.replace(path + ".tmp", path)


def write_profile(folder, profile):
    _dump(os.path.join(folder, NAME), profile)


# Where each answer came from (design 4.2, 11.4): {name: {"previous": value it replaced, "written_by": wording}}.
# The database keeps this inside the profile column; the files keep it beside the profile.
ORIGINS_NAME = "origins.json"


def read_origins(folder):
    path = os.path.join(folder, ORIGINS_NAME)
    if not os.path.exists(path):
        return {}
    with open(path, encoding="utf-8-sig") as f:
        return json.load(f)


def write_origins(folder, origins):
    _dump(os.path.join(folder, ORIGINS_NAME), origins)
