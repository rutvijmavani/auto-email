"""Your jobs and schools: the "jobs" and "schools" lists in profile.json.

  jobs     employer, title, start, end, city, state, country, zip, address, description
  schools  school, degree, major, minor, gpa, graduated, start, end, other_school

Dates: 2024-02 or 2024-02-15. Leave "end" empty for a job you still have.
"""
from datetime import datetime

import profile_file
from profile_file import read_profile

LISTS = {"work": "jobs", "school": "schools"}
# the last four are other ways a date gets typed by hand
DATE_FORMATS = ("%Y-%m-%d", "%Y-%m", "%m/%d/%Y", "%m/%Y", "%b %Y", "%B %Y", "%b-%y")


def _date(text):
    for form in DATE_FORMATS:
        try:
            when = datetime.strptime(text, form)
        except ValueError:
            continue
        return {"year": str(when.year), "month": str(when.month), "day": str(when.day) if "%d" in form else ""}
    return None


def _record(kind, entry, bad_dates):
    record = {k: "" if v is None else str(v).strip() for k, v in entry.items()}
    if kind == "work":
        # what some forms ask in place of the saved columns
        if record.get("end", "").lower() in ("", "present"):
            record["current"] = "yes"
        if record.get("city") and not record.get("location"):
            record["location"] = ", ".join(filter(None, (record["city"], record.get("state"))))
    for column in ("start", "end"):
        text = record.pop(column, "")
        when = _date(text) if text else None
        if text and not when and text.lower() != "present":
            bad_dates.append(text)
        record.update({"%s_%s" % (column, part): value for part, value in (when or {}).items()})
    return record


def read_history(folder):
    """{"work": [...], "school": [...], "bad_dates": [...]}; a missing list is empty."""
    profile = read_profile(folder)
    out = {"bad_dates": []}
    for kind, name in LISTS.items():
        out[kind] = [_record(kind, entry, out["bad_dates"]) for entry in profile.get(name, [])
                     if profile_file.has_content(entry)]
    return out
