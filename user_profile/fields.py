"""What the profile page asks, in one place. Add a field here and the page shows it; nothing else changes.

A field is (key, label, kind). The key is the name already used in the saved profile (profile.json),
so existing answers appear on the page and what is saved here is what the autofill reads.
kind: "text" or "yesno" (stored as "yes" / "no", as the profile already does).
"""

SECTIONS = [
    ("Name", [
        ("first_name", "First name", "text"),
        ("last_name", "Last name", "text"),
        ("preferred_name", "Preferred name", "text"),
        ("legal_first_name", "Legal first name", "text"),
        ("legal_last_name", "Legal last name", "text"),
    ]),
    ("Contact", [
        ("email", "Email", "text"),
        ("phone", "Phone", "text"),
    ]),
    ("Address", [
        ("street_address", "Street address", "text"),
        ("address_line_2", "Address line 2", "text"),
        ("city", "City", "text"),
        ("state", "State", "text"),
        ("zip_code", "Zip code", "text"),
        ("country", "Country", "text"),
        ("location", "Location (as forms ask it, e.g. City, State)", "text"),
    ]),
    ("Links", [
        ("linkedin", "LinkedIn", "text"),
        ("website", "Website", "text"),
        ("github", "GitHub", "text"),
    ]),
    ("Work and education", [
        ("current_company", "Current company", "text"),
        ("current_title", "Current job title", "text"),
        ("school", "School", "text"),
        ("degree", "Degree", "text"),
        ("discipline", "Field of study", "text"),
    ]),
    ("Work authorization and sponsorship", [
        ("authorized", "Are you legally authorized to work in the country you are applying in?", "yesno"),
        ("sponsorship", "Will you now or in the future need visa sponsorship?", "yesno"),
        ("worked_here_before", "Have you worked for the company before?", "yesno"),
        ("non_compete", "Are you bound by a non-compete or similar agreement?", "yesno"),
    ]),
    ("Voluntary self-identification (optional; write it the way forms word it)", [
        ("gender", "Gender", "text"),
        ("hispanic", "Hispanic / Latino", "text"),
        ("race", "Race", "text"),
        ("veteran", "Veteran status", "text"),
        ("disability", "Disability status", "text"),
    ]),
]

# The two lists the autofill reads for work history and education (see autofill_prototype/history.py).
LISTS = [
    ("jobs", "Work history", ["employer", "title", "start", "end", "city", "state", "country", "zip", "address",
                              "description"]),
    ("schools", "Education", ["school", "degree", "major", "minor", "gpa", "graduated", "start", "end",
                              "other_school"]),
]

FIELD_KEYS = [key for _, fields in SECTIONS for key, _, _ in fields]
