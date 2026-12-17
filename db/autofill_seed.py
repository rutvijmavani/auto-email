"""db/autofill_seed.py — the wordings every profile root starts with (design 4.1, open point 5).

Data, not logic: a few ways forms ask for each basic profile fact, so a reworded question
("Given name") finds its root without a model. The root names are the profile page's own field
keys (user_profile/fields.py). A wording already in the table keeps the root it has.
"""

SEED_WORDINGS = {
    "first_name": ["First name", "Given name"],
    "legal_first_name": ["Legal first name as on passport"],
    "last_name": ["Last name", "Family name", "Surname"],
    "email": ["Email", "Email address", "E-mail address"],
    "phone": ["Phone", "Phone number", "Mobile phone number"],
    "linkedin": ["LinkedIn", "LinkedIn profile URL", "LinkedIn URL"],
    "github": ["GitHub", "GitHub profile URL", "GitHub URL"],
    "website": ["Website", "Portfolio URL", "Personal website"],
    "city": ["City", "Town or city"],
    "state": ["State", "State or province"],
    "zip_code": ["Zip code", "Postal code", "ZIP/Postal code"],
    "country": ["Country", "Country or region"],
    "worked_here_before": ["Have you worked for this company before?", "Have you ever worked for this company?",
                           "Have you previously worked at this company?"],
}


def seed_wordings(c):
    """Insert the starting wordings. Safe to run on every deploy."""
    rows = [(text, root) for root, texts in SEED_WORDINGS.items() for text in texts]
    for text, root in rows:
        c.execute("INSERT INTO autofill_wording (text, root_id) VALUES (%s, %s) ON CONFLICT (text) DO NOTHING",
                  (text, root))
