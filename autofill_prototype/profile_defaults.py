"""Answers a form gets when the profile has none (design 4.5): the company-history question is
"No" until the user changes it. A default is never saved into the profile; a change the user makes
is saved as their value. Set in the environment as "root=value,root=value".
"""
import os

SPEC = os.environ.get("AUTOFILL_PROFILE_DEFAULTS", "worked_here_before=no")

DEFAULTS = dict(pair.split("=", 1) for pair in SPEC.split(",") if "=" in pair)
