"""The numbers the wording monitor judges by (design 4.3). Each can be set in the environment."""
import os

MIN_APPEARANCES = int(os.environ.get("AUTOFILL_MONITOR_MIN_APPEARANCES", "2"))  # m: a user counts from here
MIN_USERS = int(os.environ.get("AUTOFILL_MONITOR_MIN_USERS", "2"))              # U: users who must disagree
CHANGE_LIMIT = float(os.environ.get("AUTOFILL_MONITOR_CHANGE_LIMIT", "0.5"))    # changes / appearances above this = disagrees
MAJORITY = float(os.environ.get("AUTOFILL_MONITOR_MAJORITY", "0.5"))            # share of counted users that must disagree
EXAMPLES = int(os.environ.get("AUTOFILL_MONITOR_EXAMPLES", "3"))                # changed values shown in the email
