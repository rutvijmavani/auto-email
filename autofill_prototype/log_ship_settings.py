"""Settings for sending the server's log lines to the VM (log_ship.py). Read from the environment."""
import os

# The VM receiver's address on the private Tailscale link, e.g. http://100.101.102.103:5056/lines.
# Empty: nothing is sent (the log stays only on this PC).
URL = os.environ.get("AUTOFILL_LOG_SHIP_URL", "").strip()
# How often new lines are looked for.
EVERY_SECONDS = float(os.environ.get("AUTOFILL_LOG_SHIP_SECONDS", "10"))
# The most bytes sent in one request; a longer backlog goes out in several.
# Not below MIN_BYTES: the warning about a line that is too long must itself fit in one request.
MIN_BYTES = 1024
MAX_BYTES = int(os.environ.get("AUTOFILL_LOG_SHIP_MAX_BYTES", "200000"))
if MAX_BYTES < MIN_BYTES:
    raise ValueError("AUTOFILL_LOG_SHIP_MAX_BYTES must be at least %d, not %d" % (MIN_BYTES, MAX_BYTES))
# How many bytes before the acknowledged position are fingerprinted, to notice a log that was emptied and has
# grown past that position again (the size alone would not show it).
TAIL_BYTES = int(os.environ.get("AUTOFILL_LOG_SHIP_TAIL_BYTES", "256"))
if TAIL_BYTES < 1:
    raise ValueError("AUTOFILL_LOG_SHIP_TAIL_BYTES must be at least 1, not %d" % TAIL_BYTES)
# How long one request may take before it is given up and tried again later.
TIMEOUT_SECONDS = float(os.environ.get("AUTOFILL_LOG_SHIP_TIMEOUT_SECONDS", "10"))
