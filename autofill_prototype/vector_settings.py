"""Numbers for the database vector search (vector_search.py), all from the environment."""
import os

def _positive(name, default):
    value = int(os.environ.get(name, default))
    if value < 1:
        raise ValueError("%s must be 1 or more, not %d" % (name, value))
    return value


FIRST_BATCH = _positive("AUTOFILL_VECTOR_FIRST_BATCH", "20")   # nearest wordings asked for first
SYNC_BATCH = _positive("AUTOFILL_VECTOR_SYNC_BATCH", "64")     # wordings embedded per round when filling gaps
