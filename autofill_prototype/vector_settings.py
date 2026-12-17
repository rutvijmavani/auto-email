"""Numbers for the database vector search (vector_search.py), all from the environment."""
import os

FIRST_BATCH = int(os.environ.get("AUTOFILL_VECTOR_FIRST_BATCH", "20"))   # nearest wordings asked for first
SYNC_BATCH = int(os.environ.get("AUTOFILL_VECTOR_SYNC_BATCH", "64"))     # wordings embedded per round when filling gaps
