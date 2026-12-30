"""Import this first in every check: the checks never see the real answers (autofill_prototype/data).

All checks share one process and tables.py reads its data folder only once, so the folder is chosen
here, before anything else loads. A run started by run.py brings its own temporary folder; a check
started by hand gets one made here. Pointing it at the real folder stops the check.
"""
import os
import tempfile

def same_place(a, b):
    """Whether two paths are one folder, however they are spelled (links, "..", upper or lower case)."""
    return os.path.normcase(os.path.realpath(a)) == os.path.normcase(os.path.realpath(b))


REAL = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data"))

if not os.environ.get("AUTOFILL_DATA_DIR"):
    os.environ["AUTOFILL_DATA_DIR"] = tempfile.mkdtemp(prefix="autofill-check-")

DATA = os.environ["AUTOFILL_DATA_DIR"]

if same_place(DATA, REAL):
    raise SystemExit("A check must not use the real data folder (%s). Unset AUTOFILL_DATA_DIR." % REAL)
