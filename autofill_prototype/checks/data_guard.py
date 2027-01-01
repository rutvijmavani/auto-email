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


CHECK_DATA_ENV = "AUTOFILL_CHECK_DATA_DIR"   # set by run.py for the checks it starts; nothing else uses it

REAL = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data"))

# The folder comes only from run.py's handoff (CHECK_DATA_ENV) or is made here: AUTOFILL_DATA_DIR is what the
# real server reads, so it may point at a live profile and is never trusted, only overwritten.
os.environ["AUTOFILL_DATA_DIR"] = os.environ.get(CHECK_DATA_ENV) or tempfile.mkdtemp(prefix="autofill-check-")

DATA = os.environ["AUTOFILL_DATA_DIR"]

if same_place(DATA, REAL):
    raise SystemExit("A check must not use the real data folder (%s). Unset %s." % (REAL, CHECK_DATA_ENV))
