"""The company-reading model and its cut-off: one place, read by the helper that runs the model
(company_worker.py) and by the server, which reports them with every pick (company_model.py)."""
import os

MODEL = os.environ.get("AUTOFILL_COMPANY_MODEL", "urchade/gliner_small-v2.1")
THRESHOLD = float(os.environ.get("AUTOFILL_COMPANY_THRESHOLD", "0.5"))
VERSION = "%s@%s" % (MODEL, THRESHOLD)
