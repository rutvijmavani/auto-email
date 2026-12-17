"""The helper process that holds GLiNER. Started by company_model.py, never by hand.

It reads one JSON line per page on stdin ({"text": ...}) and answers one JSON line on stdout
({"counts": [[name, times], ...]}, first found first). It lives in its own process so that closing
it gives all of its memory (about 0.85 GB) back to Windows.
"""
import json
import os
import sys

os.environ.setdefault("HF_HUB_OFFLINE", "1")

from company_settings import MODEL, THRESHOLD  # noqa: E402

LABEL = "company"


def count(model, text):
    """The text is read in windows of the model's own word limit, so nothing is cut off."""
    limit = model.config.max_len
    words = text.split()
    counts = {}
    for start in range(0, len(words), limit):
        window = " ".join(words[start:start + limit])
        for found in model.predict_entities(window, [LABEL], threshold=THRESHOLD):
            name = found["text"].strip()
            if name:
                counts[name] = counts.get(name, 0) + 1
    return counts


def main():
    answers = sys.stdout            # only answers go here; anything a library prints goes to stderr
    sys.stdout = sys.stderr
    from gliner import GLiNER
    model = GLiNER.from_pretrained(MODEL)
    for line in sys.stdin:
        counts = count(model, json.loads(line)["text"])
        answers.write(json.dumps({"counts": list(counts.items())}) + "\n")
        answers.flush()


if __name__ == "__main__":
    main()
