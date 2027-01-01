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


def windows(model, text):
    """The text in pieces of at most the model's own token limit, counted the way the model counts (its own
    splitter: punctuation is a token too), each piece cut from the original text so it splits the same way."""
    spans = list(model.data_processor.words_splitter(text))
    limit = model.config.max_len
    for start in range(0, len(spans), limit):
        part = spans[start:start + limit]
        yield text[part[0][1]:part[-1][2]]


def count(model, text):
    """Every window is read, so nothing is cut off. A name counts once per window (one mention repeated inside
    a window is still one), and the windows add up."""
    counts = {}
    for window in windows(model, text):
        found_names = (found["text"].strip() for found in model.predict_entities(window, [LABEL], threshold=THRESHOLD))
        for name in dict.fromkeys(name for name in found_names if name):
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
