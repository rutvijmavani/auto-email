"""The questions: which stored answer a question on a form means, and what a submitted form teaches.

This is the part that loads the models. The data itself is kept by tables.py.
See docs/autofill-question-matching-design.md for the pipeline.
"""
import os
import re
import time

os.environ["HF_HUB_OFFLINE"] = "1"
import numpy as np  # noqa: E402
from sentence_transformers import CrossEncoder, SentenceTransformer  # noqa: E402

import monitor  # noqa: E402
from vector_search import make_index  # noqa: E402
from choose import choose  # noqa: E402
from request_log import logger  # noqa: E402
import model_store  # noqa: E402
from tables import BLANKED, REFUSED, Store, clean, equivalent, add_pairs, read_pairs, rejected_pairs, same_value  # noqa: E402

MODELS = os.environ.get("AUTOFILL_MODEL_DIR", os.path.join(os.path.expanduser("~"), "autofill-runtime", "models"))
QUORA = os.environ.get("AUTOFILL_QUORA", "m_quora_2b")
TOP_N = int(os.environ.get("AUTOFILL_TOP_N", "5"))
THRESHOLD = float(os.environ.get("AUTOFILL_THRESHOLD", "0.5"))
NAME_ENDINGS = set(os.environ.get(
    "AUTOFILL_NAME_ENDINGS", "usa,us,inc,llc,ltd,corp,corporation,co").split(","))
SECRET = re.compile(r"password|passcode|verification code|security (answer|code)|social security|\bssn\b|"
                    r"national id|passport|tax id|card number|date of birth|\bdob\b|birth ?date", re.I)
# "Given name as shown on your passport" asks for a name, which the profile holds; "Passport number" stays secret
PASSPORT_NAME = re.compile(r"\bname\b", re.I)
PASSPORT_NUMBER = re.compile(r"number|\bno\b|#|\bid\b|\bnum\b|expir|issu", re.I)
PASSPORT = re.compile(r"passport", re.I)


def generic(question, company):
    """The hiring company's name becomes "this company"."""
    question = clean(question)
    if company:
        # the page says "DoorDash USA", the question only "DoorDash": try the full name first
        short = " ".join(w for w in company.split() if w.lower().strip(".,") not in NAME_ENDINGS)
        for name in dict.fromkeys(n for n in (company, short.rstrip(",")) if n):
            question = re.sub(r"(?<!\w)%s(?!\w)" % re.escape(name), "this company", question, flags=re.I)
    return question


def is_secret(label, text):
    """A secret question, whether it is read from the page's own words or from the words with the company
    name changed to "this company" (a company called Passport must not hide a passport question)."""
    return any(_secret_text(t) for t in (clean(label), text))


def _secret_text(text):
    """One text is secret by SECRET, except a passport question that asks for a name and not for a number."""
    if not SECRET.search(text):
        return False
    only_passport = not SECRET.search(PASSPORT.sub("", text))
    return not (only_passport and PASSPORT_NAME.search(text) and not PASSPORT_NUMBER.search(text))


def load_quora(folder):
    quora = CrossEncoder(folder, device="cpu", model_kwargs={"dtype": "float32"})
    quora.model.eval()
    return quora


class Matcher:
    def __init__(self):
        started = time.time()
        self.emb = SentenceTransformer(os.path.join(MODELS, "m_emb"), device="cpu", model_kwargs={"dtype": "float32"})
        folder, self.version, self.quora = self.load_live()
        # picks a dropdown choice when no choice has the stored text (choose.py)
        self.nli = CrossEncoder(os.path.join(MODELS, "m_nli"), device="cpu", model_kwargs={"dtype": "float32"})
        self.entails = next(i for i, name in self.nli.model.config.id2label.items() if name.lower() == "entailment")
        self.vectors = {}
        self.store = Store()
        self.index = make_index(self.store, self.embed)
        self.index.sync()
        logger.info("models ready in %.0f s (quora: %s)", time.time() - started, folder)

    @staticmethod
    def load_live():
        """(folder, version, model) of the live model. The version is read before and after the weights: a night run
        that promotes a model meanwhile changes it, and then the load is done again, so the version always names
        the weights that were loaded."""
        while True:
            live = model_store.has(model_store.LIVE)
            folder = model_store.LIVE if live else os.path.join(MODELS, QUORA)
            stamp = model_store.stamp_of(folder) if live else ""
            quora = load_quora(folder)
            if not live or model_store.stamp_of(folder) == stamp:
                # the stamp the model got when it went live; a model from before stamps existed shows its folder date
                version = ((stamp or time.strftime("trained %Y-%m-%d %H:%M", time.localtime(os.path.getmtime(folder))))
                           if live else QUORA)
                return folder, version, quora

    def embed(self, texts):
        new = [t for t in dict.fromkeys(texts) if t not in self.vectors]
        if new:
            for t, v in zip(new, self.emb.encode(new, normalize_embeddings=True, show_progress_bar=False)):
                self.vectors[t] = v
        return np.array([self.vectors[t] for t in texts])

    def top_roots(self, question):
        """Top n different roots, each by its best-scoring wording. A suspended wording (4.3) is never a candidate:
        it would take a place (and the best one) that an active wording should have."""
        own = self.store.root_of.get(question.lower())
        seen, out = set(), []
        for text in self.index.nearest(question):
            if text.lower() in self.store.suspended:
                continue
            root = self.store.root_of.get(text.lower())
            if root is not None and root not in seen and root != own:
                seen.add(root)
                out.append((root, self.store.texts[text.lower()]))
            if len(out) == TOP_N:
                break
        return out

    def scores(self, pairs):
        """Both orders; the second order only when the first passes."""
        if not pairs:
            return []
        first = [float(x) for x in self.quora.predict(pairs, batch_size=8, show_progress_bar=False)]
        second = [None] * len(pairs)
        keep = [i for i, s in enumerate(first) if s >= THRESHOLD]
        if keep:
            back = self.quora.predict([(pairs[i][1], pairs[i][0]) for i in keep], batch_size=8,
                                      show_progress_bar=False)
            for i, s in zip(keep, back):
                second[i] = float(s)
        return list(zip(first, second))

    def fill(self, company, questions):
        self.store.load()
        answers, waiting = [], []
        asked = []   # (answer, wording): what a join later in this page may change
        blanked = set()   # wordings (lower case) of answers left blank because stored answers fought: later joins
                          # on this page keep them blank (wordings, not root ids: a root id can be retired and reused)
        for q in questions:
            text = generic(q.get("label"), company)
            if not text or is_secret(q.get("label"), text):
                continue
            if q.get("sign"):  # "I certify ... [text]": the signature, not a question to match
                answers.append({"id": q["id"], "value": self.store.legal_name(), "root": "", "how": "stored"})
                continue
            if text.lower() in self.store.suspended:   # the admin has not decided yet (4.3): blank, never guess
                answers.append({"id": q["id"], "value": "", "root": "", "how": "link suspended"})
                continue
            root = self.store.root_of.get(text.lower())
            if root and self.store.value(root):
                answers.append({"id": q["id"], "value": self.store.value(root), "root": root, "how": "stored"})
                asked.append((answers[-1], text))
            else:
                waiting.append((q["id"], text))
        # one model call for the whole page
        candidates = [self.top_roots(text) for _, text in waiting]
        scores = self.scores([(text, saved) for (_, text), cands in zip(waiting, candidates) for _, saved in cands])
        pair_rows = read_pairs()
        fresh = []   # the rows this page adds: written into the file as it is at the end, not over a copy read now
        known = {(r["new"], r["saved"]) for r in pair_rows}
        apart = rejected_pairs(pair_rows)   # the admin said "different": never picked, never joined
        at = 0
        for (field, text), cands in zip(waiting, candidates):
            mine = scores[at:at + len(cands)]
            at += len(cands)
            good = []   # best first; each one can join the question and every one before it (profile facts and
            for score, root, saved in sorted(          # pairs the admin said "different" never end up together)
                    ((min(s), root, saved) for (root, saved), s in zip(cands, mine)
                     if s[1] is not None and min(s) >= THRESHOLD), reverse=True):
                if all(self.store.can_join(a, saved, apart) for a in [text, *(g[2] for g in good)]):
                    good.append((score, root, saved))
            best = good[0] if good else None
            for (root, saved), s in zip(cands, mine):
                if (text, saved) not in known:
                    known.add((text, saved))
                    fresh.append({"new": text, "saved": saved, "score_new_first": "%.3f" % s[0],
                                      "score_saved_first": "" if s[1] is None else "%.3f" % s[1],
                                      "quora": "same" if s[1] is not None and min(s) >= THRESHOLD else "different",
                                      "model": self.version,
                                      "picked": "yes" if best and best[2] == saved else ""})
            if text.lower() not in self.store.root_of:
                self.store.add(text)
            # Quora said "same": they share one answer from now on, whether or not the user keeps the prefill
            joining = [saved for _, _, saved in good if saved.lower() not in self.store.suspended]
            outcome = self.store.join_all(text, joining)
            if outcome != REFUSED:   # a refused join changed nothing: no group is blanked for it
                self.store.stay_blank([text, *joining], blanked, outcome == BLANKED)   # no later join fills a blanked answer
            root = self.store.root_of[text.lower()]
            value = self.store.value(root) if best and root not in self.blank_roots(blanked) else ""
            answers.append({"id": field, "value": value, "root": root if value else "",
                            "how": "matched: %s (%.2f)" % (best[2], best[0]) if value else "no match"})
            asked.append((answers[-1], text))
        self.refresh(asked, blanked)
        self.store.save_learned()
        add_pairs(fresh)
        return {"answers": answers}

    def blank_roots(self, blanked):
        """The groups the blanked wordings belong to now."""
        return {self.store.root_of[w] for w in blanked if w in self.store.root_of}

    def refresh(self, asked, blanked=()):
        """A join later on the page can move a wording to another group, blank a shared answer that two
        stored values fought over, or bring a value to a group that had none: every answer given earlier,
        blank ones too, is read again from its final group."""
        blank = self.blank_roots(blanked)
        for answer, text in asked:
            root = self.store.root_of[text.lower()]
            value = "" if root in blank else self.store.value(root)
            if (value, root if value else "") != (answer["value"], answer["root"]):
                how = ("matched: joined later on this page" if not answer["value"] else answer["how"]) if value \
                    else "no match: joined answers differ"
                answer.update(value=value, root=root if value else "", how=how)

    @staticmethod
    def shown_unchanged(answer, value):
        """The box was filled and still shows what the fill put there (the extension sends it as `from`)."""
        return bool(answer.get("filled")) and clean(value).lower() == clean(answer.get("from")).lower()

    def implies(self, pairs):
        scores = np.exp(np.array(self.nli.predict(pairs, batch_size=8, show_progress_bar=False)))
        return (scores / scores.sum(axis=1, keepdims=True))[:, self.entails].tolist()

    def pick(self, company, body):
        """Which of the list's choices means the stored answer."""
        self.store.load()   # the saved state may have been edited since the last fill
        option, method = choose(generic(body.get("label"), company), clean(body.get("value")),
                                body.get("root") or "", body.get("options") or [], self.implies,
                                self.store.value("state"))
        return {"option": option, "method": method}

    def save(self, company, answers):
        """What was on the form when it was submitted. The latest save wins."""
        self.store.load()
        saved = 0
        events = []   # prefilled answers of this application, for the wording monitor (4.3)
        apart = rejected_pairs(read_pairs())   # pairs the admin said "different"
        for a in answers:
            text, value = generic(a.get("label"), company), (a.get("value") or "").strip()
            if not text or is_secret(a.get("label"), text):
                continue
            key = text.lower()
            if not value and not (a.get("filled") and key in self.store.root_of):
                continue   # nothing typed, and no prefill to count as emptied
            if key not in self.store.root_of:
                self.store.add(text)
            if key in self.store.suspended:   # nothing was prefilled; the answer waits for the admin's decision
                continue
            root, row, picked = self.store.root_of[key], self.store.row(key), a.get("root") or ""
            if a.get("filled"):
                # the writer counts only while the stored answer is still the one that was prefilled
                current = self.store.value(picked or root)
                writer = ((self.store.origins.get(picked or root) or {}).get("written_by")
                          if equivalent(clean(a.get("from")), current) else None)
                events.extend(monitor.events_for(row["wording"], writer, not a.get("kept"), clean(a.get("from")),
                                                 value, a.get("method") or ""))
            if not value:   # the user emptied the prefill: counted as a change above, the stored answer stays
                continue
            new_wording = row is not None and root not in self.store.fields and not self.store.value(root)
            if a.get("kept"):  # the prefill was left as it was: the stored value does not change
                saved_wordings = self.store.picked_saved(row["wording"])[:1]   # who it was joined to (11.3)
                # a wording the admin separated from that question stays separated: keeping a prefill is no vote
                if (new_wording and picked and picked != root
                        and all(self.store.can_join(row["wording"], w, apart) for w in saved_wordings)):
                    row["root"] = picked  # the new wording joins the picked answer
                    self.store.root_of[key] = picked
                    self.store.save_learned()
                    for saved_wording in saved_wordings:
                        self.store.storage.add_link(row["wording"], saved_wording)
            elif not same_value(value, self.store.value(root), longer_ok=self.shown_unchanged(a, value)):
                # a longer text counts as the stored answer only when this box was filled from it and still shows
                # what the fill left there (a dropdown's longer option); text typed over it is the user's own
                self.store.save_learned()   # the wording must exist before the answer can remember it
                self.store.set_value(root, value, row["wording"])
            self.store.save_learned()
            saved += 1
        self.index.sync()   # a wording saved just now gets its vector (database index only has work to do here)
        for wording in monitor.record(self.store, events):
            logger.warning("most users change what %r fills: its link is suspended until you decide", wording)
        return {"saved": saved}
