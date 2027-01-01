"""The server's behaviour, seen the way the extension sees it: requests in, answers and CSV files out.

The models are replaced by small stand-ins; the data is made up and lives in a temporary folder.
Run through run.py (it needs the server's own Python).
"""
import csv
import json
import math
import os
import sys
import tempfile
import threading
import types
import unittest
import urllib.error
import urllib.request
import zlib
from http.server import ThreadingHTTPServer

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from data_guard import DATA  # noqa: E402  (first: the data folder is a temporary one, never the real answers)

SAME = set()      # question pairs the stand-in Quora calls the same, in this order
IMPLIES = set()   # answers the stand-in NLI calls the same


class Embedder:
    def __init__(self, *args, **kwargs):
        pass

    def encode(self, texts, **kwargs):
        vectors = []
        for text in texts:
            vector = [0.0] * 64
            for word in text.lower().split():
                vector[zlib.crc32(word.encode()) % 64] += 1.0
            length = math.sqrt(sum(x * x for x in vector)) or 1.0
            vectors.append([x / length for x in vector])
        return vectors


class Judge:
    """Stands in for both cross-encoders."""

    def __init__(self, *args, **kwargs):
        self.model = types.SimpleNamespace(eval=lambda: None,
                                           config=types.SimpleNamespace(id2label={0: "entailment", 1: "other"}))

    def predict(self, pairs, **kwargs):
        if pairs and pairs[0][0].startswith("Question: "):  # NLI: log-probabilities per label
            sure = [tuple(x.split(" Answer: ")[1][:-1] for x in pair) in IMPLIES for pair in pairs]
            return [[math.log(0.9 if s else 0.1), math.log(0.1 if s else 0.9)] for s in sure]
        return [0.9 if tuple(pair) in SAME else 0.1 for pair in pairs]


sys.modules["sentence_transformers"] = types.SimpleNamespace(CrossEncoder=Judge, SentenceTransformer=Embedder)

import profile_file  # noqa: E402
import server  # noqa: E402
import tables  # noqa: E402

PROFILE = [
    ("first_name", "Sam", "First Name"),
    ("legal_first_name", "Samuel", ""),
    ("last_name", "Rivera", "Last Name"),
    ("phone", "5550100200", "Phone|Mobile number"),
    ("state", "NJ", "State"),
    ("work_auth", "Yes", "Are you authorized to work in the US?"),
    ("school", "", "School"),
]


def rows(name):
    with open(os.path.join(DATA, name), encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


JOBS = [{"employer": "Initech", "title": "Engineer", "start": "2024-02"}]


class ServerCheck(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.start()
        server.Handler.matcher = server.Matcher()
        cls.http = ThreadingHTTPServer(("127.0.0.1", 0), server.Handler)
        threading.Thread(target=cls.http.serve_forever, daemon=True).start()

    @classmethod
    def tearDownClass(cls):
        cls.http.shutdown()
        cls.http.server_close()

    @staticmethod
    def start():
        """A fresh profile and nothing learned."""
        for name in ("pairs.csv", "links.csv"):
            if os.path.exists(os.path.join(DATA, name)):
                os.remove(os.path.join(DATA, name))
        answers = {field: value for field, value, _ in PROFILE}
        profile_file.write_profile(DATA, dict(answers, jobs=JOBS))
        tables.write(tables.LEARNED, ["wording", "root"],
                     [{"wording": w, "root": field} for field, _, ws in PROFILE for w in ws.split("|") if w])
        SAME.clear()
        IMPLIES.clear()

    def setUp(self):
        self.start()

    def post(self, path, body, headers=None):
        request = urllib.request.Request("http://127.0.0.1:%d%s" % (self.http.server_port, path),
                                         json.dumps(body).encode(), headers or {})
        with urllib.request.urlopen(request, timeout=30) as reply:
            return json.load(reply)

    def fill(self, *labels, company="Acme", sign=False):
        questions = [{"id": str(i), "label": label, "sign": sign} for i, label in enumerate(labels)]
        return self.post("/fill", {"company": company, "questions": questions})["answers"]

    def save(self, *answers, company="Acme"):
        return self.post("/save", {"company": company, "answers": [
            {"label": label, "value": value, "kept": kept, "root": root} for label, value, kept, root in answers]})

    def test_stored_wording(self):
        self.assertEqual(self.fill("First Name *"),
                         [{"id": "0", "value": "Sam", "root": "first_name", "how": "stored"}])

    def test_secret_questions_get_no_answer(self):
        self.assertEqual(self.fill("Social Security Number", "Date of birth", "Password"), [])
        self.assertEqual(self.save(("Date of Birth", "1/1/2000", False, "")), {"saved": 0})
        self.assertEqual(self.save(("DOB", "1/1/2000", False, "")), {"saved": 0})
        self.assertEqual(self.save(("Birth date", "1/1/2000", False, "")), {"saved": 0})

    def test_signature_is_the_legal_name(self):
        self.assertEqual(self.fill("I certify. Type your full name", sign=True)[0]["value"], "Samuel Rivera")

    def test_match_needs_both_orders(self):
        asked, saved = "Can you work in the US?", "Are you authorized to work in the US?"
        SAME.add((asked, saved))
        self.assertEqual(self.fill(asked)[0]["value"], "", "one order is not enough")
        self.start()
        SAME.update({(asked, saved), (saved, asked)})
        answer = self.fill(asked)[0]
        self.assertEqual((answer["value"], answer["root"]), ("Yes", "work_auth"))
        self.assertEqual(answer["how"], "matched: %s (0.90)" % saved)
        picked = [r for r in rows("pairs.csv") if r["picked"] == "yes"]
        self.assertEqual([(r["new"], r["saved"], r["quora"]) for r in picked], [(asked, saved, "same")])

    def test_new_question_is_learned(self):
        self.assertEqual(self.fill("Why do you want to join Acme?")[0]["how"], "no match")
        self.assertEqual(rows("learned.csv")[-1],
                         {"wording": "Why do you want to join this company?", "root": "q1", "suspended": ""})

    def test_company_name_does_not_matter(self):
        self.fill("Have you worked at DoorDash before?", company="DoorDash USA")
        self.save(("Have you worked at DoorDash before?", "No", False, ""), company="DoorDash USA")
        self.assertEqual(self.fill("Have you worked at Acme before?")[0]["value"], "No")

    def test_save_keeps_latest_answer(self):
        self.save(("Notice period", "2 weeks", False, ""))
        self.save(("Notice period", "1 month", False, ""))
        self.assertEqual(self.fill("Notice period")[0]["value"], "1 month")

    def test_kept_prefill_does_not_change_the_value(self):
        self.save(("Mobile number", "+1 (555) 010-0200", True, "phone"))
        self.save(("State", "New Jersey", True, "state"))
        values = profile_file.read_profile(DATA)
        self.assertEqual((values["phone"], values["state"]), ("5550100200", "NJ"))

    def test_saving_an_answer_keeps_the_jobs(self):
        self.save(("State", "NY", False, ""), ("Notice period", "2 weeks", False, ""))
        profile = profile_file.read_profile(DATA)
        self.assertEqual((profile["state"], profile["q1"], profile["jobs"]), ("NY", "2 weeks", JOBS))
        self.assertEqual(self.post("/history", {})["work"][0]["employer"], "Initech")

    def test_reformatted_value_is_the_same_value(self):
        self.save(("Phone", "+1 (555) 010-0200", False, ""))
        self.assertEqual(self.fill("Phone")[0]["value"], "5550100200")

    def test_kept_prefill_joins_the_new_wording(self):
        self.save(("Legally able to work?", "Yes", True, "work_auth"))
        self.assertEqual(self.fill("Legally able to work?")[0]["root"], "work_auth")

    def test_join_and_split(self):
        self.save(("Notice period", "2 weeks", False, ""), ("When can you start?", "", False, ""))
        self.fill("When can you start?")
        store = tables.Store()
        self.assertEqual(store.join("When can you start?", "Notice period"), "joined")
        self.assertEqual(self.fill("When can you start?")[0]["value"], "2 weeks")
        store = tables.Store()
        self.assertEqual(store.split("When can you start?", "Notice period"), "separated")
        self.assertEqual(self.fill("When can you start?")[0]["value"], "")
        self.assertEqual(self.fill("Notice period")[0]["value"], "2 weeks")

    def test_different_removes_only_that_link_and_the_rest_stay_together(self):
        for text in ("Start date?", "Notice period", "Available from?"):
            self.save((text, "", False, ""))
            self.fill(text)
        store = tables.Store()
        store.join("Start date?", "Notice period")      # Start date? was joined to Notice period
        store.join("Notice period", "Available from?")  # Notice period was joined to Available from?
        store.split("Start date?", "Notice period")
        again = tables.Store()
        self.assertNotEqual(again.root_of["start date?"], again.root_of["notice period"])
        self.assertEqual(again.root_of["notice period"], again.root_of["available from?"])

    def test_different_with_no_link_between_them_changes_nothing(self):
        for text in ("Start date?", "Notice period", "Available from?"):
            self.save((text, "", False, ""))
            self.fill(text)
        store = tables.Store()
        store.join("Start date?", "Notice period")
        store.join("Notice period", "Available from?")
        self.assertIn("no link", tables.Store().split("Start date?", "Available from?"))
        self.assertEqual(len({tables.Store().root_of[t] for t in ("start date?", "notice period", "available from?")}), 1)

    def test_join_with_two_different_answers_leaves_it_blank(self):
        self.save(("Notice period", "2 weeks", False, ""), ("When can you start?", "June", False, ""))
        self.assertIn("differ", tables.Store().join("Notice period", "When can you start?"))
        self.assertEqual(self.fill("Notice period")[0]["value"], "")

    def choose(self, label, value, options, root=""):
        return self.post("/choose", {"company": "Acme", "label": label, "value": value, "root": root,
                                     "options": options})

    def test_choose_state_and_country_by_lookup(self):
        self.assertEqual(self.choose("State", "NJ", ["New York", "NJ - New Jersey"]),
                         {"option": "NJ - New Jersey", "method": "lookup"})
        self.assertEqual(self.choose("Country", "USA", ["Canada +1", "United States +1"]),
                         {"option": "United States +1", "method": "lookup"})
        self.assertEqual(self.choose("State", "NJ", ["New York", "Texas"]), {"option": None, "method": ""})

    def test_choose_by_model_only_when_one_choice_fits(self):
        IMPLIES.add(("MS", "Master's Degree"))
        self.assertEqual(self.choose("Degree", "MS", ["Bachelor's Degree", "Master's Degree"]),
                         {"option": "Master's Degree", "method": "nli"})
        IMPLIES.add(("MS", "Bachelor's Degree"))
        self.assertIsNone(self.choose("Degree", "MS", ["Bachelor's Degree", "Master's Degree"])["option"])
        self.assertIsNone(self.choose("Degree", "MS", ["Master's Degree"] + ["x%d" % i for i in range(30)])["option"])

    def test_only_this_pc_and_never_a_web_page(self):
        for headers in ({"Origin": "https://example.test"}, {"Host": "example.test"}):
            with self.assertRaises(urllib.error.HTTPError) as refused:
                self.post("/fill", {"questions": []}, headers)
            self.assertEqual(refused.exception.code, 403)
        self.assertEqual(self.post("/fill", {"questions": []}, {"Origin": "chrome-extension://abc"}),
                         {"answers": []})


if __name__ == "__main__":
    unittest.main()
