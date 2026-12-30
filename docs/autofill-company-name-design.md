# Autofill: finding the company's name

Agreed with the user 2026-12-14. This is for the local prototype on the user's own PC only.
Why it matters: the company's name is cut out of every question before it is matched
("Why do you want to work at Airbnb?" becomes "Why do you want to work at ___?"), and a saved answer
is kept per company. **A blank is better than a wrong name.**

Rules from the user that this design follows:

- No company, site or tenant is named anywhere in the code. The page's address is **not** a clue
  (a Bank of America Oracle page lives at a host with no bank name in it).
- No hand-made word lists for companies, no capital-letter rules, no tuned numbers. A number is
  either a yes/no rule, or read from the system (the model's own word limit), or a setting.
- Nothing depends on the user: no "open the job page first", no pop-ups. A job page opens without
  sign-in, so the extension reads it by itself when the page it is on says nothing.

## 1. The flow

```
page (and the job page, when needed)
   |
   1. clues        every place a name may stand: the page's data, site name, copyright line,
   |               logo text, the page's own calls, the title, the address            (clues/read.js)
   2. candidates   cut each clue to the run of words the page really says, then
   |               throw out the ones that are not a name                           (clues/candidates.js)
   |
   +-- exactly 1 candidate  -> that is the company. The model is not asked.
   |
   +-- 2 or more, or none   -> ask the local server (/company)                      (clues/model.js)
                               the model reads the whole page text ONCE and counts what it calls
                               a company. Then:
                                 - 2 or more candidates: the candidate the model counts most wins.
                                   Names that contain each other count as one company.
                                   A candidate the model never calls a company still keeps its
                                   place: the first candidate (the rules' own order) wins a tie.
                                 - no candidate: the name the model counts most (never a job title).
                                 - the model calls nothing either: blank.
```

If the server is not running, the first candidate is used (blank if none). The same server is needed
for filling anyway.

## 2. Step 1-2: candidates (JavaScript, no model)

Source: `chrome-extension/autofill/clues/`. One file per job:

| File | Job |
|---|---|
| `read.js` | Reads one page into clues, job titles and words. Reads only. |
| `job-page.js` | Gets the job's own page in the background (same reading). |
| `collect.js` | Runs the stages and keeps what they got. |
| `words.js` | Counting helpers: clean words, how often a run of words is said in a text. |
| `candidates.js` | The rules below: the ordered list of candidate names. |
| `decide.js` | The rules-only answer: the first candidate, or blank. |
| `model.js` | Asks the server which candidate the page really means, and remembers the answer. |
| `../page.js` | `F.company()`: puts the above together for the rest of the extension. |

Clues are in two layers (`settings.js`): the strong ones (page data `ldOrganization`, `ogSite`,
`copyright` line, `logoAlt`, the site's own calls `fetched`) and the weak ones (`titleParts`,
`address`). The weak layer is used only when the strong layer gives nothing.

For every clue of the strong layer:

1. **Cut the clue into pieces** at the words that are never part of a name (`careers`, `jobs`,
   `apply` ... in `AUTOFILL_NOT_COMPANY`).
2. **Longest said run.** In each piece take the longest run of neighbouring words that the page text
   says at least once. Text and clue are cleaned the same way (lower case, punctuation = space, words
   glued: "jpmorgan chase" matches "JPMorgan Chase" and "JPMorganChase"; whole words only).
   A line of the text that is only a clue itself is not counted (it would find itself).
3. **"at Airbnb" cut.** A clue like "Software Engineer at Airbnb" gives a run whose edge word is said
   less often than the run without it ("Airbnb" more than "Engineer at Airbnb"). If the run
   without its first or last word is said **more often**, cut that word (repeat). A piece left with
   one word may only be cut down to when that word stands in 2 or more strong clue fields
   (so a clue like "Stripe Careers" does not become a stray common word).
4. **Rule 2.** Throw out a candidate the whole page says exactly once, when that one mention sits in a
   line that also holds the job title (that is the job's own sentence, not the company).
5. **Contain rule.** A candidate whose whole run contains another clue's whole run loses (the shorter
   name was said by another clue by itself). Skipped when it would leave nothing.
6. **Order:** a candidate from a logo's alt text goes last (any image's alt text is a clue, and
   icons say "Benefits", "Family"), then the one said more often, then the longer one. Candidates that
   are the same once spaces, capitals and punctuation are ignored count once.

Tested offline on 78 saved real pages (see section 5), these rules alone gave 73 right, 2 part
right, 3 blank, 0 wrong.

## 3. Step 3: the model (Python, on the user's PC)

Model: GLiNER (`urchade/gliner_small-v2.1`), label `company`. It is chosen by the user. It finds names of
a kind in free text and can read a page; the NLI model used for dropdown choices cannot.

- **Input:** the page's text as the extension collected it (clue records merged, at most
  `AUTOFILL_CLUE_TEXT_LIMIT` characters each), cut in consecutive windows of the model's own word limit
  (`model.config.max_len`, 384 words; read from the model, not chosen by us). Nothing else is given:
  no candidate list, no question, so the model cannot be led to a name.
- **Output:** every name the model calls a company, counted once per window it is found in.
- **Choosing (`company_pick.py`, pure function, no model needed to test):**
  - A candidate's score = the counts of every model name that is the same as it or contains it or is
    contained in it (whole words). So "Goldman Sachs" (9) supports "The Goldman Sachs Group, Inc".
  - The highest score wins. Equal scores: the candidate earlier in the rules' order. All scores 0:
    the first candidate.
  - No candidates: the model's most counted name that is not one of the page's job titles; the
    name first found wins an equal count.
- **Cost:** about 3-7 s on a page with a long text (model load about 7 s, once, at server start).
  Run in the background and remembered per page, so the user never waits on it normally.
  Only pages with 2 or more candidates, or none, ask. In the 78 test pages that was 18 pages.
- **Setting:** the model's confidence limit (`AUTOFILL_COMPANY_THRESHOLD`, 0.5) is the only
  number we set. It is a setting, not a rule.

Server: `POST /company {text, titles, candidates}` -> `{company, how}` where `how` is `candidate`,
`model` or `none`. `company_model.py` holds the model (one job), `company_pick.py` the choice (one job),
`server.py` only the web part. The model has its own lock so a slow read never blocks filling.

## 4. In the page

`F.company()` stays a plain, instant call (many parts of the extension call it). It computes the
candidates (cheap), and:

- 1 candidate: that name.
- Otherwise: the model's answer for **this** page state, when it has one; else it starts the ask (once)
  and returns the blank/last known name. A new job page text (stage 2) is a new page state and asks again.
- A name once decided is kept for the tab (`sessionStorage`), as before.

`F.companyReady()` resolves when no ask is running. `fillAll` waits on it before the first question
is sent, so a fill never starts with a half-known name.

## 5. What was tested (all offline, saved pages, nothing submitted)

78 real pages: Greenhouse, Ashby, Oracle (Akamai, Nokia, American Express, JPMorgan, Goldman and
others), iCIMS (NYIT, General Dynamics), Workday (Capital One). The rules were tuned on 33 of them;
the other 45 were new when tested.

| | Right | Part right | Wrong | Blank |
|---|---|---|---|---|
| Rules only | 73 | 2 | 0 | 3 |
| Rules + model as above | 76 | 2 | 0 | 0 |

- The 3 blanks were Workday Capital One pages (the page's own clues say nothing; the name is in the
  text only). The model fixed all 3.
- The 2 part-right pages give a longer legal form ("JPMorgan Chase & Co", "The Goldman Sachs Group,
  Inc") where "JPMorgan Chase" and "Goldman Sachs" were expected. The company is right.
- Where the model's own top name was used alone it was **wrong on 3 pages** (a tie, or a wrong
  entity), which is why a candidate from the page's clues always beats the model's own top name.

Not proved: only 3 Workday pages, all one company (Workday's job lists answer 429 to this PC);
Oracle and iCIMS only 3 companies each; the rules were tuned on part of the pages.

## 6. Parked

- Choosing between the long and the short form of the same name (the model counts both).
- Using the model on every page as a second opinion (no page in the 78 needed it).
- A bigger test: ask the user for more job-page links on other Workday and Oracle companies.
