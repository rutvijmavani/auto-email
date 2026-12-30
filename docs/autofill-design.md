# Application Autofill — Design

Status: **PARKED (2026-12-02). Only a read-only field scanner is built (§5).** Extends
the Chrome extension (`chrome-extension/`, see `chrome-extension.md`) from *capturing*
jobs to *filling* applications. **Read §0 first**: where §0 and a later section differ,
§0 is newer.

**Application lifecycle (Next/Submit detection, "Did you apply here?", email tracking):**
see `autofill-application-lifecycle-design.md` (agreed 2026-12-11, not built).

---

## 0. Where this stands (2026-12-02)

### 0.1 Verdict

- Autofill is **nice to have, not mandatory**. Other work comes first.
- Not worth building as a Tsenta-style product. For the owner's own applications,
  Simplify is good enough.

### 0.2 First version, if resumed

Prove filling before building anything around it. This replaces the phase order in §14.

1. A simple profile for the owner only; fill basic fields on Greenhouse.
2. The same for one Workday application.
3. Use it on about 20 real applications; count correct, blank and wrong fields.
4. Only if it clearly saves time: sign-up, resume parsing, learning, AI answers.

Fixes for unhandled fields stay **in code**. Rules editable without a deploy are
skipped until deploys for small fixes become frequent.

### 0.3 Agreed requirements for the full version

**Accounts and profile**
- Multi-user, with sign up / sign in and per-user login before any profile data is
  stored. The current shared API key (§3) is not enough.
- Profile page in Streamlit. It holds the general application questions (work
  authorization, sponsorship, gender, ethnicity, veteran, disability and similar).
- Resume upload, **PDF first**, other formats later. Parse experience, education,
  skills and dates; show the result for the user to check and edit. `rapidfuzz` maps
  resume headings to sections (it also needs a synonym list).
- **Resume per application (agreed 2026-12-10, not built).** The user may attach a
  resume curated for that job in the panel; this stays a choice per application.
  - Job-detail answers (duty bullet points) come from the resume attached in the panel.
  - If none is attached there (the user applies with the profile resume, or just clicks
    Fill), the profile resume is attached and those answers come from it.
  - Open: which form fields ask for the bullet points. The user will say when one comes up.

**Matching and learning**
- `rapidfuzz` only finds candidates; the negation and qualifier gates (§5) decide.
- When the user changes our answer, or answers a question we could not, remember it for
  that user. If similarity cannot tell whether two questions match, AI decides and the
  new wording is added.
- Wordings that mean the same are linked as a graph; unrelated questions are not linked.
  Sharing between users shares links only, never answers.
- Keep a compact copy on the user's device so a known wording needs no server or AI call.
- "Have you worked at X or an affiliate?": fuzzy-match X against past employers; no
  match → **No**. Save an entry for the user only if they change the answer.

**Fields we cannot handle**
- Platforms and widget styles are added as new adapters and handlers, without changing
  the core (SOLID).
- Record problem fields automatically, with enough detail to fix them in code.
- Keep three outcomes apart: **field problem** (cannot read or fill the widget),
  **answer problem** (no answer known) and **fill failed** (value did not stick).
- Answer problems go to AI with the profile, resume, job description and job URL.
- Only the owner writes fixes. Other users do nothing.
- Platforms: start with **Greenhouse and Workday**.
- **Company sites with their own form (seen 2026-12-10, open).** GoDaddy
  (`careers.godaddy/jobs/...?gh_jid=`) draws its own form with no Greenhouse frame, so
  the panel does not appear. Sites that embed the Greenhouse frame (Okta) are covered.
  - Idea, not agreed: a way to open the panel on any page (for example a right-click
    choice). Text boxes would likely fill; dropdowns may not.
  - Not checked: GoDaddy's form fields. The form did not load in the built-in browser.

### 0.4 Proposed, not agreed

| Topic | Proposal |
|---|---|
| Sensitive questions and AI | Keep §9 (profile answer or blank) and leave those answers out of what is sent to AI. **This limits the "profile to AI" rule in §0.3 until decided** |
| Login method | Google sign-in; the profile page issues a per-user token for the extension; separate admin and user roles for the dashboard |
| AI answers | Fill short factual answers and highlight them; suggest long ones |
| Problem-field list | Admin page in Streamlit, field markup with values removed |
| Device copy format | Plain JSON rather than protobuf (rough estimate: 1,000 questions ≈ 300 KB) |
| Graph links | Only "same meaning" shares an answer; "related" never does |
| Affiliate check | Ask AI when names do not match, and highlight the filled No; the profile lists every past employer |
| Model | Choose by benchmark; monthly cap |

### 0.5 If a product is ever considered

Autofill would not be the selling point. A candidate is early alerts for jobs at
employers that sponsor H-1B. Untested: check existing sites, send a list to 10–20
visa-seeking job seekers, and ask them to pay before building. Blockers seen in a spot
check: the extension API trusts the `user_id` it is sent, no dashboard login was found,
recruiter lookup depends on a university CareerShift login, and the repository is public.

### 0.6 Question matching: current plan (agreed 2026-12-04, not built)

**Replaced (2026-12-05):** the current design is in `autofill-question-matching-design.md`.
The rest of this section is kept as history.

**The model suggests, the user decides.** Where this differs from §0.3, §5, §7 or §8 on
question matching, this is newer. In particular, "AI decides" in §0.3 is replaced for now
by "the user decides".

1. **New wording:** the field stays blank. If a saved question looks close, show it with
   three buttons: **Same / Opposite / Different**. Nothing is filled before a click.
   > New: "Will you require sponsorship for a work permit?"
   > Looks like: "Do you require visa sponsorship?"
2. **One click is saved:** the new wording, the saved question and the choice.
3. **Same wording later:** filled from the saved choice, with no model involved.
4. **Later, not part of the first build:** use the saved clicks to fine-tune the judge
   model, and test it on companies it has never seen.

**Identical wording can still need a different answer**
- It depends on the company ("Have you worked here before?"): save it per company.
- It depends on the job's location ("authorized to work where this role is located?"):
  resolve the country from the job's posted location first. Another country counts only
  when the question names it or the job is there; the US is assumed otherwise, as a
  simplification.

**Rules**
- A wrong answer is worse than a blank one. Target: 0 wrong.
- Only connections between wordings may be shared between users, never answers.
- A known wording is kept on the user's device, so it needs no server or model call.

**Build now:** steps 1–3. **Later:** the fuller graph, fine-tuning, larger models.

**Not known yet**
- How often real wordings repeat, so how fast the clicking drops, and whether the target
  of about 70% of repeated questions answered is reachable.
- Where the profile and the saved examples are stored.
- How many saved clicks are enough to train on.

**Training from clicks (proposed, not agreed):** a user changing a filled answer is a
strong "wrong"; leaving it is only a weak "right". Retrain in batches, not after every
application, and replace the old model only if wrong answers do not increase.

### 0.7 What the tests showed (2026-12-03 and 2026-12-04)

Local models: `gte-modernbert-base` (finds look-alikes) and `nli-deberta-v3-base` (reads
two sentences together). Neither was fine-tuned.

| Test | Result |
|---|---|
| All layers together: 44 new questions, 14 saved wordings | 4 of 24 answerable correct, 0 wrong |
| Same, without the NLI layer | 18 of 24 correct, 8 wrong |
| 20 new hand-written statement pairs, NLI in both directions | 20 of 20, 0 wrong |
| 107 real yes/no questions rewritten by hand as statements, against 10 answered statements | **14 of 47 found, 33 missed, 3 wrong** (failed) |
| Same 107, NLI in either direction | 8 found, 22 wrong |

- Good results on hand-written sentences did not carry over to real questions.
- The model as it comes cannot fill answers on its own.
- NLI often agrees in one direction only, when one wording is more detailed.
- Labels for the 107 are drafts the user has not reviewed: 47 same, 0 opposite,
  3 narrower, 57 something else. There is **no real "opposite" example yet**.

### 0.8 What the books added (read 2026-12-04)

Kept so these do not need to be read again. Notes are in our own words.

**Useful**

| Source | What we take from it |
|---|---|
| *Hands-On Large Language Models* (title inferred), ch. 8 | A reranker: after embeddings find look-alikes, a second model reads both sentences together. |
| same, ch. 10 | **Most useful.** Train on *hard negatives*: "authorized to work in the UK" and "not authorized to work in the US" against "authorized to work in the US". A separate-reading model is for finding, a read-together model for judging. Start from a trained model. A small checked set can be stretched by letting the model label more (risky for us: it copies its mistakes). |
| same, ch. 11 | SetFit trains from few examples using pairs. Borrow the pair training, not the sorting into topics: "require" and "do not require" share a topic. |
| NLP book, ch. 9 (§9.3 only) | BERT can read a sentence pair. Fine-tuning recipe: look at and label data first, check label balance, hold data back, short run first, then longer with early stopping, distrust very high scores until the mistakes are read. |
| NLP book, ch. 11 (§11.4, 11.5.2, 11.8) | Give names and places one standard form ("U.S." = "United States", China separate). Store links as thing → relation → thing, with confidence and source. Keep people checking: matching that grows by itself drifts. |
| LLMs-in-production book, selected pages | Fine-tuning on only a couple of hundred examples can fall short. Better data beats tuning settings. A model can look finished training too early. |

**For when we train**
- Keep three outcomes apart: same, opposite, different.
- Split by whole company, not by random row.
- Keep a final test set apart from the one used to decide when to stop.
- Measure wrong answers first (must be 0), then how many are found; not average accuracy.

**Not useful for matching:** the transformer-internals sections (NLP ch. 9.1–9.2),
*Hands-On* ch. 1, 2 (background) and 12 (text-writing models), LoRA, the book's
parameter-count rule for data size, and a fixed "85% similar means the same" cut-off.

**None of them solves** telling "same" from "opposite" out of the box, or promises 0 wrong.

**Not read yet:** NLP book appendix D (D.2 cross-validation and uneven labels, D.4
metrics): read it when there is a model to test. Possibly later, judged from titles only:
12.2, 12.1.5, 12.3.3, 12.7.2.

---

## 1. Goals and non-goals

**Goals**
- Fill job application forms from a per-user profile + resume, including questions
  the tool has never seen, using an LLM for mapping and drafting.
- Multi-user from day one.
- Support the hardest ATS (Workday) in the first release, not as an afterthought.
- Learn from user corrections, silently, per user; learn question mappings globally.

**Non-goals (phase 1)**
- Auto-submit. The extension fills; the user reviews and clicks Submit.
- Server-side headless / direct-request submission (Tsenta-style). Possible later.
- Solving CAPTCHAs, handling email verification codes, or storing ATS passwords.

---

## 2. Principles

1. **Blank + highlight beats a guess.** Anything not confidently mapped is left empty
   and flagged, never filled with a guess.
2. **Never infer sensitive attributes** (gender, race, disability, veteran status,
   criminal record, work authorization, sponsorship). Profile answer or blank.
3. **The shared dictionary holds mappings, never personal data.** Only
   `question → field` mappings are cross-user. Answers and profiles are per-user.
4. **Store facts, not clicks.** Learned answers are stored as plain-language profile
   facts, not option strings, because option wording differs per company
   ("Woman" vs "Female").
5. **No hardcoded values.** Every threshold, timeout, model name and vote count below
   is a `config.py` env var.
6. **The LLM never sees an ATS password** and the extension never stores one.

---

## 3. Architecture

```text
content script (per ATS page)          Flask API (api.py)                 Postgres / Gemini|Claude
  ├─ extract form → FieldSpec[]   ──►   POST /autofill/plan       ──►    question_mappings (shared)
  ├─ fill fields + mark source    ◄──   {field → value, source,          user_profile_facts
  ├─ overlay: review UI                  confidence}                     user_answers
  └─ on Submit click: diff        ──►   POST /autofill/learn      ──►    LLM (mapping / drafting)
```

- The extension **never calls an LLM directly** (no API keys in the extension).
- Auth reuses the extension→API mechanism (`EXTENSION_API_KEY`, `X-Extension-Id`),
  extended with a per-user identity (the existing `detectUser` / `users` table).
- Autofill LLM traffic uses its **own API key and quota**, separate from the batch
  pipeline workers, so interactive fills never queue behind discovery jobs.

---

## 4. Data model (sketch)

```sql
-- per-user, plain-language + structured facts
user_profile_facts (
  id, user_id, fact_key TEXT,        -- e.g. gender, needs_sponsorship_now, work_auth_status
  fact_text TEXT,                    -- "Requires H-1B sponsorship: yes"
  value JSONB,                       -- structured value
  source TEXT,                       -- profile_form | resume | user_confirmed | learned
  updated_at, superseded_by
)

-- shared across users: NO personal data
-- One row per MEANING (canonical mapping); many phrasings point at it via question_aliases
question_mappings (
  id,
  options_shape TEXT,                -- coarse type: yesno | single | multi | text | date
  category TEXT,                     -- profile_field | derived | free_text | user_specific
  field_expr JSONB,                  -- {"fields":["work_authorized","needs_sponsorship_now"],
                                     --  "transform":"a AND NOT b"}
  confidence REAL, votes_for INT, votes_against INT,   -- shared by all aliases
  status TEXT,                       -- provisional | trusted | demoted
  sensitive BOOLEAN,                 -- legal / EEO class → stricter promotion rules
  created_at, updated_at
)

-- shared: one row per distinct PHRASING of a question
question_aliases (
  id, mapping_id REFERENCES question_mappings,
  question_norm TEXT,                -- normalized text
  options_hash TEXT NOT NULL,        -- hash of the normalized, sorted option set ('' = none)
                                     -- UNIQUE (question_norm, options_hash): exact-match key
  question_embedding VECTOR,
  polarity_cues TEXT[],              -- extracted negation/time cues, see §5 step 3 gate
  accepted_by TEXT,                  -- exact | embedding | llm_confirm | llm_classify
  llm_confirmed BOOLEAN,             -- required before a sensitive alias is used
  seen_count INT, created_at, last_seen_at
)

-- per-user answers to non-mappable questions + history for few-shot
user_answers (
  id, user_id, question_norm, question_embedding,
  answer_text, company, job_url, kind,   -- fact | company_specific | free_text
  created_at
)

-- what was filled and how, for the diff at submit time
autofill_events (
  id, user_id, job_url, ats, field_ref, question_norm,
  filled_value, source,              -- profile | llm | blank
  final_value, changed BOOLEAN, created_at
)
```

Sensitive facts (EEO, work authorization) are stored encrypted at rest and are never
copied into `question_mappings`.

---

## 5. Fill pipeline

**Built so far (2026-12-02): a read-only version of step 1** in
`chrome-extension/field_scan.js`. The panel, "Read choices" and "Copy all reports" below belong to
this Chrome extension, which ships in the third pull request; they need that extension loaded in the
browser, and nothing else in this repository provides them. The console probe
`scripts/autofill_field_probe.js` is a separate, smaller tool (it prints a table of the fields it finds,
and has no panel, no "Read choices" and no stored reports). The scanner rescans when the page changes, shows the fields in a
small panel and keeps the last reports in extension storage. It opens each dropdown and
closes it without picking, on its own while the user is idle (`AUTOFILL_AUTO_READ`,
`AUTOFILL_IDLE_MS`), and again on "Read choices"; a dropdown that could not be read carries
the reason in `choices_note`. The panel also stays on pages without fields (Review) so the
stored reports can be copied. It fills nothing and sends nothing. Since 2026-12-02 (user's
choice, for testing and later auto-correction) it also reads each field's value: reports carry
`filled`, `value`, `changed` and `value_before`, kept in extension storage and included in
"Copy all reports". Passwords are skipped; ID and card number fields are marked "(not read)".
Since 2026-12-11 the same button also copies a **click log** (`autofill/step-log.js`, storage key
`autofillClicks`, last 200): one row per Next / Submit click the detector judged, with what was
clicked (tag, id, text, aria-label, data-* names), how (click, Enter, form submit), the verdict, the
counts it saw (boxes before/after, errors, new boxes, new message text, locked boxes), and the
requests the page sent (method, address without query, status, how many of your answers each
carried, and the kinds of file it carried, e.g. `application/pdf` — never file names or contents), plus the ids it saw: `ids.sent` (in its address or contents), `ids.received` (in the site's reply) and `ids.reused` (already seen on an earlier click, i.e. the id tying pages of one application together). Ids are the long numbers / codes / GUIDs; your own answers are never listed. Reply text is read only to find ids and never kept. Never your answers (they are blanked out of message text). Copy now gives
`{ "pages": [...], "clicks": [...] }`; Clear clears both. Its purpose: build the per-site rules of
`autofill-application-lifecycle-design.md` §4 from real applications.
On Greenhouse-style forms an upload takes its label and required flag from the titled group
around it, stays in the report after the file box is replaced by the file name, and a custom
combobox's chosen answer is read from beside its text box. Not covered yet: choices of those
comboboxes, cross-origin frames, search-based lists that
only show choices after typing, and virtualised lists (only the rendered options are read).
Settings are the `AUTOFILL_*` constants in `chrome-extension/autofill/settings.js`.

1. **Extract** the form into `FieldSpec[]`: `{ref, label, type, options[], required,
   section, autocomplete, name/id, platform_id}`. Source: DOM + accessibility tree;
   screenshot fallback only for widgets the DOM cannot describe (Workday, §11).
   **Skip fields the user cannot access** (hidden, transparent, positioned out of reach,
   clipped or covered by another element): they can be traps that collect data the
   visible form never asked for. Two cases are not traps and stay in scope: a field that
   is only outside the viewport but reachable by scrolling, and a hidden native input
   (file, radio, checkbox) that backs a visible control. Associate such an input with its
   visible label or proxy, then fill it and highlight the visible control. Also skip
   CSRF/token/honeypot/CAPTCHA fields. Skipped fields are neither filled nor sent to the
   server.
2. **Layer 1 — attributes.** `autocomplete`, `type=email|tel`, known platform ids
   (`data-automation-id` on Workday, stable names on Greenhouse/Lever/Ashby) map
   the obvious fields with no LLM call.
3. **Layer 2 — shared dictionary (alias cascade).** Every distinct phrasing is stored
   as an alias of one canonical mapping. A new phrasing is resolved by the cheapest
   step that can decide, in this order; the LLM is a last resort, not the default:
   1. **Normalize + exact match** on `question_aliases (question_norm, options_hash)`,
      so the same wording with different options is a different alias. No cost.
   2. **Embedding nearest neighbour** (small local model, CPU-cheap). If similarity
      ≥ `AUTOFILL_ALIAS_ACCEPT_SIM` **and** the negation gate passes **and** the
      qualifier gate passes (cues and option set match, below) **and** the
      mapping is not `sensitive` (or the nearest alias is already `llm_confirmed`),
      accept: insert a new alias pointing at that mapping. No LLM call.
   3. **Gray zone.** Similarity between `AUTOFILL_ALIAS_REVIEW_SIM` and the accept
      threshold, **or** the negation or qualifier gate fails, **or** the mapping is
      `sensitive`
      → one small "same question?" LLM call against the top candidate. Confirmed →
      new alias (`llm_confirmed = true`); rejected → falls to Layer 3.
   4. **Below `AUTOFILL_ALIAS_REVIEW_SIM`** → Layer 3.

   **Negation gate (deterministic).** Embeddings place "Do you require sponsorship?"
   and "Do you *not* require sponsorship?" very close together, so similarity alone is
   never trusted. Extract polarity cues from both texts (`not`, `no`, `without`,
   `unless`, `never`, `no longer`, and time cues such as `now`, `currently`, `future`,
   `in the future`, `ever`; list lives in config, per language). If the cue sets
   differ, the pair goes to the LLM regardless of similarity.

   **Qualifier gate (added 2026-12-02).** The negation gate is not enough: "Bachelor's
   degree?" and "Master's degree?" share almost every word. Cue extraction also covers
   degree level, numbers (years, age, amounts), country/region and language. A new
   phrasing is auto-accepted only if those cues **and** the normalized option set match
   the candidate alias; otherwise it goes to the LLM. Both paths (exact match, and the
   embedding / LLM path that inserts an alias) use the same
   `(question_norm, options_hash)` key. Answers themselves are never
   reused by similarity. (Source: AutoApplyMax code comments report a fuzzy answer
   cache submitting a wrong degree answer.)

   A resolved alias → evaluate the mapping's `field_expr` against the user's facts.
   Cost note: each new phrasing is paid for once, globally, and never again; phrasings
   repeat heavily, so LLM calls fall off as coverage grows.
4. **Layer 3 — unseen question.** One batched LLM call per page classifies each
   unseen question into a category (§6) and, for `profile_field`, proposes
   `field_expr`. Result stored as a `provisional` canonical mapping plus its first
   alias (`accepted_by = llm_classify`). The call may also point the phrasing at an
   existing mapping the embedding step missed; that adds an alias, not a new mapping.
5. **Answer.** `profile_field` → deterministic evaluation, then option translation
   (alias lists + LLM picks among the *actual* on-page options, or `unknown`).
   `derived` / `free_text` → see §6. Anything unresolved → blank + highlight.
6. **Fill** with framework-safe writes (native value setter + `input`/`change`/`blur`
   events; React/Workday controlled inputs ignore plain `.value =`). Record every
   filled value + source in `autofill_events`.
7. **Review overlay.** Low-confidence and blank required fields listed; nothing submits.

---

## 6. Question routing categories

| Category | Example | Answered how | In shared dictionary? |
|---|---|---|---|
| `profile_field` | gender, phone, sponsorship | Deterministic from facts via `field_expr` | **Yes** |
| `derived` | "Worked at X or an affiliate?", "years of Python?" | "Worked at X": see §0.3 (no match → No). Other derived questions: **blank + highlight**. Possible affiliate source: `fein_domain_map` parent/subsidiary | No (depends on company) |
| `free_text` | "Why us?", "hardest problem?" | LLM draft from resume + JD + user's past answers as few-shot; always flagged draft | No |
| `user_specific` | one-off custom question | Blank; learned per user from the answer | No |

Only stable personal-fact questions enter the shared dictionary. Company-parameterized
questions never do (avoids a combinatorial flood).

---

## 7. Mapping record and confidence

- `field_expr` carries **field(s) + transform**, so polarity is decided once per unique
  question and is deterministic at runtime:
  - "Require sponsorship?" → `needs_sponsorship_now`, identity
  - "Authorized without sponsorship?" → `work_authorized AND NOT needs_sponsorship_now`
- Options are **not** stored; they are translated per form at runtime.
- New mapping = `provisional`: field is filled but highlighted. Promotion to `trusted`
  needs `AUTOFILL_PROMOTE_VOTES` agreeing users (config). `sensitive` mappings use a
  higher bar (`AUTOFILL_PROMOTE_VOTES_SENSITIVE`) and require the quote-justification check.
- Votes and status live on the **canonical mapping** and are shared by all its aliases.
  An alias inherits the mapping's `field_expr`, so an alias is only valid if it means
  the same thing *with the same polarity* — this is exactly what the negation gate in
  §5 step 3 protects.
- Demotion: if the correction rate on a mapping exceeds `AUTOFILL_DEMOTE_RATE` over a
  minimum sample, set `demoted` (falls back to Layer 3 / blank). If corrections
  concentrate on **one alias** while the mapping is otherwise healthy, detach that alias
  (delete it, or re-point it after an LLM re-classification) instead of demoting the
  whole mapping — a wrongly accepted alias must not poison its siblings.
- Threshold calibration: `AUTOFILL_ALIAS_ACCEPT_SIM` / `AUTOFILL_ALIAS_REVIEW_SIM` are
  set from the phase 0 benchmark (§14), which must record how many real questions land
  in each cascade step and the false-accept rate at candidate thresholds.
- Known trap: **near-neighbour fields with the same value** (now vs future sponsorship;
  relocate vs remote). The classifier must quote the question wording that justifies the
  chosen field; a mapping with no supporting wording is rejected.

---

## 8. Learning loop (silent by default)

At Submit click, diff `filled_value` vs current value per field. Only learn on an
actual submit (abandoned forms are ignored).

- **Blank filled by user / value changed** → one LLM call with
  `{question, options, user_answer, profile facts}` returning:
  `maps_to_field | none`, `transform`, `profile_value_agrees`, `new_fact`,
  `justifying_quote`, `confidence`.
  - mapping right, profile agrees → **vote for** mapping
  - mapping right, profile disagrees → **profile fact was stale** → update fact
    (`source = user_confirmed`, highest priority)
  - mapping wrong / no field → `against` vote or category `user_specific`
  - answer varies by job (relocation etc.) → mark **context-dependent**, flag, never
    silently overwrite
- New facts are stored as text, e.g. "Gender: woman", and outrank LLM/profile-form values.
- History kept (`superseded_by`) so the user can review/undo learned facts on the
  profile page.
- Reverse inference from the answer alone is used **only** when no mapping was proposed,
  and only with the question in the prompt (Yes/No is ambiguous without it).

---

## 9. Sensitive-field policy

Never inferred or guessed: gender, race/ethnicity, disability, veteran status,
criminal history, work authorization, sponsorship, salary history. Rule: profile
answer (or `user_confirmed` fact) → fill; otherwise blank + highlight. The first time
the user answers, that answer becomes the fact. The name is never used to infer gender.

**Marketing opt-ins** ("email me about other openings", talent-community sign-up) are a
fixed deterministic "No" / unchecked, never decided by the LLM. A **required** consent
(privacy, data processing, text messages, acknowledgement) is given automatically and listed
in the panel so the user sees it (changed by the user 2026-12-09; before, it was only
highlighted). A required **text box** that asks the user to certify or sign gets the legal
name.

---

## 10. LLM call types and model choice

| Call | When | Shape |
|---|---|---|
| Category + mapping | unseen question | batched per page, small/fast model |
| "Same question?" confirm | embedding near-hit | tiny, per candidate |
| Option pick | option text can't be alias-matched | constrained to real options or `unknown` |
| Free-text draft | `free_text` fields | stronger model, resume + JD + few-shot |
| Learning / distillation | after submit | one per changed field |

Models are config (`AUTOFILL_MODEL_FAST`, `AUTOFILL_MODEL_STRONG`). Candidate split:
Haiku-class or Gemini Flash-class for mapping/option picks, Sonnet-class or larger Gemini
for drafts. **Decide by benchmark, not opinion** (§13 step 0). Estimated budget per
page: deterministic fill < 1 s, one batched call ~2–5 s (small model), most time is
user review. Fire the mapping call as soon as questions are visible so it overlaps with
deterministic filling.

---

## 11. Workday (hardest ATS — in scope for phase 1)

Why it is hard: multi-step SPA (no page loads), custom widgets, per-tenant account,
repeatable sections, tenant-customised questions.

**Flow to support:** Apply → (Autofill with Resume / Apply Manually) → Sign in / Create
account → My Information → My Experience → Application Questions → Voluntary
Disclosures → Self Identify → Review → Submit.

| Problem | Approach |
|---|---|
| SPA, steps swap without navigation | `MutationObserver` on the app root; a step detector keyed on the stepper/section headings; run extract→plan→fill per step |
| Stable hooks | Workday exposes `data-automation-id` on most fields — primary Layer 1 key for a Workday adapter (name, email, phone, address, country/state, etc.) |
| Custom dropdowns / listboxes | Adapter routine: click the trigger → wait for popup → type-ahead → select the option by text; fallback to screenshot-assisted pick if the popup is unlabeled |
| Date widgets | Separate month/day/year spinbuttons; fill each part, dispatch events |
| Controlled React inputs | Native setter + `input`/`change`/`blur` |
| Repeatable sections (jobs, education, languages) | Read the count from structured resume/profile; click "Add" N times, fill each instance by index; ordered work history in profile |
| Resume upload | Fetch the PDF from the API as a `Blob`, attach via `DataTransfer` to the file input; verify the parsed-resume prefill Workday performs and reconcile (Workday may pre-populate from parsing — diff before overwriting) |
| Login / account creation | **The extension stops and hands control to the user.** No passwords stored or filled by us; the browser password manager / user does it. Email verification is manual in phase 1. Extension resumes when the stepper shows the first application step |
| Tenant-custom questions | Fall through to Layers 2–3 (shared dictionary + LLM) exactly like any other ATS |
| Manifest | `*.myworkdayjobs.com`, `*.myworkdaysite.com` already matched; verify the application-step URLs are covered |

Workday adapter = a thin layer that provides `extractFields()`, `fillField()` and
`onStepChange()` for the core pipeline; question mapping/answering stays platform-agnostic.

**Risk:** Workday markup changes break selectors. Mitigation: `data-automation-id` first,
label-based fallback, an adapter self-check that reports "0 fields detected" to the
overlay instead of failing silently, and a fixture-based test set (saved DOM snapshots).

---

## 12. Other platforms

Same adapter interface (`extractFields`, `fillField`, `onStepChange`), phased after the
core: Greenhouse, Lever, Ashby, SmartRecruiters (standard forms, mostly Layer 1) →
iCIMS, Taleo, SuccessFactors (wizards, iframes) → Oracle CandidateExperience, others.
The platform list is driven by the extension's existing content-script match list.

---

## 13. Multi-user and privacy

- Every table with personal data is keyed by `user_id`; `question_mappings` is the only
  shared table and holds no answers or profile values.
- Encrypt sensitive facts at rest; never log answers, resume text or facts (log ids
  and categories only — use `init_logging`).
- The resume/profile sent to the LLM is a privacy decision to state to users; only
  the relevant slices are sent per call.
- Shared mappings are seeded/verified by the `sensitive` promotion bar so one user's
  mistake cannot become everyone's rule.
- Per-user rate limits on LLM-backed endpoints.
- **Page text is untrusted data.** A malicious page could put instructions in a question
  that then reaches other users through the shared dictionary. Shared rows store a
  **reworded, neutral** form of the question for LLM prompts and display, not the raw
  page text; the exact-match key can be a hash of the normalized original. LLM prompts
  mark page text as data, and outputs are limited to known field names and transforms.

---

## 14. Phased plan

0. **Benchmark (≈1 h):** 30–50 real questions × 2–3 candidate models; measure latency,
   grounding to resume, valid-option rate, polarity accuracy. Pick models from data.
   Also measure the alias cascade (§5 step 3): share of questions resolved by exact /
   embedding / gray-zone LLM / full classify, and the false-accept rate (incl. negated
   pairs) at candidate similarity thresholds, to set `AUTOFILL_ALIAS_*_SIM`.
1. **Profile + storage:** tables (§4), profile editor (Streamlit), resume ingestion.
2. **Core pipeline + one simple ATS** (Greenhouse): Layers 1–3, overlay, blank+highlight.
3. **Learning loop + shared dictionary** with confidence/promotion rules.
4. **Workday adapter** (§11) on saved-DOM fixtures first, then live.
5. Lever, Ashby, SmartRecruiters; then wizard ATSs.
6. `derived` questions (resume-employer + affiliate lookup); free-text drafting polish.

---

## 15. Open questions

- Encryption approach and key management for sensitive facts.
- Embedding model + vector store (pgvector on the existing Postgres vs external).
- Where the profile editor lives (Streamlit page vs extension options page).
- Whether Workday "Autofill with Resume" should be used or bypassed (parsing quality
  varies; reconciliation logic needed either way).
- Shared-row rewording (§13): the schema in §4 (`question_norm`) needs adjusting once
  agreed; confirm the reworded text keeps negation and qualifier cues intact.
- Later: fully automatic server-side submission (browser or direct-request), email
  verification handling via the existing email-tracking pipeline.

---

## 16. Ideas from the open-source review (2026-12-02)

**Proposed next** (not yet placed in a phase):
- **Pre-fill warning:** no-sponsorship wording in the job description (checked against
  our H1B data), ineligible location, already applied, likely scam.
- **"Report problem" button:** copies the form's structure, never the user's answers,
  so a badly handled form can be reproduced as a test fixture.

**Later / nice to have:**
- Review panel with jump-to-field, undo fill and "remember this answer".
- Built-in practice form for testing without a real application.
- After the user submits, confirm the on-screen success message and log the application.
- Upload the resume first, wait for the site to parse it, then correct the prefill.
- Send the LLM profile field **names** only, with values filled in locally, where the
  call does not need values (mapping does not; free-text drafting does).
- Open collapsed "edit" cards before scanning a page.
- Check drafted free text for skills or claims not present in the resume.
- Track LLM token cost per call type.

**Not adopting:** CAPTCHA solving, auto-submit, agent-created ATS accounts and stored
passwords, leaning "yes" on skill questions.

## 17. Repositories reviewed (2026-12-02)

Partial reads, none run. "Names/README only" means the source was not read.
ApplyPilot, job-autopilot are AGPL: do not copy their code.

| Repository | Usefulness | Depth |
|---|---|---|
| [JasleenMinhas578/fill_up](https://github.com/JasleenMinhas578/fill_up) | High: trap-field skipping, review panel, local mapping-only AI | Source skimmed |
| [Br1an67/OpenJobAutofill](https://github.com/Br1an67/OpenJobAutofill) | High: values never sent to AI, generic label extraction | Source read in parts |
| [w4seemdev/Auto-Fill-Forms](https://github.com/w4seemdev/Auto-Fill-Forms) | High: answer rules and safety checks (agent playbook) | Rules read |
| [Azoo92i/AutoApplyMax](https://github.com/Azoo92i/AutoApplyMax) | High: failure lessons in code comments | Source skimmed |
| [wadekarg/JobMatchAI](https://github.com/wadekarg/JobMatchAI) | High: visa-phrase warning, H1B badge, field filter | Source read in parts |
| [LuisMIguelFurlanettoSousa/auto-apply-bot](https://github.com/LuisMIguelFurlanettoSousa/auto-apply-bot) | Partial: PII placeholders, failure codes, cost tracking | Source skimmed |
| [Pickle-Pixel/ApplyPilot](https://github.com/Pickle-Pixel/ApplyPilot) | Partial: eligibility and salary rules, text validator | Source read in parts |
| [andrewmillercode/Autofill-Jobs](https://github.com/andrewmillercode/Autofill-Jobs) | Partial: Workday step detection, "Add" loop | Reviewed 2026-09-20 |
| [BhairavJShah/JobPilot-AI](https://github.com/BhairavJShah/JobPilot-AI) | Partial: unanswered-question queue | Function names only |
| [ajitsingh98/Auto-Job-Form-Filler-Agent](https://github.com/ajitsingh98/Auto-Job-Form-Filler-Agent) | Partial: human feedback loop | Names only |
| [garynks/job-app-autofill](https://github.com/garynks/job-app-autofill) | Low: regex field matching | Source read |
| [lovincyrus/job-autofiller](https://github.com/lovincyrus/job-autofiller) | Low: fixed site mapping | Names/README only |
| [subramanya1997/Autofill](https://github.com/subramanya1997/Autofill) | Low: substring label matching | Source skimmed |
| [Anshul439/job-auto-apply](https://github.com/Anshul439/job-auto-apply) | Not relevant: one-click apply on two job sites | README only |
| [Schlaflied/job-autopilot](https://github.com/Schlaflied/job-autopilot) | Not relevant: outreach and resumes | Names/README only |
| [FahimFBA/applyforge](https://github.com/FahimFBA/applyforge) | Not relevant: cover letters and emails | README only |

## 18. Ideas from looking at Simplify (2026-12-02)

Sources: its page script (read in full, never run) and one saved snapshot of its side panel
on a Workday application. Proprietary: take the ideas, do not copy code. Nothing here is
built or placed in a phase yet.

### 18.1 What the page script does

It is only the part that fills. Each message to it carries where the field is (XPath to the
surrounding block and to the field, including inside shadow roots), a fill method name looked
up in a fixed table (unknown or missing name = default filler) and the value. It reports back
filled, error or skipped. It runs in the page's own context, which is what reaching React or
site UI libraries requires.

The script has no general field discovery, question understanding or profile-to-answer mapping
(one partial exception: a handler for Workday work-experience rows). A search for the usual
network calls found none. That the instructions come from the extension's other script is an
inference; where the per-site paths are stored is not shown.

This supports keeping instructions as data and the filling code fixed.

### 18.2 Filling techniques worth taking

- Wait until a React page has attached its handlers before filling, so values are not wiped.
- Check a checkbox or radio again shortly after clicking and retry once.
- Number boxes: turn "$120,000" into 120000 and refuse shorthand such as "120k".
- Long dropdowns (seen for iCIMS): temporarily reveal and scroll the list so every choice
  loads, then restore the page.
- Custom dropdowns built with react-select: read choices and set one through the component's
  own data. Untested by us; may solve the Greenhouse choices gap noted in §5.
- Text boxes: try the browser's insert-text command first, fall back to setting the value and
  sending events.
- File upload: attach with `DataTransfer`; intercept the file picker where there is no usable
  file input.
- Repeated work/education rows: match existing rows before pressing "Add", to avoid duplicates.
- Expect separate handlers for rich text editors and UI libraries (TinyMCE, Dijit, UI5).

**Not to copy:** partial-text option matching ("contains", "starts with"). "male" is contained
in "female". For sensitive questions accept exact matches only, otherwise blank + highlight.

### 18.3 Side panel ideas

- Leave Continue and Submit to the user (matches fill-and-review). Their panel's own Continue
  button was disabled on the screen seen.
- Say when the page has no field for something (e.g. cover letter), so it is not mistaken for
  a miss.
- Show a "stay on this page" notice while filling.
- "Report" button (see §16): our idea is to attach the problem field's cleaned markup, with no
  typed values or personal text.
- Draw the panel inside a shadow root, so the site's styles and ours do not affect each other.
- Ours should list what was filled, skipped or failed and highlight each blank or doubtful
  field. The snapshot did not show such a list.
- Later, not part of autofill: resume match score, resume tailoring, referrals.

### 18.4 Main content script

Seen later; key sections read, not the whole file; never run. It decides what goes where, and
18.1 describes only the part that types. Its server calls go through a background script that
was not read.

- Field maps are per site. It asks the background script for them, falls back to a stored
  copy, then to a bundled `remoteConfig.json`.
- Custom questions are located with per-site paths (field block, section, label, input,
  options), with code for a user-picked path. No site-independent field finder was seen in
  the sections read.
- Answers for those questions are requested from their server by question label.
- Some answers are rules in the script. "Worked here before?" compares past employers with the
  company name and stays unanswered when the match is unclear. Some start-date questions are
  filled from today's date.
- It queues events about answers and edits, and offers "report this AI answer".
- "Continue and submit automatically" is a user setting: off unless turned on, and a site's
  map entry can block it. After clicking, it checks for progress, error banners and CAPTCHAs.
- "Best effort" mode answers every question; its own description includes ticking required
  consent boxes.

**Worth taking:**
- Field maps as data, updatable without an extension release, with a stored fallback.
- The "worked here before" rule, including blank when unsure (our `derived` questions, §6).
- Classify each question as excluded (ID numbers), self-identification, personal or normal;
  never handle the first, mask sensitive values in logs.
- Never overwrite a value the user edited.
- Rate-limit page rescans so a changing page cannot make the extension loop.

**Not taking:** auto-submit (we chose fill-and-review); answering everything and ticking
consents (blank + highlight beats a guess).

### 18.5 Field map (`remoteConfig.json`, bundled copy of version 3.1.17)

Looked at by summary plus Workday and Greenhouse samples only. The server's copy may differ.

- 59 job sites, each with hand-written paths: site URLs, fields, custom-question blocks,
  Continue and Submit buttons, "application submitted" page.
- Very large: field entries serialise to about 13 MB for Greenhouse and 6 MB for Workday.
- A field entry is a step list: where, what to do, optional condition, and how to confirm.
  Example, Workday resume: remove the old file, upload, wait up to 10 s for it to appear.
- 25 fill methods are named; most steps are plain clicks, the rest include React, jQuery, UI5,
  Dijit and rich-text handlers.
- No site entry in this copy sets auto-advance.

### 18.6 What this means for our design (proposed)

- Their coverage rests on a large amount of per-site work that we cannot match by hand.
- Use our general scanner as the base and add small per-site recipes only where it fails.
- Their recipe shape is a good reference, especially the confirm step. Do not copy their
  entries; they are Simplify's work.

### 18.7 Background script (server calls)

Read later, in parts, from the installed version 3.1.17; never run, and no network traffic
was watched. Not checked: what their server does with the data, the exact contents of a
saved-answer event, and what the page scripts send on their own. The "not read" remarks in
18.1 and 18.4 are answered here.

**Getting answers**
- Questions go to their server in batches of up to 20; a failed batch is retried once.
- Each carries the label, choices, section, form context, required flag and job details
  (title, description, company, location, salary).
- A second call sends tracked fields with the same job details.
- Saved answers live on their server, fed by a local queue with retries.

**Other things that leave the browser**

| What | Where | Condition seen in the code |
|---|---|---|
| Usage and error events | `api.axiom.co` | analytics setting on, or an automated run |
| Usage events | `boar.simplify.jobs` | "user events" setting on |
| Bad-autofill report | their server | user reports a field; sensitive-looking values are replaced by their length |
| Problem report | their server | with "debugging" on, attaches page state and screen recordings |
| LinkedIn connections | `api.village.ai` (bundled third party) | needs a Village sign-in token; read through the user's LinkedIn session |

**Privacy**
- Screen recording masks only password boxes in the settings seen. It depends on the
  "debugging" setting and a server switch. After an update with no saved settings, debugging
  defaults to on; the fresh-install default was not confirmed.
- The extension may run on every site and has cookie, tab and web-request permissions.
- It can import a profile from LinkedIn and open a Gmail tab to fill in an email address.

**Worth taking:**
- Detect a submitted application from the site's successful submit request or "submitted"
  page, with a rule per site.
- Send choices, section and the required flag with each question.
- Redact sensitive values before they reach any report or log. Our scanner's "Copy all
  reports" includes real values for testing, so this is needed before anyone else uses it.

**Not taking:** screen recording, permissions beyond what filling needs, third-party data
syncing.

### 18.8 Automated apply runs

Traced in parts of the background script and main content script; never run.

**How a run is marked**
- A cookie named `simplify_automation_run` on simplify.jobs marks an automated session.
- A message, `setAutoApplyRunContext`, stores a submission id and an attempt id (optionally a
  job posting id and a trace) for the session.

**What changes in such a session**
- Usage events are sent even when the analytics setting is off, tagged with those ids.
- Continuous filling is forced on.
- Saved-answer events are not recorded.
- The fill prompt panel opens on a different view.

The auto-advance check reads only the site's field map and the user's setting (off by
default), not the automation flag. Only that function was checked, not every path that can
press a button.

**Not found:** nothing in the extension was seen setting the cookie or sending the run ids.
The program driving these runs is presumably outside the extension; this is not proven. Test
override hooks also exist and were not traced.

**Worth taking:** mark automated test runs so what they fill is never saved as the user's
real answers.
