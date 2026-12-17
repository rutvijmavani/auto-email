# Application Lifecycle — Next / Submit Detection, "Did you apply here?", Email Tracking

Status: **AGREED in discussion 2026-12-11. Step 1 of §7, the general (unsupported-ATS) detection, is
BUILT 2026-12-11** (no button words): `autofill/net-watch.js` (page-world request watcher),
`step-net.js`, `step-snapshot.js`, `step-outcome.js` (the decision), `step-watch.js` (click → settle →
judge), wired in `save.js`; tuning values in `settings.js` (`AUTOFILL_STEP_*`). Checks:
`autofill_prototype/checks/steps_check.py` + `pages/steps.html` (nine kinds of click).
One safety choice: a submit signal other than the request itself (form gone, new message, boxes
locked) only counts when the page also sent the user's answers; otherwise the verdict is "unsure" and
only a draft is kept (blank is better than wrong). The save popup is built (a detected Submit opens job capture's "add a job" form, `save.js` → `background.js` → `content.js`; the decision log it sends is in `autofill-question-matching-design.md` 14.8 step 9). Not built yet: per-ATS rules, the "Did you apply here?" badge, email.
Part of the autofill prototype (`autofill-design.md` §0, `autofill-question-matching-design.md`).
Email tracking is described here for the whole picture only (§6); see §7 for when it is built.

---

## 1. The idea in one line

Fill the form → the user clicks Next / Submit → we know it was a real submit → answers are saved
**and** the job lands in the pipeline (one popup, no second extension) → later the confirmation
email updates the status. One full application lifecycle.

## 2. Rules agreed with the user

1. **Detection decides on its own.** The popup and the user's "Yes" are a safety net only; they
   never decide whether a click was a submit.
2. **No hardcoded button words.** There are many ways to say Next / Submit.
3. **Per-ATS rules first, general check only for unsupported ATS** (§4 vs §5).
4. **Blank is better than wrong:** an abandoned or half-filled form is never saved. Leaving the
   page does **not** mean "applied".
5. **Email is not relied on** for detection or as the safety net (the user has not connected
   mail to this feature, and gave no permission to read it for it).
6. **Never submit a real application while testing.**
7. Every waiting time / number of days is one setting in `settings.js`, not hardcoded.

## 3. Catching the click (all sites, no words)

The extension listens at page level for: a click on a button, a link or anything acting as one,
every form-send event, and Enter inside a form. The click itself is always caught, whatever the
button says (icon-only, other language, "Apply", "Finish", "Send"). Only the *meaning*
(Next or Submit) is decided afterwards (§4, §5).

## 4. Supported ATS: exact rule per ATS (the sure-shot level)

Each supported ATS (first: Greenhouse, Ashby, iCIMS, Workday) has its own rule file: what its
Next and Submit controls look like (markers, form target), what request the submit sends and what
reply means success, what its thank-you state looks like. One file per ATS, one job per file.

How a rule gets its proof (we cannot submit real applications to test):
- **Reading the pages without submitting** → button markers, form target, step structure.
- **The user's real submissions** → a small private log: on a supported ATS every Next / Submit
  click records what the page showed before and after. After a few real applications the log is
  read and each rule is confirmed or fixed.

Until the log confirms an ATS, its rule is marked **unconfirmed** and §5 backs it up.

## 5. Unsupported ATS: the general before-and-after check

Used only where no per-ATS rule exists (and as backup for unconfirmed rules). After any caught
click, from the strongest signal down:

| After the click | Meaning | Result |
|---|---|---|
| Page sent the application, got an OK reply | submit | save answers + open popup |
| Filled boxes gone, no new boxes | submit (thank-you) | save + popup |
| New message block appears (e.g. iCIMS green box), no box marked as error | submit | save + popup |
| Boxes / button became locked or disabled | submit | save + popup |
| Filled boxes replaced by new empty boxes | Next page | keep draft only |
| Error text appeared, or nothing changed | blocked | save nothing |

Known limit: a site that keeps the boxes, shows no message, locks nothing and sends nothing we can
see is not detected; it falls to the badge in §8.

## 6. The lifecycle

1. **Fill** (existing pipeline).
2. **Next / Submit detected** (§3–§5). Next → draft only. Submit → step 3.
3. **Save popup** opens by itself: answers saved to the profile **and** the job added to the
   pipeline together. Company and role are **editable boxes**, pre-filled from the page (we are
   not sure of them), plus job link and date. The earlier "add to pipeline" extension must not
   double-save (check what it sends before building).
4. **Confirmation email** arrives later → matched to the application, filtered from other mail
   (`email-status-tracking.md`) → status updates through the lifecycle (applied → interview →
   offer / rejected …).

## 7. Order of work (agreed)

1. Replace the word-list detection with §3–§5 (per-ATS rules + general fallback).
2. Confirm it with the user's real submissions (the §4 log).
3. Build the "Did you apply here?" badge and the save popup (§8, §6 step 3).
4. **Only after steps 1–3 are confirmed does email tracking get integrated** (§6 step 4).

## 8. "Did you apply here?" badge (safety net only)

When detection is unsure (no signal), or a draft was left, the panel shows a small badge
"Did you apply here?". It opens the same popup with **company and role editable**. It never saves
by itself and never decides; it only helps. Unconfirmed drafts expire after N days
(`settings.js`); abandoned forms are ignored.

## 9. Open points

- ~~What the existing "add to pipeline" extension sends~~ Answered (2026-12-15): job capture's "add a job" form POSTs `/add-application` {company, job_url, job_title, status (active|prospective), user_id} (`api.py`, `content.js`). The popup sends the same.
- Per-ATS rules for ATS beyond the first four.
- Whether the badge also appears for Next-only sessions (probably not).

## 10. Company and role in the popup (agreed 2026-12-15)

- The popup is job capture's "add a job" form, opened by a detected Submit (§6 step 3). **"Add company
  to watchlist" is not touched.** The old job capture on job pages stays as it is until autofill
  replaces it.
- **Company:** the existing company decider (`autofill/clues/`), no website list.
- **Role (job title)**, built 2026-12-15 (`clues/title.js`, rules only, no model):
  1. Every clue that may hold it votes: `og:title`, JobPosting title, main heading, the tab title. A
     clue is cleaned first: the company's name, "Careers", and an opening like "Job Application for"
     are cut.
  2. A title held by more clues wins (the short one wins over a longer clue that contains it).
  3. A tie that the page's text does not settle gives blank. A clue ending in "Careers"/"Jobs" is
     never a title.
  The model was NOT used: `/choose` matches a stored answer to a list and has nothing to match a
  title to. If the count below shows too many blanks, a model step is added.
  The role stays an editable box.
- **Job capture's per-site heading list is not used** (it is a hardcoded site list).
- **Hand-over:** while the form is on screen `autofill/job.js` remembers company, title and the job's
  address for the tab. A detected Submit sends them to the background, which opens job capture's
  "Save Job" form in the top frame (`content.js`, message `SHOW_SUBMITTED_JOB`). On job pages the
  4-second auto-open is off; listing pages (watchlist form) keep it. The toolbar icon still works.
- **Accuracy is measured, not assumed:** recorded pages with the right title written down (like
  `clue_cases.json`, plus the Lever job), run the picker, count misses. Whether the model is good at
  picking a title is NOT yet known; the count decides. Not built yet.
