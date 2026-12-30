# Autofill: Question Matching Design

Status: **design only, nothing built** (written 2026-12-05; simplified 2026-12-07: no
popup, no votes, admin decides; changed 2026-12-09: the admin reviews Quora and Gemma
mismatches before training). This is the current design for matching application
questions. Where it differs from `autofill-design.md`, this file is newer.

**2026-12-14:** all data moves to Postgres and a decision log is added: see section 14
(Proposed). A prototype exists in `autofill_prototype/` (CSV files, models on the owner's
PC); where sections 1-13 say "nothing built" or "every model runs on the server", section 14
is newer.

Marks used: **Agreed** = decided by the owner. **Proposed** = suggested, not yet agreed.
**Open** = not decided or not tested.

## 1. Goal and rules (agreed)

- Do not make the user answer the same question again because it is worded differently.
- **No wrong fills.** A blank field is better than a wrong one. Target: about 70% of
  repeated questions answered.
- The user reviews every answer before Next or Submit.
- **Agreed 2026-12-07:** the user is never asked to label questions or confirm links. There
  is no popup and no vote. Gemma labels pairs in the background, the admin reviews every
  Quora and Gemma mismatch before it is trained (5.1, agreed 2026-12-09), and the users' behaviour is only **counted** to catch bad links (4.3).
  We do not trust user clicks as labels.
- Nothing slow in the fill path. A large model may run in the background only.
- Start simple; add complexity after the simple version works.
- Every model runs on the Python models server and that server holds no data (updated
  2026-12-14, section 14; today the prototype runs it on the owner's PC).
- Keep it working for one user first.

## 2. Profile (agreed)

The user starts with a basic profile and it grows from real applications.

- Resume information: past employment, education, projects, skills, awards, certifications.
- Personal information: first and last name, contact details, LinkedIn, GitHub, portfolio.
- Application questions: sponsorship, work authorization, gender, ethnicity, disability,
  veteran status and similar.

Sensitive answers (gender, race or ethnicity, disability, veteran status, work
authorization, sponsorship) come only from the user. They are never guessed.

## 3. Stored data (agreed unless marked)

| Item | Holds |
|---|---|
| Value | One value per user per root (a slot in the user's profile, 4.2) |
| Wording | One unique question text, with its embedding and the root it belongs to |
| Link | Two wordings judged the same, by Quora or by the admin answering "Same" (2026-12-09), in use or suspended. No guess or confirmed status (11.3) |
| Training row | Two wordings, Quora's verdict and scores, Gemma's label, the admin's label if reviewed, learned flag (section 6) |
| Admin example | A pair the admin decided, kept permanently (**proposed**, 5.2) |
| Wording monitor | Per user and wording: appearances and changes, all-time, reset on the admin's decision (4.3) |

- Several wordings can point to **one** root. A duplicate found later is **linked**, not
  deleted, so the link can also be undone.
- A negative wording ("without sponsorship") is stored as its own wording with the
  flipped answer.
- The **hiring** company's name is replaced with "this company" before matching and
  storing. Other company names stay as written.
- **How the extension finds the hiring company's short name (agreed 2026-12-12).** No single
  clue is trusted: a careers-site label ("JPMC Candidate Experience page"), a job title that
  holds a company-like name ("Ramp Advisory LLC") or an address ("14600 Myford") can all look
  like a name. One collector (`autofill/clues/collect.js`) gathers every clue into one record
  and decides nothing: the page title parts, `og:site_name`, job-posting data, the copyright
  line, logo text, the address, and what a site gives when asked (Workday's public job data,
  asked once per page by its `fetchClues`). For every site the job page itself is also fetched
  in the background (this page's address without its apply part), so the description is
  there to count in even on a question page. The decider (`clues/decide.js`) cuts every clue
  into runs of words and counts each run in the page's own text; the longest run said at
  least `AUTOFILL_CLUE_MIN_MENTIONS` times is the name. When no run is said often enough, nothing is masked (no guessing; the old
  title/address guess was removed). A name found on the job page is kept for the tab (same job address) because
  question pages hold few clues. No site names and no word lists except the words in
  `AUTOFILL_NOT_COMPANY`. Only the final short name goes to the server.
- **Countries are not blanked (agreed 2026-12-08).** A country name (or any location) stays
  as written in the wording; it is not replaced the way the hiring company's name is.
  Blanking could match "work in the US" to "work in Canada", which is a wrong fill. For
  simplicity every position is treated as a US job for now. Reading the job's country in
  each ATS is separate research of what the extension can see per ATS; it is a later
  improvement and not part of this design.
- **Agreed 2026-12-07, when two roots are joined** (the admin decides "same" for a pair
  whose wordings sit in different roots, or, since 2026-12-17, Quora says "same" while
  filling), values merge **per user**: only one value stored, keep it; both values equal,
  keep it; both values different, leave the field **blank** so the user answers again. A
  blank costs one answer; a wrong fill is never created.
- **Agreed 2026-12-17, the nightly sweep** (`night.join_judged_same`) joins pairs Quora judged
  "same" before joining moved to filling time. It skips a pair you answered "different" (in
  either order), a pair Gemma disagrees on that still waits for you, and a suspended wording.
  Two different saved answers merge by the rule above (blank, answered once); the sweep
  lists those pairs.

## 4. Full flow (agreed unless marked)

### 4.1 Start

The user fills a basic profile (section 2). Everything else is added while applying. The
basic profile roots start with a few seeded wordings each (open point 5).

### 4.2 Every question on an application

```text
Application question
 |  hiring company name -> "this company"
 v
Wording stored already? --yes--> fill the user's value for its root -----+
 | no                                                                    |
 | save the wording now, with its own root (proposed, below)             |
 v                                                                       |
Embedding: top n similar stored wordings                                 |
 |                                                                       |
 +-- nothing similar --> Quora skipped --> BLANK                         |
 v                                                                       |
Quora judges each of the n (swapped order only if first >= 0.5)          |
 +-- rejects all ------------------------> BLANK                         |
 +-- says "same" to one or more ---------> new wording JOINS their roots now   |
       (agreed 2026-12-17: the answer belongs to the root, so "same" means    |
        one shared answer, whether or not the user keeps the prefill)         |
                                         PREFILL the shared root's value -----+
                                                                         |
BLANK: user answers -> saved as the user's value for the new root        |
                                                                         v
                                                         User reviews the value
                                                          |                 |
                                                        keeps it        changes it
                                                          |                 |
                                          value stays        saved as the root's new value,
                                                              no question asked; the change
                                                              is counted (4.3)

Then, in the background (new wordings with similar candidates):
Gemma labels all n pairs -> labels go to the training table (section 5, 6)
```

- Quora scores a pair with the new wording first. Only if that score is at least 0.5 does it
  score the pair again in the swapped order. The pair is the same only if **both** scores are
  at least 0.5; otherwise it is different, and the second score stays empty.
- *n* is configurable; 5 is what has been tested.
- **Agreed (2026-12-06):** embedding searches **all** stored wordings, each with its own
  embedding. The *n* slots go to *n* different **roots** (a root = a question meaning and
  the wordings linked to it). Each root counts once, by its best-scoring wording, and Quora
  compares the new wording **only against that best wording**. Otherwise one root with
  many linked wordings fills all slots and Quora never sees another root. Example: C is
  closest to B (root 1), then A (root 1), then X (root 2): the candidates are B, X, and so
  on; A takes no slot of its own.
- **How the top n is found (agreed 2026-12-08).** Each wording's embedding is a list of a
  few hundred numbers. Two wordings get one **similarity score** (cosine similarity): multiply
  the two lists position by position, add the results, and divide by each list's length. The
  score runs from -1 to 1, and higher means closer in meaning. If every list is scaled to
  length 1 once, when it is stored, the score is just the multiply-and-add part. This does
  not depend on a special model; any embedding model works. To find the candidates for a new
  wording the server scores it against **every** stored wording, keeps the best wording per
  root, and returns the *n* best roots. The extension never does this.
- **The search runs in the database with pgvector (agreed 2026-12-09).** Embeddings are not
  held in the model service's memory, because memory is limited. This needs pgvector
  installed first (point 12). **Proposed:** an HNSW index on the embedding (cosine); ask it
  for the nearest wordings (a configurable count, larger than *n*), then keep the best per
  root. Unlike comparing with every wording, such an index can sometimes skip a close one.
  **Code built 2026-12-16 (not yet run against a real pgvector):** `vector_search.py` has two
  indexes behind one `nearest(question)`: `MemoryIndex` (numpy, the files on the PC, unchanged
  behaviour) and `DatabaseIndex` (`PostgresStorage.nearest`, cosine `<=>` on the HNSW index of
  `db/schema_autofill.py`). It asks for `AUTOFILL_VECTOR_FIRST_BATCH` wordings and doubles the
  ask until `matching.top_roots` has *n* different roots. `make_index` uses the database only when
  the `embedding` column exists. Wordings without a vector are filled at start and after each
  save (`DatabaseIndex.sync`). The VM's `m_emb` must be the same model as the PC's (hash check
  pending). The PC's test database has no pgvector, so the pgvector tests skip there.
- **The similarity score is used in two separate places (agreed 2026-12-08).** Do not mix
  them up:

  | | **A. Live, at fill time** | **B. Nightly check (training only)** |
  |---|---|---|
  | Purpose | Find candidates for Quora to judge | Test whether Quora still behaves well (section 6) |
  | Compares | The new wording against all stored wordings | Wordings already in the graph |
  | Picks | The top *n* roots, each by its best wording | The farthest pair inside each root, and the nearest wordings from other roots |
  | Output | Up to *n* wordings sent to Quora | Pairs for the check, then the check email |

- **Agreed (2026-12-07): save the wording at first sight, and the graph holds Quora's
  decisions only.** A new wording (not in the cache, not in the DB) is stored at once with
  its own root, so its embedding and the Gemma queue start without waiting. Quora's
  decision is applied to the graph as it is: if Quora links it to another root, the
  wording moves to that root. Gemma never changes the graph; it only labels pairs for
  training, and a disagreement between the two goes to the admin (section 6). Keeping the
  graph equal to Quora's decisions is what lets us trace a disagreement to its cause.
  - **The value when the match arrives (agreed, also when it arrives late):** if the user
    has not answered yet, the root's value is prefilled. If the user has already answered
    and the value differs, the user's new answer becomes the value for that root (4.2
    "When the user changes a filled value"). A late reply is never dropped because the
    user was faster than the server.
  - **Worst case, accepted:** if the admin later says the pair is different, the user
    answers once more where the link was wrong. No wrong value is kept (next point).
  - **A value remembers where it came from (agreed 2026-12-07).** Each value stores the
    wording that wrote it and the value it replaced. When a link is split, the value
    written through the split-off wording moves to that wording's new root, and the old
    root gets its previous value back. If no previous value is kept, the old root is left
    **blank**. Blank is acceptable and wrong is not. Example: A had Yes; the user typed No
    on W, W joined A and A became No; the admin splits W off. W's new root gets No, and A
    gets Yes back.
  - **Drafts and commit (agreed 2026-12-07).** What the user types is a **draft**, held in
    the extension's own storage only. Drafts become saved values (a **commit**) **only when
    the user clicks the final Submit** of the application, not on each page's Next, because
    a multi-page form (Workday) can be abandoned after page 2 and unfinished answers must
    not overwrite good stored values. Closing the tab, or leaving a page with Next, changes
    nothing on the server. The commit sends the wording text and the value together, so
    the server creates the wording if it is new and the commit does not depend on matching
    having finished (a late match follows the rule above). The draft stays in the
    extension's storage until the server confirms the commit, so a crash or a slow server
    at Submit loses nothing.
  - **What a commit sends (agreed 2026-12-07).** Every answer on the submitted
    application, typed, changed or kept from a prefill. Submitting means the user reviewed
    them all, so no extra check of "typed versus copied" is made. **The latest submit
    wins**: if two applications are open at once and both change the same question, the
    one submitted last overwrites the stored value, and the replaced value is remembered
    (the split rule above). Drafts are kept apart by application (ATS plus job or
    application URL); only the submitted application's drafts are sent, and other
    applications' drafts stay in the extension untouched.
  - **Drafts survive pages and restarts (agreed 2026-12-08).** Drafts are kept per
    application across pages and browser restarts, so the user can come back and the form
    is refilled from them. A draft is discarded after a configurable time since its last
    edit if the application is never submitted; the default is **24 hours**, because a user
    who does not return within about a day almost never submits that application. It is
    also deleted when the server confirms the commit. This keeps old drafts, and sensitive
    answers such as gender or disability, from sitting in browser storage.
  - **A draft is never used to prefill another question (agreed 2026-12-08).** A repeated
    question later in the same application is rare, and when it happens the wording is
    usually different, so the extension could not tell whether it is the same question
    without the whole pipeline (cache, embedding, Quora) anyway. It would also have to cope
    with two questions that only look alike, and with a user who answers the second one
    differently. So a later page takes the normal path: cache, then the server. The saved
    value (from earlier applications) fills it as for any question, and the draft is only
    for refilling the same field when the user returns to it.
  - **Submit detection is not part of this document (agreed 2026-12-08).** How the final
    Submit, and a failed submit, are detected differs per ATS and grows with every ATS the
    extension supports. It belongs to the general autofill design (`docs/autofill-design.md`).
    This document only needs the result: the extension reports "submitted" (commit) or
    nothing, and the drafts and monitoring counts follow it.
- **Storage shape (proposed):** relational, in Postgres. A wording table (text, embedding,
  root id); a link table (wording, wording, in use or suspended; it records Quora's direct
  decisions, so a root is sparse in the table but behaves as dense, 6); the training table
  (with Quora's verdict on each pair) and the admin example table (section 6); the check
  run and check result tables (section 6); a wording monitor table (user, wording,
  appearances, changes, 4.3). There is no change log table (11.2). The vote table and
  the per-user exception table of the earlier design are **removed**.
- **Table columns:** section 11.
- **Sharing across users (agreed 2026-12-06): the meaning is shared, the value is not.**
  - **Shared:** wordings, roots (a root is the question's *meaning*, for example "needs
    sponsorship"), links and Gemma's results.
  - **Per user:** the value for each root, held as a slot in the user's profile (see
    "Profile and answers" below).
  - Example: user A links "Do you require visa sponsorship?" to root 7 and answers "No".
    User B gets the same wording: root 7 is found at once, with no Quora and no Gemma. If B
    already has a value for root 7 it is prefilled; if not, B's field stays blank, B fills
    it, and it is saved as B's own value for root 7. B benefits from the **mapping**, never
    from A's value.
  - Gemma labels each pair once for everyone (saves quota).
  - **Risk:** a wrong link is wrong for everybody. **Agreed 2026-12-07:** it is caught by
    monitoring (4.3), not by votes, and the admin decides.
- **Profile and answers: one store (agreed 2026-12-07).** Every answer, including facts
  such as name and email, lives in the user's profile as the value of one root (a
  **slot**). The profile page shows those slots and the form reads them, so there is one
  copy and nothing to go stale. The extension cache is one copy of this profile plus the
  wording → root mapping. A new wording of "What is your email?" links to the same slot and
  fills the same value.
  - **Account is separate.** Login email, user id and password are **never slots** and no
    form fill can write to them (the login email is unique). The email slot is copied from
    the login email once at sign-up and is independent after that.
  - **Lists (agreed 2026-12-07).** Jobs and schools do not fit one value per slot, so each
    list holds **entries**, and each entry is a small record of fields.
    1. **Two slot kinds.** An **entry slot** names a list, a field and a position (jobs,
       "Company", entry 2). A **derived slot** is a read-only value worked out by a small
       fixed set of rules over a list (latest company, latest title, number of jobs,
       highest degree). Derived values are stored as data. If the user changes a derived
       value on a form it is not saved; the fix is made in the list on the profile page.
    2. **Order and numbering.** Entries are ordered most recent first. The entry number is
       the form's own block number ("Work Experience 2"), read from the form, not assumed.
       Wording match ignores the number: "Company" in block 1 and in block 2 are the same
       root, only the entry differs.
    3. **Fields.** Each list starts with a common set of fields (a job: company, title,
       location, from, to, currently working here, description; a school: school, degree,
       field of study, GPA). The set cannot be fixed beforehand because forms differ. A
       question found **inside a block** that matches no field becomes a new field on that
       entry once the user answers it ("Reason for leaving" on job 2). The same wording
       outside any block stays an ordinary slot. A form field with another name
       ("Employer" for "Company") is matched by the same question matching as any reworded
       question. Dates are stored as month and year, filled into the two boxes separately.
    4. **Values worked out by a model** (for example total years of experience) are left
       out for now (section 7, point 8).
    Checked on a real Workday form (CVS, 2026-12-07, read-only scan, nothing filled): the
    extension's scanner numbered 4 jobs and 2 schools as separate sections with correct
    entry numbers, and its `filled` flag told prefilled fields from empty ones. Still
    untested: other companies' Workday forms, other form systems (each ATS is handled on its
    own, like job monitoring), clicking "Add another", and the case where Workday's resume
    prefill is wrong (one job description took in text from the Projects section). The last
    three belong to the autofill design, not to question matching.
  - **Saving** is one slot at a time, so two devices saving at once do not overwrite each
    other. Detail for build time.
  - **When the user changes a filled value (agreed 2026-12-07):** the new value is saved as
    the user's value for that root, with no question and no "this application only" option.
    Whether the value was filled by the exact wording or through a link, the change is
    **counted** for the link (4.3) and is never used as a label for a model. Side effect,
    accepted: if a link was wrong, the user's value for the other question is overwritten.
    The damage is limited to that user, who reviews every answer before submit, and the
    monitoring in 4.3 catches the link.
- **Extension cache (agreed 2026-12-06).** Embedding, Quora and Gemma stay on the server;
  the cache only skips the round trip for exact-wording hits.
  - **What:** the wording → root mapping and the user's own values. Nothing from other
    users.
  - **Devices:** each user has a **version number on the server**, raised on every change
    (a changed value, an edit on another device). A new or changed device has no cache and
    loads everything. Each device compares versions **once when a form opens** and
    refreshes quietly if stale. No live push between devices. A brand-new wording still
    goes to the server.
  - **Keeping the cache current (agreed 2026-12-07).** Two kinds of data, two versions:

    | In the cache | Who changes it | Version |
    |---|---|---|
    | Wording → root | The system (Quora, the admin, suspension) | One **shared mapping version**, the same for everyone |
    | The user's value for each root | That user, or a merge | The user's own **user version** |

    The mapping is where a stale cache does harm:
    - **Split** (admin says a link is different): the wording gets its own root and starts
      blank. A stale cache still fills the old root's value, a wrong fill.
    - **Suspended link:** the same for the cache; a stale cache keeps filling through a
      link that was shut off.
    - **Merge** (roots joined): a stale cache fills the old root's value or nothing. The
      worst case is a missed fill.

    How the cache learns about changes:
    1. Every mapping change (link made, removed, suspended, restored) bumps the shared
       mapping version and stamps the affected wordings with it (`changed_version`, 11.2;
       agreed 2026-12-10, replaces the change log table).
    2. When a form opens, the extension sends its two versions in **one request**. If both
       match, nothing comes back and it fills from the cache.
    3. If the mapping version is behind, the server sends **only the changes since that
       version**. The extension applies them, including deletions, for the wordings it
       holds and ignores the rest, then fills. If it is very far behind, it reloads
       everything. A wording the device does not hold is an ordinary cache miss later and
       gets the current mapping from the server.
    4. If the user version is behind, the server sends the changed values. A merge that
       leaves a field blank (two different values, section 3) bumps that user's version, so
       the blank reaches their cache.
    5. **Known gap, accepted:** the seconds between "form opened" and "field filled", and a
       form left open while the admin acts. The user reviews every answer, and a
       multi-page application checks again on each page.
    6. **Cache miss, wording already in the DB (agreed 2026-12-07).** The device does not
       hold the wording (another user created it, or it was evicted). The extension asks the
       server by **exact wording**; the server finds the root and returns the mapping plus
       this user's value for that root if they have one. If they have none, the field stays
       blank; the user fills it and it is saved as their own value. The extension appends
       the mapping and value to its cache, so the next time is a hit. It costs one round
       trip. A device cannot hold a stale entry for a wording it has never stored, so the
       version check (steps 1 to 3) only matters for wordings the device already holds;
       changes for wordings it does not hold are ignored and the later miss gets the current
       mapping.
    6a. **One request per page (agreed 2026-12-08).** The request in step 2 also lists
       every wording on the page that is **not in the cache**, so the server handles all
       unknown wordings of the page in one go (embeddings and Quora pairs in batches). The
       server **replies once with all the answers** (no time budget, no "pending" and no
       re-asking). The extension fills only fields that are **still empty** and leaves any
       field the user has already answered; for such a field, a returned value that differs
       does not overwrite it. The user's answer stands and is saved at Submit as the root's
       value (the rule for a late match, above). Known wordings fill from the cache at once
       and never wait for the unknown ones. If the server cannot be reached, nothing from
       the server is filled (as agreed for the cache).
       **What the user sees (agreed 2026-12-08).** Without a signal, the user would see the
       cache fill some fields, take the blanks to mean "the extension does not know these",
       start typing, and distrust values that appear later. So: (a) fields still being
       checked show a visible **"checking"** marker from the moment the page opens; (b) when
       an answer arrives the field is filled and **briefly highlighted**, so a late value
       does not look like it appeared from nowhere; (c) when nothing comes (server
       unreachable, or no answer) the marker changes to a plain **"not filled"** state, so
       the field is not left looking as if it is still working. If the user types into a
       field while it shows "checking", the marker goes away and the late reply never
       overwrites it. The exact look is left to the build.
    7. **Writes go to the DB and the cache together (agreed 2026-12-07).** When the user
       **commits** (final Submit, see "Drafts and commit" above) an answer to a blank
       field, to a field that had no value for the root, or a **changed** filled value,
       the new value is saved in **both** places: the server
       (the user's slot in the profile, which raises the user version) and the device's
       cache. The DB is the source of truth; the cache is never the only copy. The same
       applies to a new wording the user answers. If the server cannot be reached when the
       user answers, the value is not treated as saved; it is retried, and the cache entry
       is not marked up to date until the server has it.
    8. **If the check cannot reach the server:** fill nothing from the cache and leave the
       fields blank. Blank is better than wrong; offline filling is not needed.
  - **Size:** cache all of the user's own wordings and values. A wording with its answer is
    about 200–500 bytes (long consent or essay prompts 1–2 KB), so thousands of questions
    fit well under Chrome's roughly 10 MB extension storage. The cap is a **config value in
    bytes**. When full, the **least recently used** entry is removed to make room; nothing
    is lost, because the server keeps everything.
  - **Which entry is removed when full (agreed 2026-12-06):** each entry stores a last-used
    time, set when it fills a form field (not when merely loaded), held in memory and
    written once on submit. Before adding an entry, check bytes in use against the cap;
    remove from the oldest last-used upward until it fits. Last-used is per device.
- A blank required question is answered by the user; nothing is guessed.

### 4.3 Monitoring bad links (agreed 2026-12-07; replaces the popup)

There is no popup and no vote. Users are not trusted as labelers. The one case no model
check can catch is a **different** pair that Quora and Gemma both call **same** (a false
same). It is caught by watching what users do.

- **What is counted (agreed 2026-12-08).** Counts are kept per **wording** (not per root)
  and per user, and only from **submitted** applications. At the final Submit the extension
  also sends the **value it prefilled** for each question, or "none" (nothing was filled,
  including when the user had already answered before the prefill arrived).

  | What happened on a question | Result |
  |---|---|
  | Prefilled, the user kept it | One **appearance** |
  | Prefilled, the user changed it | One **appearance** and one **change** |
  | Nothing prefilled | Not counted. It is just a new value |

  Both the **wording on the form** and the **wording that wrote the prefilled value** (found
  from the note on the value, 4.2) get the appearance and the change, once each per
  application (once only if they are the same wording). Either could be the wrong link; the
  ratios over many users sort it out. An exact-wording hit counts too.
- **A user disagrees with a wording** when changes ÷ appearances is above a configured
  limit and the user has at least *m* appearances of it.
- **Trigger:** a wording trips when most of the users who have at least *m* appearances
  disagree, and at least *U* users do (*U* starts above 1). *m*, *U* and the limit are
  config values. The wording that started a root has no link to suspend and is never
  suspended.
- **Window and reset (agreed 2026-12-08).** Counts are **all-time**, with no rolling
  window: users are few and each sees a wording only a few times, and a stored link does not
  improve with age. The counts of a wording are **reset to zero when the admin decides** on
  it. Same: the link is restored and must earn a new trip from fresh evidence, so the old
  counts do not re-trip it at once. Different: the wording leaves for its own root and the
  old counts no longer apply.
- **Admin email (agreed 2026-12-08).** It goes out with the nightly email, as one more
  table. For each tripped wording it shows: the suspended wording; the pair Quora
  originally matched (the wording and the root wording it was matched to); the counts
  (users who disagree out of users counted, and the overall changes ÷ appearances); and two
  or three example values users changed (from, to), with how a dropdown choice was picked
  (13.5).
- **Agreed:** the link is **suspended automatically** the moment the trigger fires. While
  suspended it does not fill (the fields stay blank). It stays suspended until the admin
  decides:

  | Admin decides | Result |
  |---|---|
  | Same | The link is restored |
  | Different | The link is removed, the newer wording gets its own root and starts blank for everyone (a one-time cost), and the pair is trained as "not same". Values written through the split-off wording move to its new root and the old root gets its previous value back, or is left blank (4.2) |

- **Accepted limit:** it cannot catch a wrong link where almost every user's answer
  coincides (for example "No" to both questions). Nothing is lost there either: the answer
  was the same anyway.

**Per-application log:** one row per click on Fill, numbers only, never answers, sent only after a real
Submit. The agreed and built version is section 11.8 (it replaces the 2026-12-10 proposal that stood here:
the rows are sent by the extension to the VM, an application never submitted is skipped, "changed" is
recounted until Submit and last count wins, and a Fill click's row can be updated by going back).

Example: "authorized to work in Canada?" wrongly linked to "authorized to work in the US?"
fills Yes. Most users change it to No. The monitor trips, the Canada wording is suspended,
the admin says Different, and Canada gets its own root.

### 4.4 Walkthrough

| # | Application asks | What happens | Saved afterwards |
|---|---|---|---|
| 1 | How many years of Python experience do you have? | Nothing similar stored, Quora skipped, blank. User types 5 | Python-years = 5 |
| 2 | Same question a year later; user changes 5 to 6 | Filled directly | Python-years = 6 |
| 3 | How many years of Ruby experience do you have? | Embedding finds Python-years; Quora rejects; blank. User types 1 | Ruby-years = 1. Gemma labels the pair: not same |
| 4 | Do you have experience in Python? | Embedding finds Python-years and Ruby-years; Quora rejects both; blank. User picks Yes | Python-experience = Yes. Both pairs: not same |
| 5 | Do you have relevant work experience in Python? | Suppose Quora picks #4; Yes is prefilled and kept | New wording joins Python-experience |
| 6 | As #5, but the user picks another option | No question asked | The user's value for Python-experience is the new option; at Submit the change is counted for the form's wording and for the wording that wrote the prefilled value (4.3) |
| 7 | As #6, but most users change the value prefilled through this wording | The monitor trips, the admin is emailed, the wording is suspended | Admin says Different: the wording gets its own root; pair trained as "not same" |

Verdicts in this table are examples of intended behaviour, not test results. Pair labels
come from Gemma (section 5) or from the admin.

### 4.5 Special cases

**Company history questions** ("Have you worked or applied here before?"):

- **Agreed:** not stored per company. One general question, default answer "No"; the user
  changes it when needed. The change is saved as the user's value, with no question.
- **Proposed:** pick "Yes" and highlight it when the company is in the job history or
  among past applications made through the app.

**Values that grow** (years of experience): updated only when the user changes them.

**Proposed:** dropdowns are filled only when exactly one option clearly fits. How the choice
is picked is in section 13.

## 5. Background labelling with Gemma

**Agreed:** every pair (application wording, each of its top *n*) goes to a Gemma model
(31B or 26B) in the background. It replaces any questions to the user.

- **Agreed:** labelling goes through a **queue**, like other jobs in the pipeline. Gemma
  calls often fail ("high demand", timeouts) and a label can arrive late; nothing in the
  fill path waits for it. Closest existing example: `workers/h1b_llm_worker.py` (Redis
  stream, unfinished messages reclaimed, a delivery limit).
- **Agreed:** all of a question's pairs are labelled together, including the pair Quora
  already matched.
- **Agreed (2026-12-07): the pair row exists from the moment it is queued.** After Quora
  has judged the top *n* and the graph is updated, the server writes the *n* pairs to the
  training table with **no label** and puts them on the Gemma queue. Each row also holds
  **Quora's own verdict** on the pair (same or not same, the first score, the swapped
  score if it was run, model version), written once at judging time and never changed (section 7, point 13). From then on the
  queue workers own everything, like the other background workers: they fill in the label
  on the existing row when Gemma answers, and retry or dead-letter on failure (the row
  stays unlabelled). Nothing in the fill path waits for Gemma or reads its result. Training
  uses only labelled rows, and the unlabelled rows show how much is still pending.

**Proposed details**

| Item | Proposal |
|---|---|
| Model | 26B |
| When | Queued as soon as a new wording appears |
| Size | One call per new wording: it and its top *n* |
| Verdicts | Same, opposite or different |
| Failure | Retry later with a growing delay; after a configurable limit, set aside in a dead-letter list that can be re-run. Keep no labels until all *n* are answered |

**Failures and quota (agreed 2026-12-08).**

- **Quota is the worker's job.** It uses the same guards as the other Gemini call sites
  (`can_call`, `within_rpm`, `tpm_wait_seconds`, `increment_usage`, `record_tpm` from
  `db/quota.py`), with its own use-case name. If the daily quota is used up it makes no
  call and uses up no retry; it waits for the next day's reset. If the per-minute or token
  limit is reached it sleeps until there is room.
- **Busy errors** (429, 503, timeouts): a **maximum number of retries** (config) with a
  growing delay. If the response gives a delay (Retry-After header or the retry delay in
  the error body), that delay is waited instead.
- **Unreadable answers** count toward the same limit.
- **After the limit:** the pair goes to the dead-letter list and stays unlabelled. It may
  stay in the training table without a label; training only skips it. Re-running is
  triggered by the admin (for example after a prompt change).
- **All or nothing per wording:** one call labels the new wording and its *n* pairs
  together; if it fails, none get a label.
- **Visibility:** pairs waiting for a label and pairs in the dead-letter list are shown in
  the health check beside the other workers. (Which file builds that report is not yet
  checked.)
- **Known gaps in the existing quota code, a separate fix, not part of this design:** the
  daily count is kept per use case (`db/quota.py:146-167`), so two use cases on one Gemma
  model are each checked against the full daily limit; the per-minute and token counts
  live in memory in each process (`db/quota.py:17-21`), so two worker processes each think
  they have the whole limit. No call site handles a 429 or a server-supplied delay today.
  Until the shared accounting is fixed, handling a 429 well is the backstop.

### 5.0 When Quora and Gemma disagree with the truth

N = new wording, S = stored one. Quora acts first (while filling), Gemma later.

| # | Truth | Quora | Gemma | Result |
|---|---|---|---|---|
| 1 | Same | Picks S | Same | Prefilled, kept, linked; Gemma's "same" trains Quora |
| 2 | Same | Picks S | Different (wrong) | Mismatch: not trained until the admin reviews; the admin says Same |
| 3 | Same | Rejects (wrong) | Same | Blank once. Mismatch: the admin reviews, says Same, the roots are joined (merge rule in section 3) and the pair is trained |
| 4 | Same | Rejects (wrong) | Different (wrong) | Separate roots; trained "not same". Costs a blank, never a wrong fill |
| 5 | Different | Rejects | Different | Blank; Quora learns "not same" |
| 6 | Different | Rejects | Same (wrong) | Mismatch: the admin reviews and answers Different before anything is trained |
| 7 | Different | Picks S (wrong) | Different | Wrong prefill and link. Mismatch: the admin reviews and removes the link; monitoring (4.3) also catches it if users change the value |
| 8 | Different | Picks S (wrong) | Same (wrong) | Wrong prefill; only monitoring (4.3) catches it. The one dangerous case |

### 5.1 Mismatches are reviewed before training (agreed 2026-12-09)

This replaces the 2026-12-07 rule that Gemma's labels train Quora directly.

- **Two records for every pair**, kept on the pair row (section 5):
  - **Quora's side:** its verdict, its first score, its swapped score if it was run, and the model version, written
    when it judged the pair and never changed.
  - **Gemma's side:** its label, added later.
- **Mismatch:** one says "same" and the other does not. Gemma "different" and "opposite"
  both count as not same. The two are compared before each training run.
- **A mismatched pair is not trained until the admin has reviewed it.** The admin's label
  is final and is the one trained. Pairs where the two agree train as before.
- **Example:** "Do you need visa sponsorship?" and "Are you authorized to work in the US?".
  Quora says different, Gemma says same. The admin sees it, answers Different, and Quora
  learns Different. Gemma's mistake never reaches Quora.
- Admin says **Same:** the roots are joined and the links are created (merge rule in
  section 3). Admin says **Different:** a link between them is removed, if there is one.
- The **graph is Quora's side** (roots and links made by Quora's live decisions). The
  **training table** holds both sides and, after review, the admin's label.
- The graph is sparse (only Quora's direct decisions are stored) but a root **behaves as
  dense**: every wording in it gets the same answer. If A–C and B–C are linked, A and B
  also share an answer although Quora never compared them. The check therefore treats every
  wording in a root as "same" as every other (see "How the check runs" in 6).

### 5.2 Gemma examples (proposed 2026-12-07, not separately confirmed)

Pairs the admin decided are saved in a **permanent examples table** (not the training
table, whose cleanup would delete them). When Gemma labels a new wording, a few of the most
similar admin-decided pairs are put in its prompt as examples. The count is a config value.
Only question text is sent, never answers.

Limits recorded in `db/connection.py` for each Gemma model: 30 calls a minute, 14,400 a
day, 16,000 tokens a minute. Other pipeline jobs may share them.

## 6. Training Quora and the admin

**Agreed**

- Quora learns from the labelled pairs of real applications, both "same" and "not same",
  so it does not lean one way.
- Only unique questions; no repeated copies.
- No large upfront training on all stored questions.

| Item | Status | Rule |
|---|---|---|
| When | Proposed | Nightly, not after each question |
| Trigger | Agreed | Nightly, when there is at least one new pair. No minimum; it is an evolving process |
| Data | Agreed | The pairs no live model has learned yet (training table), leaving out mismatched pairs the admin has not reviewed (5.1, 2026-12-09), both orders, at their natural ratio. No balancing and no weights: leaning toward "not same" gives blanks, not wrong fills. Revisit (as a measured experiment) only if same-root misses stay high |
| "Opposite" | Proposed | Trained as "not same" (Quora only says same or not same) |
| Start | Agreed 2026-12-06, changed 2026-12-18 | The **candidate** if there is one, else the **live model** (the last one that passed the check), never the original download. See "Live, previous and candidate" below |
| Going live | Agreed | The candidate is judged against the **live model**, not against perfection (below) |

**Live, previous and candidate (agreed 2026-12-18).** A rolled-back training must not throw
the work away, so there are up to three model folders (`model_store.py`, built):

| Folder | What it is |
|---|---|
| `model` | **Live**: what `server.py` uses. Replaced only when a candidate passes the check |
| `model.previous` | The live model before it, to go back to |
| `model.candidate` | **One slot.** Each `night.py` run trains the candidate (starting from it if it exists, else from live) and saves the result there, pass or fail, replacing what was in the slot. When it passes it moves into `model` (the old live becomes `previous`) and the slot is empty |

- **What the `learned` column of a training pair says:** empty = no model has learned it;
  `candidate` = the candidate has it; `trained <date time>` = the live model with that stamp
  (also written in `stamp.txt` inside the model folder) went live with it. A pair is trained
  only while it is empty, so nothing is trained twice.
- **Fixing a wrong answer** goes through review, never by deleting the model: the pair goes
  back to "not learned" with its answer cleared, the admin answers again ("same" joins, "different"
  removes the link) and the model trains on the new answer on top of what it has. The check
  shows whether it worked; a pair outside the check set is not seen (accepted). A "different"
  for two questions that share a root only through other questions removes nothing: it is
  warned about and the admin separates them by hand (the middle question is probably the
  wrong one).
- **Starting again** (`reset_training.py`, the answers are never touched): `candidate` deletes the
  candidate and its pairs are learned again; `previous` makes the previous model live and
  the pairs only the live model had are learned again (refused if the live model has no stamp,
  that is, it was trained before stamps); `all` deletes every model and every pair is learned
  again from the downloaded model. If a model folder is deleted by hand, the next run clears
  the stamps that no longer match (`model_store.heal`).

**The check (agreed 2026-12-06, simplified 2026-12-07).** The stored graph is the test.
For each stored wording, run the new Quora against:

- the **farthest pair inside its own root** (the two wordings with the lowest embedding
  similarity, linked directly or not): Quora must still say "same" (suspended links are left
  out);
- the closest wordings **from other roots**: embedding ranks them after leaving out the
  wording's own root, and the closest *k* (configurable) must be rejected. This finds the
  hard look-alikes (for example years of Python against experience in Python) without a
  hardcoded list, even when one root has many linked wordings.

The graph already reflects every admin decision ("same" joined the roots, "different"
removed the link), so no separate admin label is used in the check. A "different" pair
that falls outside the closest *k* other-root wordings is simply not tested (accepted).

**Three numbers, old model against new (agreed 2026-12-09).** Wrong fills and misses
show what already broke; the score change shows what is about to break.

| Number | What it is |
|---|---|
| Wrong fills (false positives) | A pair that should be different, called "same" |
| Misses (false negatives) | A pair that should be same, called "different" |
| Mean score change | New score minus old score, averaged over the check pairs. Shown separately for "different" pairs and "same" pairs |

A rise on "different" pairs means Quora is getting **loose** (it says "same" more easily).
A rise on "same" pairs is good, which is why the two are not mixed. Example: three
"different" pairs move 0.10 to 0.30, 0.30 to 0.45 and 0.40 to 0.55. The mean rise is about
0.17 and the third pair is now a wrong fill. The second is not wrong yet but is close to
0.5, which wrong fills alone would not show.

Measured before this rule (laptop, 2026-12-09, `quora_difftest.py`): teaching one "same"
pair alone moved scores by +0.161 on average and made 5 wrong fills; teaching it together
with one "different" pair moved them by +0.068 and made 0.

**How the check runs (agreed 2026-12-08).**
- **No stored test set.** The pairs are built from the graph each night. The old (live)
  and the new model run on exactly the same pairs the same night, so the comparison is
  fair.
- **Test both hard ends (agreed 2026-12-08).** "Same" is tested on the **farthest pair
  inside each root**: any two wordings of the root with the lowest embedding similarity,
  even if no link joins them directly, because the system already gives them one answer
  (5.1). "Different" is tested on the **nearest wordings from other roots**. This only
  changes which pairs are picked; nothing else is new. A same-root pair that Quora calls
  "different" goes in the **same Check result table** as any other miss. It means either a
  link on the way is wrong or the model is weak, and the admin decides (the Gemma context
  column below helps).
  - Admin says **same**: the graph is not touched. No link is created for the pair (the
    root already treats it as same).
  - Admin says **different**: the only case where the graph changes. A link is removed.
    The Check result table has a **Graph relation** column with three values: "same root,
    direct link", "same root, no direct link (joined through other wordings)", and
    "different roots". It is in the same nightly email as every other miss and the rollback
    decision, not a separate email, so the admin double-checks before answering. If the
    admin still says different, the admin goes through that root by hand and decides
    which link to remove. There is no automatic rule (point 15).
  - **Training:** every missed pair is trained with the admin's label, whatever the admin
    decides, the same as the other misses.
  - **Not tested (agreed 2026-12-08):** the highest-similarity pairs inside a root (the
    easiest "same") and random middle pairs. Only the two hard ends are tested. A pair that
    Quora forgets is expected to surface through the misses the admin reviews, and once a
    pair has failed it is tested every night.
- **How many pairs.** A config value. While the graph is small, every pair is tested.
  Beyond the cap, a sample with a **fixed seed for the night** is used. It always
  includes every pair that a past check got wrong, so a regression shows up. Time on the
  server: Quora took about 0.14 s per pair (measured 2026-12-08, point 12; on the laptop
  about 0.65 s per 5 pairs), so the time of a full night's check can be worked out from
  the pair count. Training time is still not measured.
- **Two tables.**

  | Table | One row per | Holds |
  |---|---|---|
  | **Check run** | Night | Old and new model version, pairs tested, false-same and miss counts for each model, the mean score change on "same" and on "different" pairs, the decision (went live or rolled back) and the reason. Kept permanently |
  | **Check result** | Pair per run | The pair, the **graph relation** (same root with a direct link, same root with no direct link, or different roots), the old model's verdict, the new model's verdict, and **Gemma's label if the pair has one**. Cleaned after a configurable time |

- **In the check results, Gemma's label is context only.** It helps the admin read a failure and never enters the
  rollback rule, the graph or training:

  | What the row shows | Likely meaning |
  |---|---|
  | Only the new model fails, Gemma agrees with the new model | A graph and Gemma disagreement; the graph pair may be wrong |
  | Only the new model fails, Gemma agrees with the graph | A real regression: the new model broke something it knew |
  | Both models fail the same way, Gemma agrees with them | The graph pair may be wrong; review it |
  | Both fail, Gemma agrees with the graph | An old Quora misclassification the model never learned |
  | Fails and no Gemma label | Plain Quora error, no outside context |

- This is a regression check on pairs the graph holds, not a measure on new questions;
  Quora's own decision trail (section 7, point 13) is separate.

**Going live: worse versus slowly improving (agreed 2026-12-07).** The new model is rolled
back **only if it is worse than the live one**:

1. it says "same" for **any pair the graph has in two different roots** (a false same), and/or
2. it calls **more** same-root pairs "different" than the live model (more misses).

Otherwise it goes live. A model that still misses something but no more than before is
kept: that is progress. Rolling back loses no progress, because the progress is in the
training table: a rolled-back night's pairs stay unlearned and train again, with the pairs
added since. The next night starts from the live model again.

**The admin email (agreed 2026-12-07, extended 2026-12-09).** **Every night** the admin
receives **all Quora and Gemma mismatches waiting for review** (before training, 5.1) and
**all pairs where the new model and the graph disagree** (after training, whether or not the
model was rolled back). The admin decides each pair:

| Admin decides | Result |
|---|---|
| Same | The roots are joined and the links are created (merge rule in section 3); the label goes into the training table; the check then sees the joined roots in the graph |
| Different | The link is removed (the newer wording gets its own root and starts blank for everyone, a one-time cost); the label goes into the training table and the examples table (5.2) |

Pairs the new model gets wrong in the check are also put back in the training table (or
their learned flag is reset), whether or not the model is rolled back.

**Pairs not yet in the training table:** no worry. If Quora wrongly says "different", the
cost is one extra blank, and a same-pair held in two roots is settled when the admin sees
it. A false same on a pair nobody has labelled is the one dangerous case, caught by
monitoring (4.3).

**The training table (agreed 2026-12-06, extended 2026-12-09).** One row per pair: the two
wording ids, Quora's verdict and scores, Gemma's label, the admin's label if reviewed, and a
**learned** flag.

**One table, not two (agreed 2026-12-09):** Quora's decisions and Gemma's labels share it.
Columns: section 11.1.

- A pair already in the table is not sent to Gemma again: this saves quota. Gemma is
  deterministic, so asking again would return the same label. No expiry column; old rows
  are deleted by the same cleanup the other tables use, and that cleanup **skips rows whose
  learned flag is not set**, so a rolled-back night's pairs are never deleted before they
  train. A pair asked about again after its row was deleted is labelled and trained again,
  which also replays old pairs now and then.
- **Learned** is set only when a model that went live was trained on the pair.
- Admin-decided pairs also live in the examples table, which is never cleaned (5.2).

Limits: Quora was trained on these pairs, so the check only catches it breaking something
it knew, not wrong matches on pairs it has never seen. Two roots that really are the same
(case #4 in 5.0) stay apart until the admin sees the pair. This is an accepted cost (two
separate values, one extra blank). A pair with no verdict yet (Gemma late) has no training
label; it is temporary, and the queue labels it.

**Saved models (agreed 2026-12-06):** the live model and the one before it. Older ones are
not needed, because each night starts from the live model.

Risk of starting from the live model: it can slowly forget older pairs. The check protects
the farthest same-root pairs and the nearest other-root wordings, and a pair it catches is added
back to the training table.

## 7. Open points

Still open: none of these is agreed.

1. ~~User error or gaming~~ **Superseded 2026-12-07.** User clicks are no longer labels;
   monitoring (4.3) and the admin replace them. Answered in 4.3: one user cannot trip a
   wording alone (it needs at least *U* users and most of them disagreeing; *m*, *U* and
   the limit are config values).
2. Gemma on question pairs (section 8): a few doubtful "same" verdicts. 31B has not been
   tested on pairs. Countries are **not** blanked (agreed 2026-12-08, section 3), so "in the
   US" against "in the country of the job" may stay a miss (a blank, not a wrong fill)
   until the job's country is read per ATS (separate research).
   - **Gemma's doubtful "same" verdicts, tested on Quora (2026-12-08, laptop, untrained
     `m_quora`, both orders at 0.5):** privacy consent against another company's privacy
     policy 0.002 / 0.002; 3-day hybrid against an office-address question 0.030 / 0.309
     (question q45 against its second saved candidate, the exact pair from the saved Gemma
     26B result); "with or without
     accommodation" against "with accommodation" 0.447 / 0.272. Quora rejects all three, so
     none would become a link, and each is a Gemma-"same" against Quora-"different"
     disagreement that reaches the admin in the nightly email.
   - **Agreed:** a wrong "same" that both Gemma and Quora accept is not caught by the
     check or the disagreement review. The only protection is the user monitoring (4.3),
     which is the best that can be done. This is accepted.
3. Training time, memory and speed on the server are not measured. **Findings 2026-12-08:**
   - **The two models tested on the laptop** (folder `Temp\st`): the embedding model
     `m_emb` (ModernBERT, 22 layers, 768-number lists, 284 MB on disk in half precision) and
     the Quora model `m_quora` (RoBERTa, 12 layers, 768 wide, 476 MB on disk; the trained
     copy `m_quora_user` is the same size). The exact model names are **not confirmed**
     (the config files hold none); the shapes match `Alibaba-NLP/gte-modernbert-base` and
     `cross-encoder/quora-roberta-base`, which earlier test scripts listed. Check where they
     were downloaded from.
   - **Memory, measured on the server 2026-12-08** (agreed to record): both models loaded
     in one process (full precision, float32) take about 1.1 GB after loading (about 434 MB
     of that is Python and PyTorch before any model) and about 1.75 GB at the peak while
     working. This is above the earlier estimate of 1.0–1.1 GB. Training needs more and is
     still unmeasured.
   - **The server today (measured 2026-12-08):** 10.9 GB total, about 6 GB available, 4 GB
     swap. The four worker processes use 550–676 MB each, the dashboard 293 MB, the
     scheduler 205 MB. The server already ran out of memory once: on 5 Aug 2026 the system
     killed `llama-server` at about 7.1 GB. Whether `llama-server` runs today is unchecked.
   - **Rule:** both models are loaded **once, in one separate service**; the scan and
     detail workers only call it. If every worker loaded its own copy, the memory would
     multiply and could repeat the August kill.
   - **Where the top-n search runs (4.2) depends on this:** pgvector is **not installed**
     on the server's Postgres (13.23) and `pipeline_user` is not a superuser, so it would
     need a package install on the VM and a superuser's `CREATE EXTENSION vector;`. The
     alternative is to keep the embeddings in the model service's memory (about 150 MB for
     50,000 wordings of 768 numbers; measured 146 MB). **Measured speed:** the in-memory
     top-n search over 50,000 wordings takes under 0.04 s even for 20 new wordings, so
     speed is not a reason to install pgvector. **Decided 2026-12-09: pgvector**
     (4.2), because memory is limited.
   - **Where the models run is open (2026-12-08):** on this server, or on a separate
     server that runs only a stateless model service (it receives texts and returns
     embedding lists and Quora scores; the database and the top-n search stay on the main
     server). Reasons for a separate server: the model service cannot take the workers or
     Postgres down with it (as in August), and training and Quora get their own cores.
     Costs: a second machine to run and monitor, a network hop, access limited to the
     main server, and unmatched questions stay blank while it is down. Not checked: Oracle's
     terms for a second free account and the account's limits. The same benchmark can be
     run on that server before deciding.
4. Where the profile and wordings are stored. **Partly settled (2026-12-06):** wordings,
   roots, links and training rows are relational in Postgres (4.2). The **profile**
   (nested, variable: jobs, schools, addresses) is one **JSON column (JSONB) per user in
   Postgres**, not a separate document database: one system to run. Since 2026-12-07 the
   profile also holds every answer as a slot (see "Profile and answers" in 4.2). Not yet
   checked: how the extension reads the profile today, and what this Postgres version
   supports.
5. **Settled 2026-12-08.** A question with no similar stored wording but the same answer
   as a profile fact (for example "Given name as shown on your passport"): the profile
   roots (first name, last name, email, phone, LinkedIn, GitHub, portfolio and similar) are
   **seeded** with a few wordings each (data, not new logic), so the top 5 has more chances
   to find them. If no wording matches anyway, the wording gets its own blank root, the user
   types the answer, and the roots may be linked later by Quora or the admin. Accepted
   cost: one extra typing, and two copies of the fact until they are linked. Not used: the
   page's own hint (`autocomplete`, input type) as a second signal; it conflicts with "the
   graph holds Quora's decisions only" and can be reconsidered later.
6. **Gemma failures, settled 2026-12-08** (section 5, "Failures and quota"): quota is
   handled by the worker with the existing guards, busy errors get a maximum number of
   retries with a growing delay (a server-supplied delay is respected), then a dead-letter
   list. Open: how the shared daily and per-minute counts get fixed across use cases and
   processes (separate fix), and which file builds the health check report.
7. ~~"No link when the user's two answers differ"~~ **No longer applies (2026-12-07):**
   links mean the question's meaning, and values are per user.
8. **Values worked out by a model (2026-12-07), not agreed, parked.** For example total
   years of experience. Idea: when the profile is saved, a background job on the server
   computes the value and stores it as **pending**. A pending value is never filled (the
   field stays blank) until the user confirms or corrects it on the profile page, after
   which it is an ordinary slot. Nothing runs at fill time, so the fill path stays fast.
   Not tested: Gemma has only been tested on matching questions, not on working out values
   such as years across gaps and overlaps.
9. **Settled 2026-12-07:** a Gemma "same" for two different roots is trained and lets the
   model fail the check on purpose, so the disagreement is visible to the admin (5.1).
   Remaining risk: while pairs wait for the admin, no new model goes live. How long
   that can last, and whether a reminder is needed, is unmeasured (see point 11).
10. Proposed, not separately confirmed: the examples table for Gemma (5.2). Saving a
    wording at first sight and the shared mapping version are now agreed (4.2).
12. **Slow server, details open.** Agreed (4.2): the wording is saved at first sight, a
    late match is applied and the user's newer answer wins, values remember their source
    and are restored on a split, and pairs are stored unlabelled at queue time (5). One
    request per page with one reply is agreed (4.2, 6a). Draft
    persistence, the 24-hour discard and "a draft never prefills another question" are
    agreed. Submit detection per ATS belongs to the general autofill design, not here.
    Answers become saved values only at the final Submit (agreed, 4.2).
    **Server response time, measured 2026-12-08** (agreed to record). Setup: the Oracle
    server, 2 cores (aarch64), both models in one process, run with lowest priority
    (`nice -n 19`) while the scans were running, two runs with the same result; 5
    candidates, both orders, so 10 Quora comparisons per new wording; 50,000 simulated
    stored wordings. Script: `server_bench.py` (scratchpad). The live rule now runs the second
    order only when the first score passes (4.2), so these Quora times are an upper bound.

    | New wordings on the page | Embedding | Top-n search | Quora | Whole page |
    |---|---|---|---|---|
    | 1 | about 0.12 s | under 0.01 s | about 1.4 s | about 1.6 s |
    | 5 | about 0.55 s | about 0.02 s | about 6.8 s | about 6.9 s |
    | 20 | about 3 s (worst 9 s) | about 0.04 s | about 27.6 s | about 41 s |

    Reading: Quora is the slow part, about 0.14 s per comparison, close to the laptop
    figure. Wordings already stored match exactly and cost none of this, so only new
    wordings wait. A page of 1 to 5 new wordings is acceptable; **20 new wordings (about
    41 s) is too slow** for the fill path. A "new wording" is a question text not stored
    yet (no exact match); it may still mean the same as a stored one, which Quora decides.
    The test made every wording new, so these are worst-case pages; how many new wordings
    an average page has is unknown until real use. Model loading took about 1 s with the
    files cached (about 4 s on the first start).

    **The same test on a 4-core laptop (2026-12-09, agreed to record; run once, with other
    programs open, so rough):**

    | New wordings | Server, 2 cores | Laptop, 4 cores |
    |---|---|---|
    | 1 | about 1.6 s | about 1.2 s |
    | 5 | about 6.9 s | about 4.6 s |
    | 20 | about 41 s | about 28 s |

    Quora per new wording: about 1.4 s on the server, about 0.94 s on the laptop.
    **Finding: twice the cores gave only about 1.5 times the speed**, so a bigger machine
    alone will not fix a page of 20 new wordings (still about 28 s on 4 cores). The earlier
    expectation that Quora scales about with cores is **withdrawn**. The cause is not
    known (small batches, slower cores, or other programs running). Running the second order
    only when the first score passes is now the rule (4.2); its time saving is not measured.
    Another idea, not tested or chosen: compare fewer candidates when the embedding score is
    clearly high or low.

    **Where the models run (2026-12-09):** the user will buy a separate server, so Oracle's
    free-account terms no longer matter. Because cores help only a little, the reason for a
    separate server is memory and CPU isolation more than speed; its size is chosen by
    running the same benchmark on it. The free split (two machines of 1 core and 6 GB each)
    fits the free allowance by arithmetic (not checked on the account's limits page), but
    it would shrink the main server to 6 GB and 1 core, which is risky, and the model server
    would be about twice as slow on 1 core. Not chosen; the paid server is the working plan.

    **Server disk and database facts (2026-12-09):** root disk 30 GB (the rest of the boot
    volume is used by `/var/oled`, 15 GB, almost empty); after removing a stale packet
    capture and the unused Qwen3-8B model file, 9.0 GB was free. The database
    `recruiter_pipeline` is 613 MB and uses only the built-in `plpgsql` extension. pgvector
    packages in Oracle's repository exist only for Postgres 16 and 18, not for the 13.23 on
    the server; using pgvector means building it from source for 13, or upgrading Postgres
    (a separate project, looks easy at this size, needs a backup and a test restore).
    pgvector was chosen on 2026-12-09 (4.2). **Open:** build it for 13, or upgrade Postgres.
13. **Quora's decisions on real pairs, settled 2026-12-08 (replaces "testing on unseen
    data").** The nightly check only tests pairs the graph holds, many of which Quora was
    trained on, so it cannot measure how Quora does on new questions. Rejected after
    discussion: a gold set (hand-made sentences are simpler than real application
    questions), "test before train" (Gemma's labels train Quora, so any pair becomes seen
    data), and judging Quora's live decisions against Gemma's labels (Gemma is only the
    trainer, not a judge, and it would add review work for the admin). **Agreed:** only a
    **trail of Quora's own decisions** is kept: when Quora judges a pair, its verdict
    (same or not same), its first score, its swapped score if it was run, and the model version are written once on
    the pair row (section 5) and never changed, even after the model trains on the pair.
    It carries no label. It is a log, so for any link we can see which model made it and
    how confident it was, and for any rejection we can see what Quora said, which the
    graph alone cannot show. Accepted trade-off: no accuracy figure for Quora on real
    pairs, because no one labels every pair every day. The disagreement email between the
    new model and the graph (section 6) stays as the one check.
    **Changed 2026-12-09:** Quora's verdict is now also compared with Gemma's label, and
    mismatches go to the admin before training (5.1). The extra review work is accepted.
14. **User-behaviour monitoring design, settled 2026-12-08 (4.3).** What counts as an
    appearance and a change, the per-user ratio with *m*, *U* and the limit, the trip and
    suspension rule, the all-time window with reset on the admin's decision, and the admin
    email content are all written in 4.3. Left as config values to tune on real data: *m*,
    *U* and the limit. A user who changes values for their own reasons cannot trip a
    wording alone (the *U* and majority rules). Accepted limit: answers that coincide
    (dropdowns, Yes/No) cannot be caught, and essay-like questions may trip falsely (cost:
    one blank prefill and an email). Server time for a page of about 20 new questions is
    still not measured.
15. **Which link to remove, settled 2026-12-08.** When the admin says a same-root pair is
    different and the two wordings are not directly linked (A–C–B), the email flags that
    there is no direct link (in the Graph relation column), and the admin picks the link to remove by going through the
    root by hand. No "newer wording leaves" rule. Still open: how the admin sees the root
    (all wordings and links) to do this.
11. Admin workload: the nightly email lists every disagreeing pair. How many per night, and
    whether a limit or grouping is needed, is unmeasured.

### Open from the 2026-12-09 review rule

- **Open:** if the mean score on "different" pairs rises but there are no new wrong fills,
  is the new model thrown away or only shown to the admin? Suggested: show the admin. No
  limit is set.
- **Proposed:** the admin also reviews every Gemma "same", even when Quora agrees. If both
  are wrong together there is no mismatch, and a wrong "same" is what loosens Quora.
- **Open:** the check uses pairs from the graph, some of which Quora trained on. A fixed
  set of test questions that is never trained would show looseness on unseen questions.
  A hand-made set was rejected on 2026-12-08 (point 13).

## 8. Test results so far

Small tests on the laptop. "Saved" = 107 practice questions with draft labels the owner
has not reviewed. "Asked" = 80 new questions labelled by the owner, 38 answerable.

| Test | Result |
|---|---|
| Embedding alone, cut-off chosen after seeing results | 19 of 38, 0 wrong |
| ColBERT alone, same way | 2 of 38 |
| Top 5, then ColBERT, same way | 28 of 38, cut-off is fragile |
| Top 5, then Quora, both orders at 0.5 | 19 of 38, 0 wrong |
| Quora after training on 2 pairs | 19 of 38, 0 wrong; the trained pair was fixed |
| Gemma 26B, question against 10 statements (not pairs) | 94 of 107 answered: 38 found, 2 missed, 0 wrong |
| Gemma 31B, same test | Stopped early: "high demand" errors |

**Gemma 26B on question pairs** (one call per question with its top 5; two passes):

- 58 of 81 calls answered; 63 of 121 attempts failed ("high demand", timeouts). Median
  answered call 26 s, slowest 89 s.
- 17 hand-written pairs with clear answers (worked / applied / interviewed, opposite
  wording, other country or skill): all 17 correct.
- 265 real pairs: 39 judged "same". Three of those are doubtful on reading: a 3-day hybrid
  question matched to one naming a specific office address; a privacy consent matched to
  one naming another company; "with or without accommodation" matched to "with
  accommodation".
- 56 pairs expected "same" by the draft labels were judged "different". On reading, 27 are
  clearly different (current / ever, contract / employed, full-time / any, other hybrid
  days or place). The other 29 are arguable or real misses, often "in the US" against a
  question with no country.
- This is the owner's unreviewed draft labels plus a reading by the assistant, not a
  measured accuracy.

- Of the 19 missed by Quora, 16 had the right wording in the top 5, so the judge was the
  weak step. Some of those rejections were reasonable.
- Quora takes about 0.65 s per question for 5 pairs on the laptop (4 cores).
- Gemma 26B median call: 12 s.
- One match to a saved question with no recorded meaning was not counted either way.
- Quora still accepted "require" against "need visa" poorly after training.

**Why both orders, the 2 training pairs, and the 19 misses (laptop, 2026-12-09; scripts
`quora_train.py`, `quora_missed2.py`; output `quora_train.txt`, `quora_missed2_out.txt`)**

- **Why both orders.** Quora scores a pair differently depending on which wording comes
  first. "How many years of Python experience do you have?" against "Do you have Python
  experience?" scored 0.42 one way and 0.81 the other (one order alone would say "same",
  wrong: years against yes/no). Also "years of Ruby" against "Do you have Ruby experience?"
  0.23 / 0.65, and "worked here before" against "applied here before" 0.47 / 0.19. So
  "same" needs both orders at 0.5 or more.
- **The 2 training pairs (4 steps, both orders, on a copy `m_quora_user`).**
  1. Not same: "How many years of Python experience do you have?" and "Do you have Python
     experience?" (0.42 / 0.81 before, 0.03 / 0.05 after; fixed).
  2. Same: the same Python question and "How many years of experience do you have with
     Python?" (0.94 / 0.92 before, 0.95 / 0.92 after; stayed correct).
  After training, 11 of the 12 check pairs were right. The one wrong: "Do you require sponsorship?" and "Will you need visa sponsorship?"
  (same meaning) scored 0.34 / 0.45 before and 0.28 / 0.39 after, so a blank, not a
  wrong fill.
- **Training moved the real-question scores by only 0.01 to 0.09; none of the 19 misses was
  fixed.** 16 had the right wording in the top 5 and Quora scored it under 0.5; 3 (Q7, Q26,
  Q49) did not. Q26 scored 0.83 / 0.82 on a non-compete wording, but the test file records
  no meaning for that saved wording (likely reading, not confirmed), so it counted as a miss.
- **The 19 (both-order scores, untrained then trained).** Employment history: Q3 0.45/0.33
  then 0.39/0.26; Q8 0.00/0.03; Q18 0.02/0.00; Q52 0.41/0.44 then 0.38/0.36; Q57 0.00/0.00.
  Sponsorship: Q32 0.22/0.13; Q43 0.01/0.01; Q56 0.74/0.48 then 0.69/0.40 (the closest to
  the line); Q59 0.34/0.22; Q70 0.43/0.20. Work authorization: Q37 0.18/0.22 (a heading, not
  a question); Q62 0.35/0.09. Office: Q45 0.12/0.07; Q72 0.15/0.24 (both add a number of
  days); Q66 0.00/0.00; Q71 0.07/0.00. Not in top 5: Q7 0.08/0.34; Q26 0.83/0.82; Q49
  0.07/0.13. The misses are the same meaning in longer or more legal wording.

## 9. Not used, and why

| Option | Why not |
|---|---|
| Gemma while filling | Too slow |
| Topic classifier | Confident when wrong; needs listed topics |
| NLI model | Missed too much on real questions (for dropdown choices see section 13) |
| ColBERT | Word scores too close together to separate "worked" from "applied" |
| Fine-tuning the embedding model | Declined |
| Asking the user to label pairs (popup) or voting | Too much effort for the user, and user clicks are not trusted as labels (2026-12-07) |

## 10. Next steps

1. Agree the proposed points.
2. Only then plan the build: section 14.8 has the proposed order.

## 11. Table schemas

The one place for every table's columns. Tables are reviewed one at a time; columns are final
only when marked **agreed**.

| # | Table | One row is | Status |
|---|---|---|---|
| 1 | Training | A pair of questions | **Agreed 2026-12-09** (11.1) |
| 2 | Wording | A question text | **Agreed 2026-12-09** (11.2) |
| 3 | Link | Two questions judged the same | **Agreed 2026-12-09** (11.3) |
| 4 | User answers (profile) | A user | **Agreed 2026-12-09** (11.4) |
| 5 | Check run | A night | **Agreed 2026-12-10** (11.5) |
| 6 | Check result | A pair in one night's check | **Agreed 2026-12-10** (11.6) |
| 7 | Wording monitor | A user and a question | **Built 2026-12-16** (11.7), two parts wait for 11.4 |
| 8 | Application log | A click on Fill | **Built 2026-12-16** (11.8) |

The separate change log table is **dropped** (2026-12-10); `changed_version` in 11.2 replaces it.

Proposed only, not counted: the Gemma examples table (5.2).

### 11.1 Training (agreed)

Quora's decisions and Gemma's labels share this table, because every pair Quora judges also
goes to Gemma.

| Column | Holds | Written by |
|---|---|---|
| `new_wording_id` | The question just seen (a `wording_id`, 11.2) | Live fill |
| `saved_wording_id` | The stored question it was compared with (a `wording_id`) | Live fill |
| `quora_verdict` | Same or not same | Live fill |
| `score_new_first` | Score with the new wording first | Live fill |
| `score_saved_first` | Score with the saved wording first; empty when the first score is below 0.5 | Live fill |
| `quora_model` | Which Quora version judged | Live fill |
| `gemma_label` | Same, opposite or different; empty until Gemma answers | Gemma worker |
| `admin_label` | Same or different; empty unless reviewed | Admin |
| `learned` | Set once a model that went live was trained on the pair | Training |
| `created_at` | Date, for the cleanup of old rows | Live fill |

Only the live fill writes Quora's columns, and nothing changes them afterwards (point 13).

**Quora's columns may be empty (agreed 2026-12-10).** The nightly check can test a pair that
was never compared during a fill. If the admin labels it, its row here has no `quora_verdict`,
scores or `quora_model`, and they are not filled in later. For such a row the two wording id
columns just hold the pair, in no particular order, and `created_at` is the date it was added.

### 11.2 Wording (agreed)

Shared by all users. It holds no answers.

| Column | Holds |
|---|---|
| `wording_id` | The row's own number, which other tables point to |
| `text` | The question, with the hiring company's name changed to "this company" |
| `embedding` | The numbers used to find similar questions (pgvector) |
| `root_id` | The meaning: questions that mean the same share it; it can change |
| `changed_version` | The shared mapping version at which this question's mapping last changed (agreed 2026-12-10) |

Indexes: `text` (unique), `root_id`, `changed_version`, and `embedding` (HNSW, cosine).

**How `changed_version` works.** The latest shared mapping version is one number kept in the
database. When a stored question's mapping changes (link made, removed, suspended or
restored), the number goes up by 1 and every affected row is stamped with it. A device sends
the number it has; the server returns the rows stamped above it, with the latest number.

- A **new** question does not raise the number: no device holds it yet.
- Raising the number and stamping the rows happen in **one transaction, one change at a
  time**, so a device can never receive a later number while an earlier change is unsaved.
- Only the latest state is kept, not a history of changes (accepted).

### 11.3 Link (agreed)

One row per two questions judged the same: by Quora during a fill, or by the admin answering
"Same". `root_id` only says which questions are in a group; the link says who was joined to
whom, so a wrong match can be taken out. Scores are not repeated here (11.1).

| Column | Holds |
|---|---|
| `new_wording_id` | The question that just came in |
| `saved_wording_id` | The stored question it was matched to |
| `status` | `in use` or `suspended` |

| Status | Meaning | How a row gets there |
|---|---|---|
| `in use` | The link fills answers | The two questions are joined, or the admin answers "Same" for a suspended link |
| `suspended` | The link does not fill; the fields stay blank until the admin decides | Many users changed the filled answer (4.3) |

There is no "removed" status: when the admin answers "Different", the row is **deleted** (the
training table keeps the pair).

Indexes: the two ids together (unique), and `saved_wording_id` (the combined index cannot
find rows by the second id).

### 11.4 User answers, the profile (agreed)

One row per user.

| Column | Holds |
|---|---|
| `user_id` | Whose answers these are |
| `profile` | All of the user's answers, one JSONB value |
| `version` | Goes up by 1 on every change, so a device knows its cached copy is old |

Inside `profile`, an answer is kept under its `root_id`. Illustration (the exact key names are
settled at build time):

```json
{
  "7": { "value": "No", "previous": "Yes", "written_by": 58 },
  "3": { "value": "Man" },
  "jobs": [ { "company": "Acme", "title": "Engineer" } ]
}
```

- `value` answers every question with that `root_id`, however it is worded.
- `previous` and `written_by` (a `wording_id`): if that question is later split out of the
  group, the value moves with it and the old group gets `previous` back (4.2).
- Jobs and schools are lists of entries (4.2).
- Login email and password are never kept here.

Index: `user_id` only (the primary key).

### 11.5 Check run (agreed)

One row per night: the report of testing the newly trained model before it may fill
(section 6). Kept permanently.

| Column | Holds |
|---|---|
| `run_id` | The run's own number |
| `run_date` | When it ran |
| `old_model` | The model in use before the run |
| `new_model` | The model just trained |
| `pairs_tested` | How many pairs were tested |
| `wrong_fills_old`, `wrong_fills_new` | False "same" counts for each model |
| `misses_old`, `misses_new` | False "different" counts for each model |
| `same_score_change` | Mean score change on "same" pairs |
| `different_score_change` | Mean score change on "different" pairs |
| `decision` | `went live` or `rolled back` |
| `reason` | Why |

Index: `run_id` only (the primary key); one row a night stays small.

### 11.6 Check result (agreed)

One row per pair tested in one run. Cleaned after a configurable time.

| Column | Holds |
|---|---|
| `run_id` | The run (11.5) |
| `wording_id_1`, `wording_id_2` | The two questions of the pair (11.2) |
| `graph_relation` | `same root, direct link`, `same root, no direct link` or `different roots` |
| `old_verdict` | What the model in use said |
| `new_verdict` | What the new model said |
| `gemma_label` | Gemma's label, if the pair has one; context only |

The expected answer follows from `graph_relation`: same root should be "same", different roots
"different". The admin's answer is stored in the training table (11.1), not here.

Index: `run_id`, `wording_id_1`, `wording_id_2` together (the primary key).

### 11.7 Wording monitor (agreed; counting, suspension, admin decision and email BUILT 2026-12-16, tested on test DB and practice pages only)

One row per user per question, counting fills and changes (4.3).

How it is built: the extension sends, with each answer at Submit, `filled` (we prefilled it,
not restored from a draft), `from` (what we put there) and `method`. `matching.Matcher.save`
counts a wording once per application (changed if any of its boxes changed) and calls
`monitor.record`, which applies the trip rule (`monitor_settings.py`: `MIN_APPEARANCES`,
`MIN_USERS`, `CHANGE_LIMIT`, `MAJORITY`, `EXAMPLES`, all env). A tripped wording gets
`suspended = TRUE` on `autofill_wording` (carried there because the prototype maps wording to
root directly and keeps no link rows); a suspended wording fills blank and its answers are not
saved to the root. `night.py` emails the table (`monitor_report.py`) and asks Same or
Different (`monitor.decide`, `monitor.train_not_same`). Not built yet, because they need 11.4:
(a) the half that counts the wording that *wrote* the prefilled value (only the form's wording
is counted now), (b) Different restoring the old root's previous value (it only gives the
wording its own blank root). A prefilled box the user empties never reaches Submit, so it is
not counted.

| Column | Holds |
|---|---|
| `user_id` | The user |
| `wording_id` | The question (11.2) |
| `appearances` | Times an answer was prefilled for this user |
| `changes` | Times this user changed it |
| `last_from` | What was prefilled, the last time it was changed |
| `last_to` | What the user put instead |
| `last_method` | How the changed choice was picked: same text, other name, state/country lookup or NLI (13.2); empty for text boxes (added 2026-12-10) |

`last_from` and `last_to` give the two or three example changes in the admin email. When the
admin decides on a question, its rows are deleted, so counting starts from zero.

Indexes: `user_id` with `wording_id` (the primary key), and `wording_id` (to add up all
users for one question).

### 11.8 Application log (Agreed and built 2026-12-16, tested on the test database and practice pages only)

One row per click on Fill, saved only for an application that was submitted: speed, how much
was filled and how often it was changed (4.3). The user, the date and numbers only, never
answers (the answers go to the answer tables through `/save`, not here).

How a row gets here:

1. **Fill click.** The extension keeps the fill in its own storage with a random `fill_id`,
   the click time, the time from the click to done, the total wait for the autofill server
   (the sum of all its calls in that fill), and the counts.
2. **Next, going back, Submit.** The counts of that page's fill are updated: `changed` is the
   number of answers we filled whose box now differs from what we put there, an emptied box
   included. A fill of an application not yet submitted is "open" and is never sent. An open
   fill is deleted after the same 24 hours as a draft.
3. **Submit.** All fills of the application become "ready" and are sent to the VM API in one
   message with the user's sign-in. Each is deleted from the extension once the VM has
   confirmed it. If the VM cannot be reached they stay "ready" and are sent at the next
   Submit or when the browser starts. Filling never waits for the VM.
4. **The VM** saves each row. A `fill_id` it already has is ignored, so a repeated send
   does not count twice. The user comes from the sign-in, never from the message.

| Column | Holds |
|---|---|
| `fill_id` | A random id made by the extension. With `user_id` it is the primary key, so one user's repeated send is ignored |
| `user_id` | The user |
| `created_at` | When Fill was clicked, sent by the extension (`TIMESTAMPTZ NOT NULL`) |
| `fill_ms` | Time from the Fill click to done |
| `server_ms` | The part of `fill_ms` spent waiting for the server, all calls added |
| `total_questions` | Questions on the form |
| `required_questions` | How many of them are required |
| `filled` | Questions filled by us |
| `filled_required` | How many of those are required |
| `changed` | Filled answers the user changed or emptied, counted at Next or Submit (`NOT NULL`) |
| `left_blank` | Questions left for the user |

Index: `user_id` with `created_at`.

**Built:**

- VM: table `autofill_fill_log` (`db/schema_autofill.py`, created by `init_db()` on deploy; primary key
  `(user_id, fill_id)`), `db/autofill_fill_log.py` (SQL only), `autofill_fill_log/service.py` (the rules),
  route `POST /autofill/fills` in `api.py` (needs sign-in; `{"fills": [...]}`; replies `{new, skipped, taken}`: `taken` is how many fills from the start of the list were dealt with (stored, already stored, or skipped as not valid); fills past `AUTOFILL_FILL_LOG_MAX_FILLS` are not taken, and the sender removes only the first `taken` rows of the batch it sent and keeps the rest for the next try).
  A row that cannot be right is skipped, never fatal: a number missing or not whole, an id that is empty or too
  long, a click time older than `AUTOFILL_FILL_LOG_MAX_AGE_DAYS` or in the future, or parts that exceed the
  whole (`filled + left_blank = total_questions`, `filled_required <= filled` and `<= required_questions`,
  `changed <= filled`). Skips are logged as WARNING (so `log_monitor` mails them: it means an extension bug).
  `server_ms` above `fill_ms` is cut to `fill_ms`. Limits are in `config.py` (`AUTOFILL_FILL_LOG_*`).
  A database error returns 500, so the extension keeps the fills and sends them again.
- Extension (all in `chrome-extension/autofill/`): `fill-count.js` (the counting rules, shared by the page and
  the background worker), `fill-log.js` (page: stopwatch at the Fill click, reports what the boxes hold),
  `fill-store.js` (background: open fills, 24 h, recounted at every report), `fill-send.js` (background: the
  outbox of ready fills, sent with the sign-in token; `account.js` is loaded in the background script for this).
  `F.ask` (`base.js`) adds the time of each server call to the running fill's stopwatch (`server_ms`).
  Settings: `AUTOFILL_FILL_LOG_PATH`, `_BATCH`, `_KEEP_MS` in `settings.js`.
- How it counts: `total_questions` = the questions the Fill click handled (not every box on the form);
  a question is "filled" when the fill gave no problem; "required" is read from the box, so a question with
  no box (a resume) counts as not required. `changed` is counted only for boxes the fill filled and that can
  be watched (so not a consent list) and is recounted at each draft, Next and Submit report; a box that is
  not on the page at a report keeps its last count; last count wins (going back and fixing a box back to our
  value un-counts it). Only a real Submit makes fills ready: the panel's "Save my answers (no submit)" button
  does not. Fill failure (`Fill stopped`) writes no log row.
- Sending: a fill is removed from the extension only after the VM answered 200 (or 400, a message that can
  never be accepted). Not signed in, no network, 401 or 5xx: it stays and is tried again each minute (the
  existing retry alarm) and when the browser starts. A ready fill the VM never took for 7 days is dropped.
- Tests: `tests/test_autofill_fill_log.py` (test database); the practice-page checks record what the page
  sent to the log (`fill_log` in `autofill_prototype/checks/expected/*.fill`). The background worker's
  storage and sending (`fill-store.js`, `fill-send.js`) are **not** run by any test; they were not run in a
  browser.

## 12. Pipeline flowcharts

A summary of sections 4 to 6. Where a chart and those sections differ, the sections win. A
"group" is a root (one question meaning). Table numbers are in section 11.

### 12.1 In the browser (extension)

```text
User opens a form
   |
One request to the server: both version numbers
 + the questions on this page that are NOT in the cache
   |
Cache out of date?  --> server sends only the changes --> cache updated
   |
Each question
   |
   +-- in cache --------> FILL from cache (blank if the user has no answer)
   |
   +-- not in cache ----> shows "checking" --> the server (12.2)

Server can't be reached --> fill nothing
```

### 12.2 On the server (question not in the cache)

```text
Question seen before?  (wording table)
   |
   +-- YES --> send its group + the user's answer --> browser fills and caches it
   |
   +-- NO
        |
     Save the new question, in its own new group
        |
     Find the closest 5 groups (best question of each)
        |
        +-- nothing similar --> BLANK  (no pairs)
        |
     For EACH of the 5:
        |
        Quora: new question first --> score 1
             |
             +-- below 0.50 ------> DIFFERENT  (score 2 left empty)
             |
             +-- 0.50 or more
                   |
                Quora: swapped order --> score 2
                   |
                   +-- below 0.50 ----> DIFFERENT
                   +-- 0.50 or more --> SAME
        |
     Write ALL 5 pairs to the TRAINING TABLE  (same AND different)
     with Quora's verdict and scores, no Gemma label yet
        |
     Put one job on the GEMMA QUEUE  (the question + its 5)
        |
     Any "same"?  (more than one: pick the highest lower score)
        |
        +-- YES --> join that group (link table) --> FILL the user's answer, if any
        |
        +-- NO ---> BLANK
```

### 12.3 Submit

```text
While the user types: kept as a DRAFT in the browser only
   |
Final Submit
   |
Answers saved to the server (user answers table) AND the cache
   |
Count "filled" and "changed"  (wording monitor table)
```

### 12.4 Gemma queue (separate worker, the fill never waits for it)

```text
Take one job
   |
Daily or per-minute limit reached? --> wait
   |
Ask Gemma about all the pairs in one call
   |
   +-- answered --> fill gemma_label on those lines
   |
   +-- failed ----> retry later --> still failing: dead-letter list
                                    (lines stay without a label)
```

### 12.5 At night

```text
Not yet learned:  new Gemma lines  +  admin's answers on failed check pairs <--+
   |                                                                          |
Quora and Gemma agree?  (admin already answered: use that answer)             |
   NO --> email admin --> admin decides                                       |
   (not learned until decided)                                                |
   |                                                                          |
Quora learns                                                                  |
   |                                                                          |
Test new Quora against the live one (check run, check result)                 |
   Not worse --> goes live          Worse --> thrown away                     |
   |                                                                          |
Failed pairs in check result --> email admin (Gemma's label shown, if any)    |
   (emailed whether or not the new Quora went live)                           |
   Admin says same      --> join the two questions                            |
   Admin says different --> remove the link                                   |
   Either way           --> pair + admin's answer go to training -------------+
                            (trained the next night)
```

### 12.6 Bad link

```text
Most users who see a question keep changing its filled answer
   |
Link suspended + email to the admin
   |
   +-- "same"      --> link works again
   +-- "different" --> link deleted, question gets its own group
```

Any change of group or suspension raises the **shared mapping version**, which 12.1 uses to
correct the cache.

## 13. Dropdown choices (discussed 2026-12-09 and 2026-12-10)

**Built** is in the local prototype. **Agreed** is decided but not built. **Proposed** is not
decided.

### 13.1 Two separate steps (agreed)

| | Step 1: question | Step 2: choice |
|---|---|---|
| Job | Which saved answer does this question ask for? | Which choice in this list means that answer? |
| Done by | Quora (sections 4 to 6) | **Not Quora**: it only compares questions |

Each step can fail on its own. A blank is acceptable, a wrong choice is not. The same answer is
written in many ways (New Jersey / NJ / (US) New Jersey, Male / Man, Yes / "I require
sponsorship ..."), and each company writes its own list.

### 13.2 How a choice is picked

| Order | Method | Status |
|---|---|---|
| 1 | The same text, or the only choice that starts with it as whole words | Built |
| 2 | A few typed other names (gender, "prefer not to say", degree short names) | Built |
| 3 | States and countries: look up with `geonamescache` and `pycountry`, as the job monitoring pipeline does. Instant, no model | Agreed |
| 4 | Any other list: NLI. Fill only if it is sure of exactly one choice | Agreed |
| 5 | Otherwise leave it blank | Built |

- A required list with only **one** choice is picked, whatever is saved, and that choice is not
  saved as the user's answer (built).
- Long lists with NLI: shortlist a few likely choices with the embedding model first
  (proposed, not tested).
- Replace the company name with "this company" in the choices too, so that two companies'
  sentences become the same line (proposed).

### 13.3 School (agreed)

1. Type the full university name.
2. If it is listed, pick it.
3. If it is not listed, pick Other / Not listed / Unknown.
4. Fill degree and the related fields as usual.

The saved school does not change when "Other" is picked. **Proposed** guards against a wrong
"Other": pick it only after the list has finished loading, and let NLI check the results for
a different spelling first.

### 13.4 When no choice is found

- The field stays blank and counts as a miss.
- **The user's pick does not overwrite the saved answer** (agreed, built). Without this, the
  saved answer flipped between companies: one company's "Work Authorization" sentence was
  replaced by another's. The pick is not saved at all for now. This works on a page where
  Fill was clicked.
- It does **not** count against the wording monitor (agreed): nothing was prefilled (4.3).
- A **new** question that matches no saved root saves the user's pick as the answer (agreed).
  This is mostly consent or acknowledgement questions. State is already in the profile, so a
  forced pick such as "Another State" does not replace it.

### 13.5 Counting and troubleshooting (agreed)

A choice filled by the state or country lookup or by NLI is a prefilled answer, so it
**counts in the wording monitor** like any other (4.3). If the user changes it, either Quora
matched the wrong question or the wrong choice was picked. To tell them apart:

- The extension remembers how each choice was picked (the row of 13.2) and sends it at Submit.
- It is kept in `last_method` (11.7), only with a change.
- The admin email shows it beside the two questions and the example change, for instance
  "picked by NLI".

| Admin answers | What was wrong |
|---|---|
| Different | Quora's match |
| Same | The way the choice was picked |

**No running score of wrong picks for now.** The admin's decision deletes the question's
monitor rows (11.7), and the method goes with them. A score can be added later if the emails
show a method failing often.

### 13.6 Considered and not chosen

| Idea | Why not |
|---|---|
| Quora for choices | Its task is comparing questions |
| Store every spelling as a list of answers on the root | Extra storage, and splitting a root would need the list cleaned. Lowest priority |
| Save the pick for that company only | Not needed for the simple rule in 13.4 |
| A "this choice means this answer" table, checked by Gemma at night, with its own failure counts | Kept simple instead |
| Count "no choice fit" in the monitor | Nothing was filled |

### 13.7 One-off tests (2026-12-10, made-up cases, not real lists)

| Model | Result |
|---|---|
| NLI (the local model), 15 cases | 13 right, 2 left blank, 0 wrong. About 0.1 s per comparison |
| Quora (trained), 12 cases | 6 filled right; 2 ranked first but under 0.5; 3 sentence choices failed; 1 correctly picked nothing |

NLI left blank: "Another State in the US", and "No" to sponsorship against a long sentence.
Not yet tested: real dropdown lists, and shortlisting long lists.

## 14. Data in Postgres and the decision log (Proposed 2026-12-14; steps 4, 5, 6, 9 and 11 built, see 14.8)

Written from the owner's instructions of 2026-12-14 and a review of this doc against the
code. This section is newer than sections 1-13.

### 14.1 What the owner decided

- **Agreed:** everything except the Python models server goes to Postgres: profile,
  learned answers (wording to root), pairs, the nightly pipeline data and the decision log.
  Reason: no headache keeping the local machine on; follow the existing pattern.
- **Agreed:** the Python server only runs models and holds **no data**: GLiNER (company
  names), the embedding model (m_emb), Quora and the dropdown NLI model. Gemma is not
  local: it is a Gemini API call.
- **Agreed:** on Submit a popup opens with the company and job title as editable fields
  ("did you just apply?"). We count how often the user changes them, to measure the
  accuracy of the whole pipeline.
- **Agreed:** a decision log records who decided the company and the title, with all
  candidates and their counts, linked to `applications` by a foreign key (14.4).
- **Agreed (company name, see `autofill-company-name-design.md`):** exactly 1 rule
  candidate wins; 2+ or none go to the model; highest model count wins, ties go to the
  earlier candidate; none found: the model's top name that is not a job title; model
  server down: the first candidate.
- **Agreed 2026-12-15:** the embedding model runs on the **VM**, where the data lives, so
  there is no second copy of the wordings to keep in sync, and other users do not need the
  owner's PC for the nearest-wordings search. The nearest wordings are found in Postgres
  with pgvector (as decided 2026-12-09, 4.2), with the vectors stored next to the wordings.
  Quora, the dropdown model and GLiNER stay on the owner's PC for now and are stateless:
  they receive texts and return scores.
- **Agreed 2026-12-15:** all the new data lives in the **VM's database**, next to
  everything else. The home PC's database is empty and is not used. The home PC only runs
  the models.
- **Agreed 2026-12-15:** Gemma is a separate queue (as in section 5), not a night script.
  It respects Gemma's per-minute, per-token and per-day limits. Each process counts its
  own calls (no shared counter); the total per day per Gemma model is counted in the
  database.
- **Agreed 2026-12-15:** the decision log row is written together with the application,
  when `/add-application` runs (there is no application row before that).

### 14.2 What in sections 1-13 is out of date

| # | This doc says | What is true now |
|---|---|---|
| 1 | "design only, nothing built" | A working prototype exists in `autofill_prototype/`. |
| 2 | Every model runs on the server, laptop for testing | The models run on the owner's PC (`matching.py:42-49`). |
| 3 | Data is in Postgres tables (section 11) | Data is in CSV files (`tables.py:16-17`). No wording, link or training table exists in `db/schema.py`. |
| 4 | Gemma 26B/31B may be local | Gemma is a Gemini API call (`night.py:31`). The 26B/31B tests in section 8 were test runs. |
| 5 | Answers are kept per user | The prototype has one `profile.json`, no user. `users` exists (`schema.py:421`); `applications` has `user_id` (`schema.py:1527`). |

Already as this doc says: both Quora orders, the second only when the first is 0.5 or more
(`matching.py:79-91`); one model call for the whole page (`matching.py:110`); the hiring
company becomes "this company" (`matching.py:28-36`); secret questions skipped
(`matching.py:24`).

### 14.3 Tables that replace the files

| Today | Becomes |
|---|---|
| `profile.json` | user profile (11.4) |
| `learned.csv` (wording, root) | wording and link (11.2, 11.3) |
| `pairs.csv` | training rows (11.1) |
| `check_failed.csv` | check run and check result (11.5, 11.6) |

Columns are those of section 11. Proposed: one Postgres data module with the same
functions `tables.py` has (`read_pairs`, `write_pairs`, `Store.load`, `value`, `join`,
`split`), so `matching.py`, `night.py` and `server.py` keep their shape and only the module
under them changes.

### 14.4 The decision log (new)

Both tables are written when the user clicks Submit and edits (or leaves) the popup.

**Table A, `autofill_decision`, one row per application.**

| Column | Meaning | Example |
|---|---|---|
| `application_id` | Foreign key to `applications(id)`, unique | 412 |
| `company_guess` | What the pipeline picked | Stripe |
| `company_final` | What the user left in the popup | Stripe |
| `company_changed` | Whether the two differ | false |
| `company_decided_by` | `rules`, `model`, `model_top` or `none` | `model` |
| `title_guess`, `title_final`, `title_changed` | The same three for the job title | |
| `title_source` | Where the title guess came from | the page heading |
| `model_version` | GLiNER model and threshold used | |
| `created_at` | When | |

`company_decided_by`: `rules` = exactly one candidate, the model was not asked; `model` =
2+ candidates, the model's counts picked one; `model_top` = no candidates, the model's
top non-job-title name; `none` = nothing found, or the server was down and the first
candidate was used.

**Table B, `autofill_decision_candidate`, one row per candidate name.**

| Column | Meaning | Example |
|---|---|---|
| `application_id` | Foreign key to `applications(id)` | 412 |
| `field` | `company` or `title` | company |
| `name` | The candidate name | Stripe |
| `from_rule` | Which rule found it, and where on the page | page title |
| `rule_count` | How many times the rules saw it | 2 |
| `model_count` | How many times the model saw it (threshold 0.5) | 5 |
| `model_score` | The model's score | 0.91 |
| `was_picked` | Whether it won | true |

When the user changes a company in the popup, open that application and see what the rules
offered, what the model counted and who chose. Counting `company_changed` per
`company_decided_by` gives the accuracy of rules versus model.

**Agreed 2026-12-14:** any difference at all between guess and final counts as "changed".

To fill it: `/company` today returns only `{"company": name, "how": how}` (`server.py:54`).
It must also return every candidate with rule count, model count and score (a small change
to `company_pick.py` and the reply), and `clues/model.js` must send that with Submit.
There is no `applications` row before Submit: rows are created by `POST /add-application`
(`api.py:110`, `db/applications.py:12`). Agreed 2026-12-15: that request carries the
decision data and the server writes the application and both log tables together. The
title guess comes from the same JS clue code as the company (agreed; the title code was not
traced). The extension sends `/add-application` from the Submit popup in `content.js` (built, step 9).

### 14.5 Problems found in the review

1. **pgvector is not on the VM.** Agreed 2026-12-15: nearest wordings are found with
   pgvector in the VM's database (the prototype uses numpy in memory, `matching.py:63-77`).
   The VM runs Postgres 13; pgvector packages exist only for 16 and 18, and installing it
   needs a package install and a superuser's `CREATE EXTENSION vector;` (line 800).
   **Proposed 2026-12-15 (owner is considering it): upgrade Postgres** so pgvector is a
   normal package install instead of a custom build. The upgrade is not planned in detail;
   it touches every table on the VM, so it needs its own plan, a backup and the owner's
   go-ahead.
   Also Open: the embedding model's memory on the VM alone. Both models together took about
   1.1 GB loaded and 1.75 GB at peak (measured 2026-12-08, line 788); the VM had about 6 GB
   free then, and the system killed `llama-server` once (5 Aug 2026). Measure before
   relying on it.
2. **Rate limits are per process.** `db/quota.py` counts in memory (`quota.py:18`,
   `:21`). **Agreed 2026-12-15:** that is fine; each process keeps its own count. What is
   added: a per-day total per Gemma model, kept in the database.
3. **Gemma is a night script in the prototype.** `night.py` runs once. **Agreed
   2026-12-15:** the real design is the queue of section 5, with retries and dead-letter,
   after `workers/h1b_llm_worker.py` (not read yet: Open).
4. **Where the extension talks.** Today it calls `http://127.0.0.1:5055`
   (`settings.js:22`) for everything. Agreed 2026-12-15 direction: the VM holds the data
   and the embedding model. A fill goes: extension to the VM; the VM embeds the questions
   and finds the nearest wordings; the VM sends the pairs to the Quora model on the
   owner's PC; the VM saves the result and returns the answers. **Proposed 2026-12-15:**
   the VM reaches the PC through Tailscale, a private link between the two machines (the
   PC is behind a home network, so nothing is opened to the internet). Tailscale's
   Personal plan is free for non-commercial use (up to 6 users, unlimited devices; checked
   on tailscale.com/pricing 2026-12-15; its docs disagree on whether sign-in must be
   GitHub, so check when signing up). Not tried on these machines. Open: whether the owner
   accepts it. When the PC is off the question stays unfilled (no wrong fill).
5. **PC memory:** see 14.6.
6. **Admin workload** is not measured; the 41 s for 20 new wordings (section 7) is a test.

### 14.6 The models server on the owner's PC (measured 2026-12-14)

Real server, idle, working set of all its processes:

| State | Memory |
|---|---|
| Idle, embedding + Quora + NLI loaded | about 2.36 GB |
| Right after the first company request (GLiNER helper started) | about 3.64 GB |
| 40 s after the last request (idle limit 20 s) | back to about 2.36 GB |

GLiNER runs in its own helper process (`company_worker.py`), closed after
`AUTOFILL_COMPANY_IDLE_S` seconds (default 300, a guess). First company read 13.7 s, the
next 0.2 s; tested on a made-up sentence, not a real page. Open: a lighter NLI model. The
embedding model moves to the VM (14.1), so the PC's idle memory drops by its share (not
measured separately).

### 14.7 Blast radius

- **Replaced:** `tables.py`, `profile_file.py`; affected: `matching.py`, `night.py`,
  `server.py`, `history.py`, `choose.py`.
- **Added:** the tables of 14.3 and 14.4 in `db/schema.py` (run by `init_db`).
- **Tests:** company and server tests use CSV today; they need a separate database whose
  name contains "test" (`tests/_db_guard.py`). Tests never touch the real database.
- **Extension:** server address and `F.ask` path change if the server moves; draft storage
  in `background.js` stays; new: the Submit popup.
- **Not changed:** `choose.py` logic, the clue pipeline, the company-name rules.
- **Not read (Open):** `save.js`, `history.js`, the health check.

### 14.8 Build order (Agreed 2026-12-15, all 10 steps)

1. Agreed: the data lives in the VM database; any difference counts as "changed".
2. Agree this section.
3. Measure the embedding model's memory alone on the VM; do the Postgres upgrade of
   section 14.9 (check the nightly backup first) and install pgvector; set up Tailscale between the VM and the PC. Each
   needs the owner's go-ahead. The real tables are created only by `init_db` on a
   deploy, which the owner approves.
4. Add the tables to `db/schema.py` (A, B and the section 11 tables); automated checks run
   only on the test database (`tests/_db_guard.py`).
5. Write the Postgres data module with the functions of `tables.py`.
6. Import the existing `profile.json`, `learned.csv`, `pairs.csv` rows into the VM database.
7. Split the models server: embedding and search move to the VM; Quora, NLI and GLiNER
   stay on the PC as stateless services. Decide how the VM reaches the PC.
8. Switch `/fill`, `/save`, `/choose`, `/history` to the VM; run the full suite in the
   background (about 30 minutes).
9. `/company` returns all candidates with counts; add the Submit popup; `/add-application`
   writes tables A, B.
10. The Gemma queue (section 5), with a per-day count per model in the database.
11. The application log of section 11.8 (BUILT 2026-12-16): the table, the extension files
    that keep and send the fills, the VM route. It needs no other step except 9's sign-in route
    pattern, so it can be built before 7 and 8.
12. **After deployment: move the unidentified-shapes file to Postgres** (agreed 2026-12-16; widened 2026-12-22: it is now section 16, every user's gap reports through a signed-in VM route, instead of a copy of the local file).
    `autofill_prototype/unknowns.py` keeps what the extension did not understand (the Part 2
    reports of `/unknown`: site, what happened, up to 12 box names, never typed values) in
    `<data dir>/unknowns.jsonl`. Once the deploy has created the VM database tables: add an
    `autofill_*` table for it (one row per shape: site + what + box names, with a count), make
    `/unknown` write there, and import the existing file once with a script like
    `import_to_postgres.py --user-id N`, run on the VM by the user. This belongs with step 8.

**Step 9 built 2026-12-16 (the Submit popup itself already existed), tested only on the test database:**

- `/company` (`server.py`) now also returns `candidates`: every name the pick looked at with the
  model's count (`company_pick.tally`: the rules' candidates in order, or, when the rules gave none, the
  model's own names), and `model_version` (`company_settings.py`: model name and threshold).
- `chrome-extension/autofill/decision.js` records, with the job (`job.js`), who decided the company
  (`rules`, `model`, `model_top`, `none`) and every candidate with its rule count and model count; the
  title's candidates and votes come from `clues/title.js` (`judgeTitle`). `title_source` is how the title was
  decided: `votes`, `page_text` (a tie the page's text settled) or `none`.
- The popup (`content.js`) sends that as `decision` with `/add-application`. The server
  (`autofill_decision/service.py`, `db/autofill_decision.py`) checks it and writes tables A and B in one
  transaction right after the application is added. It is a second transaction, not the same one as the
  application; a failure is logged and never fails the application. A repeated request for an application that
  already exists adds no second application, but if it carries a decision and the application has no decision row yet
  (the first log write failed), the row is created; an existing decision row is left unchanged (`api.py`, `add_application` route).
- `model_score` (table B) is not filled: the company reader returns counts only, not scores (NULL).
- Tests: `tests/test_autofill_decision.py`, `autofill_prototype/checks/test_company.py`.

**Built 2026-12-15 (steps 4 and 5), tested only on the test database:**

- Step 4: `db/schema_autofill.py` creates the tables of section 11 (tables 1-7) and 14.4 (A, B),
  all named `autofill_*`, called from `init_db()`. The application log (11.8) is created by
  step 11 (`_create_fill_log_table`). The `embedding` column is **not** created yet: it is added by
  `add_embedding_column` only when pgvector is installed and `AUTOFILL_EMBEDDING_DIM` is set
  (step 3), so a server without pgvector still deploys. `root_id` is text (the prototype's
  names such as `q112` and `city`). The profile JSONB keeps the prototype's flat layout; the
  `{value, previous, written_by}` layout of 11.4 is not built. Training has one extra column,
  `picked` (which saved question a fill chose), that 11.1 does not list.
- Step 5: `tables.Store` now takes a storage. `tables.FileStorage` is today's files;
  `autofill_prototype/pg_storage.py` (`PostgresStorage(user_id)`) has the same methods for the
  database. The rules (`value`, `join`, `split`) stay in `Store`, so both storages give the same
  answers (tested). A write only adds or updates rows, as the files did. Not yet moved: the
  check files `check_failed.csv` (11.5, 11.6) and the wording monitor (11.7); `matching.py`,
  `night.py` and `server.py` still use files until step 8.

**Built 2026-12-15 (step 6):** `autofill_prototype/import_to_postgres.py --user-id N` copies
`profile.json`, `learned.csv` and `pairs.csv` into the tables (wordings first, then pairs). It only
adds or updates, so a second run is safe; it refuses a database without "test" in its name unless
`--real-database` is given. Tested on the test database only; not yet run on the VM.
The script and the files it reads (`autofill_prototype/`, with `tables.py` and `pg_storage.py`) are in the
second pull request, not the first: run the import only after that one is merged, on the checkout that has
them, with the data folder of the PC (`autofill_prototype/data/`) copied next to it.

**Built 2026-12-16 (section 11.3, the link table), tested only on the test database:** a row is written
when the admin answers "Same" and when a fill's picked question is kept for a new wording
(`PostgresStorage.add_link`); the row's status follows the wording's suspend and restore
(`set_suspended`); "Different" deletes only the one link between the two questions
(`Store.split`, `remove_link`) and the group falls apart along the links that are left; the side holding
the link's newer question gets its own root (`link_groups.py`); two questions in one root with no link
between them are left for manual review; the training row stays. Corrected 2026-12-19: before that,
"Different" deleted every link of the wording and moved only that wording, and the local files kept no
links. Now the files keep them in `links.csv`, `import_to_postgres.py` copies them, and
`rebuild_links.py` writes the links old data lacks and lists the groups it cannot explain. Tests:
`TestLinks` in `tests/test_autofill_pg_storage.py`, `test_server.py`.

**Not built (deferred by the owner; noted 2026-12-16 after the full review of this document against the code):**

- **Step 8:** the wording cache, mapping and user versions, delta sync, the cache-miss lookup, the
  size cap (LRU), sign-in and user id, the `/commit` route and admin roles. The local server still has
  6 routes (`/fill /save /choose /history /company /unknown`) and no cache. `/fill /save /choose /history`
  still use the local files, not the VM database.
- **Step 10:** the Gemma queue and the per-day Gemma count. `night.py` labels pairs directly.
- **Step 12:** `unknowns.jsonl` is still a file, not a table (replaced by the plan of section 16, not built).
- **Step 7:** the split models server (embedding and search on the VM; Quora, NLI and GLiNER on the PC).
- **Section 5.2:** the examples table stays "proposed".

### 14.9 Postgres upgrade plan (Proposed 2026-12-15, nothing done on the VM)

Why: pgvector (14.1) is a normal package only for newer Postgres versions (this doc says
16 and 18). The VM runs 13.23 (measured 2026-12-08). Nothing below is run without the
owner's go-ahead. The VM cannot be reached from this PC, so everything about the VM is
Open until the owner runs the checks.

**Step 0. Is last night's backup really there? (Checked by the owner on the VM,
2026-12-15: yes.)** `/mnt/backups` is mounted; one `.dump` per night 9-15 December, 57-58
MB each; the newest (`..._2026-12-15_01-00.dump`, written 01:00) was read with
`pg_restore --list` (409 entries, dbname `recruiter_pipeline`). Three old May `.db` files
remain; the cleanup only matches `.dump`, so they stay (harmless). Size check (owner,
VM, 2026-12-15): database 617 MB = tables 386 MB + indexes 220 MB; a dump holds no index
contents and is compressed (`-Fc`), so 58 MB is expected (about 6.6 times smaller than the
table data). Completeness: 50 tables in the live database, 50 `TABLE DATA` entries in the
dump. What follows is how to
check again and what to look at if it ever fails.

What the code does (read 2026-12-15):

- `run_nightly.sh` (Tue-Sun), `run_monday.sh`, `run_monthly.sh` are written by
  `setup_cron.sh` (lines 98-246). Cron times: `setup_cron.sh:553` (`0 1 * * 2-7`), `:559`
  (Monday), `:565` (1st of month), all 1:00 AM.
- Each chain is `sync && backup && find-only ...` with `&&`: if the backup fails,
  nothing after it runs (`setup_cron.sh:137-138`).
- The backup is `scripts/backup_db.py`: `pg_dump -Fc` into
  `/mnt/backups/recruiter_pipeline_YYYY-MM-DD_HH-MM.dump` (`backup_db.py:64-87,144`),
  keeps 7 days (`:28`, `:104-119`), exits 1 on any failure (`:190-192`).
- It refuses to run if `/mnt/backups` is not a mounted disk (`:131-134`). The disk is
  mounted by hand and by an `/etc/fstab` line (`docs/deployment.md:267-273`), so a
  missing mount after a reboot is the first thing to check.
- The matching restore is `scripts/restore_db.sh` (`pg_restore --clean --if-exists`,
  lines 155-165). It was written for the dump format above.

Commands for the owner, on the VM (nothing is changed by them):

```powershell
ssh opc@<vm-address> "mountpoint /mnt/backups; ls -lh --time-style=long-iso /mnt/backups | tail -n 10; date"
```

Reading the answer: the newest `recruiter_pipeline_*.dump` should be dated last night
around 01:00 and be roughly the size of the others (not 0 bytes). If it is there, also
test it can be read (does not restore anything):

Use the `pg_restore` from the configured tools folder (`PG_BIN_DIR` in the project's `.env`,
empty = the one on PATH), not whichever one PATH finds first: an older one cannot read a
newer server's dump. Run it from the project folder on the VM. The remote script is piped in
through standard input (`ssh ... bash -s`), so no quote in it passes through PowerShell's
argument passing, which in Windows PowerShell 5.1 (Legacy mode) strips the double quotes inside a
single-quoted argument. The
VM reads `PG_BIN_DIR` from `.env` with `python-dotenv` from the project's virtual environment
(`venv/bin/python`, where `python-dotenv` is installed), and `pg_restore` runs only if that lookup
succeeded, the same way `scripts/backup_db.py` and
`scripts/restore_db.sh` do (quotes, comments and spaces handled the same), and the resulting path is
quoted. With a folder set it runs `<folder>/pg_restore`; with none set it runs plain `pg_restore` from PATH:

```powershell
@'
cd <project-folder> && d=$(venv/bin/python -c "import os; from dotenv import load_dotenv; load_dotenv(); print(os.environ.get('PG_BIN_DIR', '').strip())") && "${d:+$d/}pg_restore" --list /mnt/backups/<newest-file>.dump | head -n 5
'@ | ssh opc@<vm-address> bash -s
```

If it is NOT there, find out why, in this order (nothing guessed; each is a thing to look at):

1. `mountpoint /mnt/backups` says "not a mountpoint" -> disk not mounted; `backup_db.py`
   prints `[ERROR] ... is not mounted` and the chain stops.
2. The chain's log file (path is set inside the `run_*.sh` wrapper, `LOG_FILE`) shows
   `[STEP 2] backup` and the error that followed. `scripts/cron_watch.py` is the cron
   monitor (`docs/cron-monitoring-design.md`); check whether it flagged the failure.
3. `[STEP 1] sync` failed first -> the backup never started.
4. `pg_dump` error text (it is printed in the log as `pg_dump failed: ...`): wrong
   password, or `pg_dump` client older than the server.
5. `crontab -l` has the 1:00 lines; `systemctl status crond` is running.

**Step 1. One extra, separate backup before the upgrade.** The nightly file is the
safety net, but make a fresh one right before the change: run `python scripts/backup_db.py`
by hand on the VM, confirm the new file exists and `pg_restore --list` reads it. Also copy
`/var/lib/pgsql/data/pg_hba.conf` and `postgresql.conf`. Keep one copy of the dump off the
VM (for example copy it to the owner's PC), because the backup disk is on the same VM.

**Step 2. Try the whole upgrade on a spare copy first.** On the VM (or a throwaway
machine), install the new Postgres next to the old one, restore the fresh dump into it
(`pg_restore`), install pgvector there, then run the real checks against that copy using a
database whose name contains "test" (`tests/_db_guard.py`). Only if they pass, go on.
Dump-and-restore is the plan, not `pg_upgrade`: the database is small (measured on the VM
2026-12-15: 617 MB live, 58 MB dump; the older estimate of ~12 MB in
`docs/deployment.md:599-603` is out of date), so a restore (load 386 MB of table data,
rebuild 220 MB of indexes) should take minutes; not timed (Open) and the old data directory stays untouched.

**Step 2 result (owner ran it on the VM, 2026-12-15).** The VM is Oracle Linux 9.7 on
ARM (`aarch64`), not x86. Postgres 18.7 and pgvector 1.0.0 (`pgvector_18`) installed from
the PGDG repository beside the live 13.23, on port 5433 (data in `/var/lib/pgsql/18/`);
the live server and `/usr/bin/pg_dump` (still 13.23) were not touched. `CREATE EXTENSION
citext` (1.8) and `vector` worked in a database named `recruiter_pipeline_test`.
`pg_restore` of the 2026-12-15 dump took 19 s with one harmless error (`COMMENT ON
EXTENSION citext`, caused by `--role`). Result: 50 tables, and `applications`,
`recruiters`, `prospective_companies` have the same row counts as live; `job_postings`
58,204 vs 58,259 (live grew after 01:00). Install notes for next time: PGDG repo file
needed its `$releasever_major/_minor` replaced by `9`, and on ARM it needs the extra key
files `PGDG-RPM-GPG-KEY-AARCH64-RHEL9` and `PGDG-RPM-GPG-KEY-AARCH64-RHEL` (the index is
signed by key `B031 F89F C983 E982 6290 6B6E 177B 343B B973 8825`); the `pgdg-common` repo
failed its signature check and was skipped with `--disablerepo=pgdg-common`.

**Step 2 test result (owner ran it on the VM, 2026-12-15).** `pytest tests` with
`TEST_DATABASE_URL` pointing at an empty Postgres 18 database (name contains "test"):
3,055 passed, 17 skipped, 33 failed, 3 min 46 s. All 33 failures are one error,
`sqlite3.OperationalError: near "RETURNING"`, in `tests/test_phase11_alerts.py` (8) and
`tests/test_pipeline_health.py` (25): those tests use SQLite, not Postgres (the VM's SQLite
probably predates `RETURNING`; version not checked, and whether they fail on the VM today
was not checked). No Postgres 18 error appeared. The same suite run against the restored
copy (real data) stopped at its first failure, `test_capacity_overflow.py::
TestMidnightRecomputeBootstrap::test_bootstrap_writes_correct_ceil_all_pools` (got 2, wanted
10); it passed on the empty database, so the likely cause is the real data in the copy
(not proven). Not tested: the live pipeline running against 18, a pgvector nearest-search
timing, embedding memory (Open).

**Step 3. The real change (Proposed 2026-12-15; the new server is already installed, so
this is switching, not installing).** Facts that shape it: `DATABASE_URL` has no port, so
the app expects 5432 on localhost; most units say `Wants=`/`After=postgresql.service`
(`deploy/systemd/`); `pg_dump -Fc` does not carry roles or passwords; a restore does not
carry planner statistics; and the nightly `scripts/backup_db.py:77` runs `pg_dump` from
`PATH`, which is the 13.23 client. A 13 client refuses a newer server, so **the first
01:00 backup after the switch would fail unless that is fixed first.**

*Before the quiet time (nothing here changes the live server):*
- **3a. Read the live server's facts (read-only):** database encoding and locale
  (`pg_database`), roles (`\du`), settings that come from `postgresql.conf` (`pg_settings`
  where `source='configuration file'`), and `max_connections`. The new server must get the
  same encoding, locale and settings (`workers/db_capacity.py` reads `max_connections`).
  **Checked by the owner on the VM, 2026-12-15:** live 13 has one database
  (`recruiter_pipeline`, UTF8, `en_US.UTF-8`) plus the system ones; roles are `postgres`
  (superuser) and `pipeline_user` (not); the settings it takes from its config file are
  `max_connections` 100, `shared_buffers` 128 MB, `max_wal_size` 1024 MB, timezone
  `America/New_York`, DateStyle `ISO, MDY`, `logging_collector` on with daily-named logs.
  The new 18 server already has the same values and the same encoding and locale, so no
  tuning is needed. (`pipeline_user` already exists on 18 from the trial; its password there
  is the throwaway one and is reset in step 5.)
- **3b. Make the backup and restore scripts use a configurable Postgres tools folder**
  (`scripts/backup_db.py:77`, `scripts/restore_db.sh:155`; a config/env value, no hardcoded
  path; empty means today's `PATH`). **Written 2026-12-15 (owner said yes), not committed,
  not on the VM:** one setting `PG_BIN_DIR` in `.env` (for the switch:
  `PG_BIN_DIR=/usr/pgsql-18/bin`); `scripts/backup_db.py` `_pg_tool()` and
  `scripts/restore_db.sh` read it. Checked only for syntax and the unset/bad-folder cases
  on the PC; not run against a database. Deploy it first; with the setting unset it behaves
  as before.
- **3c. Step 1** (fresh dump with the 13 tools, `pg_restore --list` reads it, copy off the
  VM, copy `pg_hba.conf` and `postgresql.conf`).

*When (read from the VM's `crontab -l` and `systemctl list-timers`, 2026-12-15):* database
users on a schedule are `run_sync.sh` at 09/12/15/18/21:00, monitor 07:00, outreach 09:00
Mon-Fri, nightly chain with the backup 01:00, Gmail watch renewal 02:00, `run_enrich.sh` and
`h1b-pipeline.timer` 03:00, `staleness-checker.timer` 05:00, `pd-candidates.timer` Sunday
06:00, monthly chain 1st at 01:00 and DOL sync 1st at 06:00, and the manager's own nightly
recompute at 23:00 (`MANAGER_RECOMPUTE_HOUR`). `log_monitor.py` (every 15 min) only reads
log files. `run_enrich.sh` is not running during the day (its logs end at 03:00), so the
"18hr" comment in the crontab is out of date. Best window: start about 22:00, after the
21:00 sync has finished and before 23:00; avoid the 1st of a month. The owner chooses the
evening.

*At the quiet time:*
1. Stop everything that uses the database, in this order. Running on the VM on
   2026-12-15 (owner's `systemctl` listing): `recruiter-watchdog`, `recruiter-manager`,
   `recruiter-scheduler`, `recruiter-detail-drainer`, `pipeline-api`, `streamlit-frontend`,
   `h1b-llm-worker` (plus `cloudflare-tunnel`, which only fronts the API and does not touch
   the database; left running). **Watchdog first**: it restarts the scheduler when it
   looks stalled (`recruiter-watchdog.service` comment), so stopping the others first
   would make it undo the work. Then the autoscaled `@N` workers, found from live systemd
   state the way `.github/workflows/deploy.yml:181-183` does it (`discover-h1b-ats-worker@*`,
   `domain-enrichment-worker@*`, `head-check-worker@*`, `mobile-relay-drain-worker@*`; none
   were running at the time of the listing). `email-processor` was not running. Redis stays
   up (queues and in-flight lists keep their state; workers reclaim their own in-flight
   entries on start, `deploy.yml:177-178`). Also make sure no timer or cron job is due in
   the window: `systemctl list-timers` and `crontab -l` (Open: not yet read). Then check
   no connection is left: `SELECT count(*) FROM pg_stat_activity WHERE
   datname='recruiter_pipeline' AND pid<>pg_backend_pid()` is 0.
2. Final dump with the 13 tools. Check the file.
3. `sudo systemctl disable --now postgresql` (13 stays installed, data untouched).
4. On 18: set `port = 5432` in `/var/lib/pgsql/18/data/postgresql.conf`, apply the 3a
   settings, restart `postgresql-18`.
5. Drop the two trial databases; create `recruiter_pipeline` (owner `pipeline_user`, same
   encoding and locale as 13); `CREATE EXTENSION citext` and `vector` as `postgres`
   (`pipeline_user` is not a superuser); set the real `pipeline_user` password with
   `\password` at the prompt (the owner types it; it must match `DATABASE_URL` in `.env`);
   `pg_restore --no-owner --role=pipeline_user` from the final dump (the one
   `COMMENT ON EXTENSION citext` error is expected).
6. Statistics: run `vacuumdb --analyze-in-stages` (a restore starts with none).
7. Make the name `postgresql.service` mean the new server, so the units' `After=` still
   works (for example a symlink in `/etc/systemd/system/`); not tested yet (Open). The
   fallback is to edit the units' `After=`/`Wants=` lines.
8. Start the units, watch the deploy health check, then `python scripts/backup_db.py` by
   hand and read the file with `pg_restore --list`, using the `pg_restore` in `PG_BIN_DIR`
   (`/usr/pgsql-18/bin/pg_restore`), not the one PATH finds.

**Step 3 result (owner ran it on the VM, 2026-12-16, 11:15-12:00).** The live database is now
Postgres 18.7 on port 5432 (`postgresql-18`, enabled at boot), with `citext` and `vector`.
Final dump taken at 11:48 with the 13 tools (420 entries), restored with `--no-owner
--role=pipeline_user` (the one expected `COMMENT ON EXTENSION citext` error), `vacuumdb
--analyze-in-stages` run, 50 tables and 1 view. `postgresql.service` is a symlink to
`postgresql-18.service`; Postgres 13 is disabled, its data untouched. Extra service found
running at stop time: `email-processor` (stopped too). Cron was stopped for the window and
started again. `PG_BIN_DIR=/usr/pgsql-18/bin` is in `.env`; the nightly script wrote a
readable dump with the 18 tools (422 entries; checked with the 18 `pg_restore`, the 13 one
cannot read it). The password of `pipeline_user` was first typed by hand and did not match
`.env`; it was then set from the app's own `DATABASE_URL` (piped, never printed). All 10
services active, no errors in the journal 3 minutes after start, 18 connections. Not yet
seen: the 15:00 sync and the 01:00 nightly chain on 18; the failing capacity test on real
data is still not explained.

**Step 4. Rollback.** Keep the 13 packages and `/var/lib/pgsql/data` for a week, 13
switched off. To go back: stop the units, `disable --now postgresql-18`, then undo step 7: point
the name `postgresql.service` back at Postgres 13 (remove the symlink to `postgresql-18.service`
so the real 13 unit file is used again; if the units' `After=`/`Wants=` lines were edited instead,
put those lines back) and run `systemctl daemon-reload`. Only then `enable --now postgresql` (the
13 server) and start the units. Anything written after the switch is lost unless dumped from
18 first, so rollback is simple only in the first hours. A dump made by the 18 tools may
not load into 13.

**Step 5. After:** run `init_db` (idempotent), run the real test suite on a test database
in the background, confirm the next 01:00 backup file exists with the right size, then
install pgvector tables per 14.8.

**Do the queries need changing? Answer from the code (read 2026-12-15): no change found.**
What was searched and what was found:

| Thing | Where | Verdict |
|---|---|---|
| `citext` extension | `db/schema.py:378`, `setup_postgres_server.sh:127` | Ships with Postgres contrib; the new server needs the contrib package installed. No code change. |
| Two plpgsql functions (`is_valid_json`, `json_extract_text`) | `db/schema.py:383-415` | Plain plpgsql, `CREATE OR REPLACE`; created again by `init_db` and carried by the dump. |
| Index text check `"https?://" in indexdef` | `db/schema.py:1493`, `:2082` | Only looks for a piece of the stored regex text; if it ever differed the code just drops and recreates the index. Safe. |
| `SHOW max_connections`, `pg_stat_activity`, `pg_indexes` | `workers/db_capacity.py:58-63`, `db/schema.py:1236` | Standard views that keep these columns. |
| Python driver `psycopg2-binary==2.9.12` | `requirements.txt:95` | I did not check from here which Postgres versions this release supports; check its release notes before the upgrade (Open). |
| Version-specific syntax (`WITH OIDS`, `ALTER SYSTEM`, `pg_stat_statements`, `MERGE`) | whole repo `*.py`, `*.sh` | Not found (search 2026-12-15). |

Limits of this answer: I searched for known risky features by name; I did not read all
~50 files that contain SQL line by line, and I know of no list of every difference between
13 and 16/18 that I could check against. So "no change needed" is: none found, and Step 2
(running the real test suite on a copy) is what proves it. One more mismatch to fix in
passing: `setup_postgres_server.sh:2,71` says "PostgreSQL 15" while the VM runs 13.23;
the script installs whatever the OS package gives.

New server memory and the pgvector index size are Open (14.5, item 1).

**Built 2026-12-15 (accounts and roles):** one sign-in used by the extension and Streamlit.
`users` gets `role` ('user' or 'admin', checked by the database) and `password_hash`; table
`auth_session` keeps a hash of each sign-in token; `auth_failed_signin` counts wrong passwords.
Rules live in `auth/service.py`; the Flask check is `auth/flask_guard.py` (`require_role()` = signed in,
`require_role("admin")` = admin only; 401 not signed in, 403 not allowed). Sign-up always makes a normal
user; `scripts/auth_admin.py set-role` is the only way to make an admin. The admin actions of this
document (label a pair, join, split) will carry `require_role("admin")` when they move to the server (step 8).

## 15. Pages the fill does not understand (Agreed 2026-12-16, built)

Found on a real Oracle page: "Add Education" opens a form inside the page, not a pop-up, and the fill only looked for pop-ups, so it did nothing while the scan panel (which reads every box) looked complete. Two parts, so the next unknown page fixes itself or tells us.

**Part 1: find the form by what changed.** Before pressing "Add" the extension remembers the page's boxes (`autofill/entry-form.js`, `F.entryForm.snapshot()`). After the press, the new boxes plus the nearest part of the page that holds all of them and its own "Save" are the form (`F.entryForm.since`). No tag name or class is looked for. A part that also holds a box that was already there is the page, not the form. Used by `platforms/oracle-history.js`; the generic `history.js` calls the platform's `beforeAdd()` before each press. Not covered: a form already open before Fill is pressed (the form is only known once Add was pressed).

**Part 2: report what was not understood.** When pressing "Add" cannot continue (no Add found, or it showed no new block), `autofill/unknown.js` sends `/unknown` to the local server: site, page path, what happened, and the names of up to 12 boxes. Never what is typed in them. `autofill_prototype/unknowns.py` keeps one record per shape (site + what + box names; the job's own path is not part of the shape) in `<data dir>/unknowns.jsonl`. Later this moves to a VM table (step 8 of 14.8); section 16 (2026-12-22) replaces this storage and email with gap reports from every user to the VM.

**Email.** A new shape sends one email through the project's existing Gmail sender (`outreach/report_templates/base.py send_report_email`, GMAIL_EMAIL / GMAIL_APP_PASSWORD in `.env`; it writes to that same address) from a background thread, via `autofill_prototype/notify.py`. A failed email is printed and never stops the fill. The same shape is never emailed twice, also after a restart.

**What a record holds (agreed 2026-12-16: as much detail as possible, never a value).** Site, page path, what happened, the box names, the "left for you" problems (quoted text emptied, so no answer leaves the page), and the page structure (`autofill/structure.js`): up to 60 boxes (tag, type, role, widget the fill chose, label, required, disabled, popup/autocomplete flags, the choices of a native list, the tags of its 5 parents) and up to 30 buttons (tag, type, role, text, parents). The full record is in the file; the email carries a readable copy. A record over 60000 characters is kept as a note only.

**Reported:** Add stops (no Add found, or it showed no new block), and any "left for you" line whose reason says the page's shape is not understood (`F.why.isShape` in `reasons.js`: list did not open, page did not keep the value, no such choice, save refused, unbuilt box kind, and so on). Not reported: missing answers (a matching matter, not a page shape). Every new shape sends an email, so a burst of new sites means a burst of emails; the dedupe is per site + what + box names.


## 16. Gap reports: what the fill did not understand, from every user (Agreed in discussion 2026-12-22, nothing built)

**Why.** Section 15 reports only one case (an "Add" that cannot continue), to the local server on each user's own PC (`unknowns.jsonl`). The owner wants the development to be fed with as much real data as possible: new platforms, custom and unknown ATS sites, new page shapes inside a supported platform, boxes and clicks that did not work. So every signed-in user's extension reports every gap to the VM, and the owner reads one ranked list. This replaces section 15 Part 2 (storage and email) and step 12 of 14.8; the "Add cannot continue" check stays as one gap rule below.

**Decisions (owner, 2026-12-22).**

- Every user's extension reports, not only the owner's. The sender is signed in; the VM takes the user from the sign-in, never from the message (the pattern of 11.8: `fill-send.js`, `POST /autofill/fills`).
- A scan of what the extension collected runs every 15 minutes, like `scripts/log_monitor.py`. It reads everything collected since its last run and sends **only** what was not understood. A page, click or request that went well is never sent.
- The data goes to Postgres **on the VM**. The local server on the PC has no Postgres and is not on this path.
- Nothing is guessed: no platform guess, no cause guess. A row holds what the extension saw, so support can be built from it.
- JSON, not protobuf (the size is in the page samples, which are trimmed; JSON is readable when debugging; no build step in the extension).
- The old file and its local email are replaced, not kept beside the new table (two stores would give two different counts). The file is imported once.

**How a report gets to the VM.**

1. The extension keeps what it already keeps: the page reports (`pages`), the click log (`clicks`), the request log (`requests`, `request-log.js`) and the step log.
2. Every 15 minutes (a `chrome.alarms` alarm in the background worker) the scan reads the entries added since the last run (it remembers where it stopped), applies the gap rules, and puts each gap in an outbox in extension storage.
3. The outbox is sent to the VM route with the user's sign-in. An entry is deleted only after the VM confirmed it; if the VM cannot be reached it is sent at the next run or when the browser starts. The VM ignores an entry it already has. Filling never waits for this.

**What counts as a gap (the rules).** Each gap has a `kind`:

| kind | Rule |
|---|---|
| `no_adapter` | The page is an application (below) on a host with no platform adapter in `autofill/platforms/`. Compared by host against the adapters; a plain yes or no. |
| `new_shape` | The page `signature` (host, step title, box types and labels) was never reported before for this host. |
| `box_not_understood` | A required box is empty and was not filled; or a box whose `choices_note` says the choices could not be read (no list appeared, list had no choices, field gone, value changed while reading); an unlabelled box; a blocked frame. |
| `click_unjudged` | A click whose verdict is `unsure` or `blocked`. |
| `request_failed` | A request to the application's own host with status 400 or higher, or a network error. Tracker and analytics hosts are not the application and are skipped. |
| `add_stopped` | The existing section 15 check: "Add" not found, or it showed no new block. |
| `fill_error` | The fill failed, timed out, the server was down, or the user was signed out in the middle of an application. |
| `nothing_found` | Fill was pressed on an application page and no box was found (for example a form inside a frame the page does not allow reading). |

The rules live in one file in the extension, with their numbers in `settings.js`. A new rule is one more entry, not a new path.

**A site no one has heard of (a custom or new ATS).** The platform is not needed to decide that a page is an application. The test is by structure, in the extension, and does not use a host list: a form with a resume upload (`F.resumeBox()`), or several labelled boxes together with an Apply, Next or Submit button, or "apply" words in the page's address or title. A page that passes is an application page; a page that does not pass is never read for this and never sent. (Today the report tools run only on hosts listed in `manifest.json`, so a site not in the list, for example `*.salesforce-sites.com`, writes no page, click or request report. This section changes that: the followed set becomes "every page that passes the application test", and the manifest's list becomes only a starting set.) The first report from such a host is the signal "no adapter". The host and the path pieces (for example `fRecruit__Apply`) are facts in the row from which a platform rule can be written later.

**What a row holds.** As much as the extension saw:

- Where: host, path pattern, the page's own step title, the page `signature` and the page structure (`structure.js`).
- What was on it: every box label, type, widget, whether required, filled, changed, empty, the choices, `choices_note`.
- What happened: the clicks around the gap (text, id, verdict, signals, the requests right after, the ids sent and reused), the requests (method, URL without query, status, time, type, frame, the names of the sent fields), the step log lines, the error.
- Order: the step's position as counted by the extension is stored only as an extra; the key is the page's own identity above, because a user can go back.

**Never leaves the PC:** what the user typed or chose (values, quoted answers: the existing blanking of `unknown.js` and the click log), request bodies and values, headers, cookies, sign-in tokens, the query part of a URL. Ids found in a URL path are replaced by a marker, as in the shape. Not covered by the request log (Chrome's `webRequest` does not give them): response bodies and headers.

**Tables on the VM** (named `autofill_*`, created by `init_db`; tests only on the test database):

- `autofill_gap`: `shape_key` (hash of kind + host + path pattern + signature + rule) as the key, `kind`, `host`, `path_pattern`, `step_title`, `first_report` and `latest_report` (JSONB: the evidence above), `first_seen`, `last_seen`, `seen_count`.
- `autofill_gap_user`: `shape_key`, `user_id`, `seen_count`, `last_seen` (the number of users per shape comes from here).

**Limits.** A report over a size limit is cut down to its notes (as section 15 does at 60000 characters). Each user may send at most a set number of gaps per day, so one broken extension cannot flood the table; the number is a `config.py` setting. The shape is stored once however often it is sent; only its count grows.

**Email.** One email when a shape is stored for the first time, sent from the VM through the project's existing Gmail sender. The same shape is never emailed twice.

**Reading it.** A script prints the top gaps by users affected and by count, filtered by kind and host. A page in the frontend can come later.

**Build order.**

1. The tables in `db/schema.py`, the data module and the VM route (signed-in, with the daily cap).
2. The extension: the application test, the gap rules, the scan with its alarm, the outbox and the sender (reusing the outbox pattern of `fill-send.js`).
3. The email from the VM and the report script.
4. Retire `/unknown`, `unknown.js`'s local call, `unknowns.py` and `notify.py`; import the old `unknowns.jsonl` once (a script like `import_to_postgres.py --user-id N`, run on the VM by the owner). `autofill_prototype` modules must not import `config.py`, so the VM side lives outside it.

**Open points.**

- Whether to also keep the response bodies of a failed Submit; that needs a different capture method and a wider permission.
- Which tracker hosts are skipped by `request_failed`: a list in `settings.js`, to be filled from real reports.
- The users' consent: a notice that gap reports go to the server (they hold no answers), to be settled before other users are added.
- The sign-in lockout and the account switch-over of 14.8 are separate and unchanged.
