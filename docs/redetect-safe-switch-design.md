# ATS re-detection: safe switch (implemented 2026-12-02, not yet deployed)

Code: `db/ats_switch.py` (decision, apply, approve, reject). The sections below describe the behaviour
before this change under "Today". Where R1 and R3 differ from the agreed correction further down, the
correction is what was built. The digest, and so the switch list in it, is only sent on a run that has
new postings (unchanged behaviour of `jobs/job_monitor.py`).

## What happened to NXP USA

- PROVEN: on 2026-12-02 05:02 re-detection wrote slug `{"slug":"nxp","wd":"","path":"careers"}` to the
  `prospective_companies` row and set `is_monitored=FALSE`. The scheduler deregistered it at 05:07.
- PROVEN (live request, 2026-12-02): that slug works. `nxp.myworkdayjobs.com/wday/cxs/nxp/careers/jobs`
  returned HTTP 200 with 840 jobs.
- LIKELY: the old slug had the wrong host (`wd3`). `docs/workday-partial-fetch-design.md` P6 records NXP
  stored that way, and bare-host support landed 2026-11-23 (5684adf). The old value was overwritten, so
  it cannot be read back.
- So re-detection repaired the slug and, in the same statement, switched monitoring off without telling anyone.

## R1. A prospective company is switched off silently

**1. Bug.** Re-detection can turn monitoring off and nothing asks for the review it expects.

**2. Today.** `_update_prospective_ats` (workers/discover_h1b_ats_worker.py:273) overwrites platform and
slug and sets `is_monitored=FALSE` "to require human review". The only trace is one INFO log line.
- The new slug is not tested before it replaces the old one.
- The old value is lost.
- The comparison is on the raw slug string, so a formatting-only difference would count as a change
  (from the code; not observed).

**3. Proposed.** Never write an untested switch, and never switch monitoring off.
1. Compare parsed slugs, not strings. Same board: do nothing.
2. Fetch the new board once, and the old one once.
3. Decide:

| New board | Old board | Platform | Action |
|---|---|---|---|
| has jobs | no jobs or bad config | same | apply, stay monitored, report |
| has jobs | no jobs or bad config | different | keep old, wait for approval |
| has jobs | has jobs | any | keep old, wait for approval |
| no jobs or fails | any | any | keep old, record only |

A failed request (timeout, 429, 5xx) on either side decides nothing; try again on the next cycle.

4. Record every proposal in a new table `ats_switch` (source table, row key, old platform and slug, new
   platform and slug, status applied / pending / rejected / unusable, timestamps).
5. The daily digest lists pending switches until they are resolved, and applied ones once. Existing
   `create_alert` is not enough: it de-duplicates by alert type and platform (db/pipeline_alerts.py:47-58),
   so a second company on the same platform would be dropped.
6. Approve and Reject buttons on the Discover page.

## R2. The same silent switch-off for `company_ats` rows

**1. Bug.** A monitored `company_ats` row whose slug changes is also switched off.

**2. Today.** `_upsert_company_ats` (scripts/discover_h1b_ats.py) overwrites the slug, sets
`is_monitored=FALSE` and `reviewed_at=NULL`, and logs it. Any detection run reaches it, not only
re-detection. `_mark_old_rows_stale` (worker, line 244) can also mark the old row stale on the strength of
an untested new slug.

**3. Proposed.** Both go through the R1 decision and the same table. A row is marked stale only after a
switch is applied.

## R3. The counter that triggers re-detection over-counts

**1. Bug.** A failed fetch can count as an empty board, and "days" are really checks.

**2. Today.**
- `jobs/job_monitor.py:1088` skips the counter when an incomplete fetch returns nothing.
- `workers/fullscan.py:1469` has no such guard: a fullscan that completes with zero jobs counts, including
  one completed after its retry budget was spent.
- `update_company_check` adds 1 per call, so several scans in a day add several "empty days".
- OPEN: how much of NXP's 21 came from each of these.

**3. Proposed.** Apply the job_monitor guard in fullscan, and add at most 1 per calendar day (needs a
`last_empty_date` column on both tables).

## Flaw found before implementation, and its correction (agreed 2026-12-02)

- PROVEN: a wrong host or dead board ends as `request_failed` (`fetch_json_post` returns None on 422;
  workday.py maps that to `STOP_REQUEST_FAILED`). `FetchReport` carries no HTTP status, so it looks the
  same as a timeout.
- So the R1 rule "a failed request decides nothing" would never auto-repair an NXP-like row, and the R3
  fullscan guard would stop such a row from ever reaching re-detection.
- Correction (built): a failure that lasts is a broken board. R3 keeps only "at most 1 per calendar
  day", counting empty and failed fetches in both scan paths (no fullscan guard; the job_monitor guard at
  line 1088 goes). In R1, an old board that fails counts as "no jobs or bad config" when its counter has
  reached the re-detection threshold. The new board must still return jobs.

## Rows already switched off

| Company | Disabled | Empty count | State |
|---|---|---|---|
| NXP USA | 12-02 | 21 | saved slug verified working |
| Cognizant | 09-25 | 88 | not checked |
| Moodys | 09-20 | 63 | not checked |
| Walmart | 09-20 | 71 | not checked; earlier noted as likely false Avature detection |
| Honeywell | 09-20 | 0 | replaced by `ca:1926`; leave off |

LIKELY the same path for the 09-20 / 09-25 rows (`ats_detected_at` matches; logs not checked).

NXP can be re-enabled by hand without waiting for this design. Do not use `ca:14650` ("Kinara, Inc.",
same slug): its jobs would be stored under the wrong name.

## Concurrency and stale proposals (review, 2026-12-02)

- The company row is locked and re-read after the board probes and before an approval. A proposal made
  against a board the company has since left is not applied (approval marks it unusable).
- A rejection made while the boards are being probed is kept.
- A rejection covers the board, not the exact slug text: rejected rows are compared with `same_board()`.
- Approval locks the company row first, then re-reads the proposal under lock, so a proposal refreshed in
  the meantime is judged and applied with its new values.
- A scan or fullscan that changes `slug_info` writes it back only if the stored slug is still the one it
  read before fetching, so it cannot undo a switch made during the fetch.
- Applying a switch marks the company's other pending proposals unusable.
- A pending proposal can still apply by itself when its old board later breaks and the platform is the
  same: that is the agreed automatic repair (kept).
- The digest marks an applied switch reported only if it has not been re-applied since it was listed.

## Retention of `ats_switch` (agreed 2026-12-02)

One row per (source table, row key, new platform, new slug). A repeat detection updates `last_seen_at`
instead of adding a row, so the table stays small.

| Status | Kept |
|---|---|
| pending | until approved or rejected |
| rejected | as long as the company row exists, so the same board is not proposed again |
| applied | 90 days after applying (holds the old value for undoing a bad switch) |
| unusable | 90 days after `last_seen_at` |

The 90 days is a config.py env var. Purged in `init_db`, like `adaptive_poll_metrics`.

## Decisions

- AGREED 2026-12-02: the same-platform repair (row 1 of the table) applies automatically and is reported
  in the daily digest.
- AGREED 2026-12-02: the retention above.
- AGREED 2026-12-02: R3 is part of this change.
