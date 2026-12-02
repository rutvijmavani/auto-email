# Workday partial-fetch redesign (updated 2026-11-18; decisions below AGREED with the user)

**Status (2026-12-02): implemented in code** (`jobs/ats/workday.py`: `_plan_board`, `_job_req_id`; VM deploy state not
checked). The "today" descriptions and implementation step lists below are the historical design record, not open work.
`WORKDAY_FACET_SPLIT_AT` and `WORKDAY_SPLIT_FACETS` are already removed.

Scope: `jobs/ats/workday.py`, `jobs/ats/base.py` (`fetch_json_post`), `jobs/ats/fetch_report.py`, `config.py`.
Evidence labels: **PROVEN** = live probe or code read, **OPEN** = not verified, **INFERRED** = fits the data, not proven.
All timings come from scratchpad simulations (`sim4.py` ... `sim12.py`, `ab.py`), not from the repo.
Updated 2026-11-15 with the facet-selection rule (P3) and the Cloudflare / HTTP-client findings (P4, new P4b).

## Decisions agreed 2026-11-18

These override anything older. A later dated amendment controls over them and over earlier notes. For completeness the
one operative rule is the 2026-12-01 amendment (under "Result ordering vs the early-exit gate"), which applies decision 3.

1. **Fetching stays sequential. No parallel fetching, no `curl_cffi`, no speed layer, no request-rate ceiling in config.** P4 and P4b below are SUPERSEDED (kept as the record of why).
   Reason: the VM ladder tests (below) showed parallel gains only about 1.5x in total, the Cloudflare limit has no stable rate, and the detail worker adds its own load on the same hosts. Production already runs sequentially with no 429 or error rows in the API / health tables (user's report; the tables were not re-read in this session).
2. **Keep the recursion design intact:** distinct-count versus facet-count comparison, facet-split planner (cost score, no look-ahead), node-level union check, window, search, and the Accenture US filter (below).
3. **Completeness tolerance stays at `FETCH_TOLERANCE_PCT = 5`** (config.py:125, fetch_report.py:84). Small shortfalls are accepted as complete; the shortfall is still stored (`scan_health`, audit CSV). No extra "short" flag. The 9 / 24 job gaps seen on Target / CVS are treated as drift and are not chased (CVS single leaf: 18,784 rows, 18 repeats, 18,766 distinct of 18,790 promised; INFERRED drift).
4. **Search is kept as the LAST step and runs only when the gap after the facet split and window is above the tolerance.** It is the most expensive step per job found (Accenture, 8 in flight, measured once: about 2,600 requests and 19 of 28 minutes for about 4,170 jobs, 68% of them 30+ days old).
5. **Accenture US filter** (see section "Accenture US filter").
6. A `kind=cf` 429 is never retried at once. Whether `fetch_json_post` already behaves this way is OPEN (read it before building).

Out of scope, PARKED by user decision (bug list HC / PCEIL-READ / LEARN-DEAD / DECAY-DEAD, docs/scaling-redesign.md STATUS 2026-11-06):
the dead `ats_get` / Redis per-host ceiling / adaptive concurrency chain. The DB showed no error spike, so it stays parked until a real
problem appears from parallel requests. `MONITOR_PLATFORM_CONCURRENCY` does not gate scans (config.py:213), so nothing today caps
requests per host across scan workers. The tripwire is `manager._check_rate_limit_trend` (sustained daily 429%).

---------------------------------------------------------------------------------------------------

## P1. Wrong job_id for some tenants

**1. Bug (fixed: `_normalize` now takes the id from `_job_req_id`, including the fallbacks below).**
`_normalize` used `bulletFields[0]` as the job id. On Motorola, Intel and Wisconsin that field is not the id,
so many jobs share one id.

**2. Behaviour today (PROVEN live 2026-11-14).**
- Motorola: id is at index 1, index 0 is the location. Intel: id at index 1, index 0 is "Spotlight Job". Wisconsin: no id bullet; index 0 is "Application Deadline: ...".
- Collapsed ids also break `FetchReport.count_distinct` (keys on job_id or job_url).
- OPEN: whether collapsed ids hide new jobs in `seen_job_ids` (UNIQUE(company, job_id), db/schema.py ~1113). The new-job path is not traced.

**3. Proposal.**
1. token = text after the last `_` of the last `externalPath` segment.
2. Use the bullet equal to token, or to token minus a trailing `-<digits>` (Intel `JR0289044-1` -> `JR0289044`).
3. Otherwise use token (Wisconsin).
- A token that is not shaped like an id (no digit or has spaces, e.g. `..._Engineer`; added 2026-11-26, changed 2026-11-27 in review 25): use the first id-shaped bullet if there is one, else the posting's own `externalPath`. The word is never the job_id, so `Senior_Engineer` and `Staff_Engineer` stay two jobs. Steps 1-2 keep precedence. The path is used instead of an empty id because scan_worker and fullscan drop a job without a job_id. Trade-off: the path holds the location and title, so this fallback id changes when they change.
- Evidence: 904/904 bullet matches on 44 tenants; Wisconsin path fallback 40/40.
- Rows with no path token (legacy `externalUrl` shapes; added 2026-11-26): `bulletFields[0]` only if it is shaped like an id (no spaces, has a digit); else the URL's posting id (numeric last segment or `_R-n`/`_JRn`); else the posting URL's own key, or empty when the URL names no single posting (changed 2026-11-27 in review 25; a text bullet is never the job_id). Two legacy URLs that share an id-shaped bullet still share the job_id.
- Shared URL (added 2026-11-27): a row with no `externalPath` whose `job_url` names no single posting (the careers root, a generic careers URL) gets `#wd-<hash of its identity>` appended (`&wd-...` when the URL already has a fragment), so `job_url` stays unique per posting and still opens the same page. Its job_id is an id-shaped `bulletFields[0]`, else the same `wd-<hash>` (never the shared text label), so scan_worker and fullscan keep it (changed in review 26, 2026-11-27; before, the id was empty and they dropped it). The hash is of the row's identity key (`_job_key`): an id-shaped `bulletFields[0]` alone when there is one, so only a change to it gives a new URL; otherwise title, location, URL and bullets, so an edit to any of them gives a new id and URL. Such a row has no detail path.
- Fallback identity (review 25, 2026-11-27): a posting with no path, URL or id bullet is keyed by title, location, URL and bullets as a JSON list, so `A|B` + `C` and `A` + `B|C` stay two postings.
- Cross-check at detail time: `.../wday/cxs/{slug}/{path}{externalPath}` -> `jobPostingInfo.jobReqId` equalled the rule on Motorola, Accenture, BofA, Citi, MGB, Intel, Wisconsin and Target. Down tenants are unverified.
- Only Intel (~870), Motorola (~860) and Wisconsin (~355) change ids, so each gets a one-time new-id set. Before deploy: trace the new-job path and plan a one-time re-detail.

---------------------------------------------------------------------------------------------------

## P2. Capped-board detection splits boards that do not need it

**1. Bug.** The split trigger is `total >= WORKDAY_FACET_SPLIT_AT` (1900). Not every board over 2,000 is capped.

**2. Behaviour today.**
- PROVEN: capped boards (Accenture, Citi, MGB, Target, Nvidia, Applied Materials) report total=2000 and offsets >= 2000 repeat page 1.
- PROVEN: BofA (2,010), Micron (2,898) and CVS (18,545) report real totals and page deeply.
- Simulation: BofA costs 16,100 requests with the current rule against 101 with the probe.
- Boards under 2,000: `total` is exact, plain pagination is enough.

**3. Proposal (agreed 2026-11-18: dynamic = a per-tenant yes/no probe only).** The fixed `WORKDAY_FACET_SPLIT_AT = 1900` trigger is removed. One probe per board decides the mode: request the offset at `WORKDAY_RESULT_CAP` (config; 2000 on every capped tenant seen so far) and compare it with offset 0. A repeat of page 1 (at least half of page 1's postings come back, so one changed first posting cannot flip the answer) means the tenant is capped; otherwise page flat. A failed probe counts as capped. There is no learned per-tenant cap value (no data supports one). Facets are used only for capped slices. Uncapped boards above 2,000 (BofA, Micron, CVS) are paged flat.

---------------------------------------------------------------------------------------------------

## P3. No trustworthy denominator, so partial fetches go unseen

**1. Bug.** Nothing tells us how many jobs a board really has, so a short fetch cannot be told from a complete one (Target slice shortfall, Accenture true size).

**2. Behaviour today.**
- PROVEN: Target shrank 14,124 -> 14,122 during testing, so a hard-coded size goes stale.
- PROVEN: facet kinds are partition (sums to the board), overlap (too high: `locations`, `locationHierarchy1`), gap (too low: Citi/MGB `timeType`).
- Survey of 38 boards under 2,000: when two or more facets agree, the agreed sum equals the true total on 32/32. AIG, Cadence, Home Depot and State Street have no agreement.

**3. Proposal** (three layers, no hard-coded numbers):
1. Every non-capped leaf has an exact total. Check distinct fetched == leaf total; a mismatch is a real fetch failure (retry the leaf once, then flag).
   (Review 26, 2026-11-27: a leaf's promise is not final. The flat board and every slice follow a higher total reported by their own pages (a facet count can be below the query total), under the same cap rules. A slice's rise is added to the count of every node holding it, so its extra rows cannot hide a sibling's loss.)
   (Review 27, 2026-11-27: replaces "under the same cap rules" for slices. The cap still limits how far a slice is paged, but a slice no longer marks the report capped for it: its whole rise, rows past the cap included, is added to the nodes holding it, and their coverage check (window, search, 5% tolerance) decides. Exception: a slice whose highest total is exactly the cap, on a tenant not probed as uncapped, still marks the report capped, because the real count is unknown. The flat board is unchanged. A split node's own count is the higher of the facet estimate and its page-1 total.)
   (Review 28, 2026-11-28: a node's count moves by the NET change of its slices, rises minus drops, never below the original count, so a job moving between sibling slices does not raise the parent. A drop counts only when the slice was fully paged (no early exit) and every response reported a total below its promise. A split board reports the root node's final count as its total. Job identity keys decode percent-encoded unreserved characters; detail requests keep the raw `externalPath`.)
   (Review 29, 2026-11-28: a slice at or over the cap by facet estimate whose own page 1 reports more than that estimate adds the rise to the nodes above it, whether it is paged as an uncapped leaf or kept as the first 2,000 for lack of a facet (not yet for a slice that splits again). An empty offset-0 response saying total 0 counts as a drop; a missing total or a later page's 0 does not. The requisition id is read from the path with its unreserved escapes decoded.)
2. Board estimate = the smallest facet sum at or above the distinct fetched union. Ignore sums below it (gap facets); overlap facets sum too high.
3. Add independent facets until a pass adds zero. Nested levels target the parent facet's count and stop at 99.5%.
- **Facet selection when splitting (corrected 2026-11-15, replaces the old "skip facets above 80% of the slice" filter).**
  The old filter excluded exact-partition facets on Accenture (`jobFamilyGroup`, `timeType`), which left the split short (PROVEN in `sim10.py` runs).
  - Nested slice (known count `K` from the parent facet): order candidate facets by `abs(sum - K) / K`, then by fewest values. Fetch facet by facet and stop when the merged distinct count reaches `K`.
  - Top level (no known count): use the sum that at least 2 facets agree on. If none agree, take facets by descending sum and stop after a pass that adds zero new jobs (at least 2 passes).
  - Board-size estimate layers: agreed sum, else fetched distinct count, else the smallest facet sum at or above the fetched count.
  - Status: simulated on 16 boards (`out14_*`, VM run); matched the detected size on 14 of 17 VM boards with 0 leaf mismatches. Accenture (and Target, Citi on the VM) did not finish, so the rule is NOT yet verified on Accenture.
- Record in `scan_health`: `expected`, `confidence` (`confirmed` when at least two independent facet sums equal the fetched count, else `unverified`) and leaf mismatch count.
- Verified by full fetch: Target 14,122 (three independent cuts agree, 0 missing), Applied Materials 2,286, Nvidia 2,696, MGB 2,412, Citi 4,195-4,197.
- Limit: a job with no value in every facet used is invisible.
- Cost: request overhead is about 2.2-2.6x the floor (jobs/20) on Target, Applied Materials and Nvidia, and about 4x on Citi and MGB (union to cover gap facets).

### P3 update 2026-11-18: current planner (`sim12.py`, agreed)

Supersedes the "closest to K" ordering above. Per node, in order:
1. **Facet split.** Candidates: facets with 2+ values whose sum is at least `FLOOR = 0.9` of the slice. Prefer facets whose largest value is at most `MAXSHARE = 0.9` of the slice (if none, any that passed the floor). Pick the lowest `score`:
   `score = sum(ceil(count/20)) + 2 * (values >= CAP) + GAP_PEN * max(0, K - sum) / 20`, with `GAP_PEN = 20` (a job the facet misses costs one request). No look-ahead: the next level is planned again from its own facets.
   Worked example, Target top node (K = 14,185, PROVEN from the planner output): `workerSubType` values 10,007 / 4,099 / 79 -> pages 501 + 205 + 4 = 710, two oversized values add 4, gap 0 -> score 714. Alternatives: `Location_Region_State_Province` 738, `locations` 2,128.
2. **Node-level union check.** Distinct jobs fetched across the node's slices versus the node's own count `K`.
3. **Direct window**, only for nodes up to `WINDOW_MAX x CAP = 4,000`.
4. **searchText step** (last, only if the gap is above the tolerance): top title words (length 4+, not stopwords) from jobs already found, searched inside the node's `appliedFacets` in 200-row chunks. A term stops when a chunk adds under 5% new; the node stops after 3 consecutive empty terms or when the gap closes.
- Board size = median of the largest group of facet sums within `TOL = 0.02` of each other. Request budget = planned requests x (1 + 10%) + 2 per slice; over budget stops the scan. (2026-11-26: retries made inside `fetch_json_post`, including the cap probe's, count against the budget; once it is used up a retry is skipped and rows already fetched are kept. A search retry also draws on its node's allowance, the search stops at the first page that closes the gap, and a budget stop keeps the planned page 1 rows of every leaf not yet fetched.)
- Accenture slices over 4,000 jobs cannot be split further; only `workerSubType` (multi-valued) splits them.
- The user's earlier idea "pick the facet whose largest value is near the cap" could not be found in the record; it is not part of this planner and was not tested (user: fine to leave).

## Accenture US filter (AGREED 2026-11-18, design only)

**1. Bug.** Accenture reports about 40k jobs but only the US ones matter. The generic planner spent 5,672 requests and 28.5 minutes (8 in flight, with search, 96.5% coverage, measured once) to read non-US jobs that are never saved (non-US jobs are deleted after the detail fetch).

**2. Behaviour today / live probe (PROVEN 2026-11-18, dev PC, 2 requests).**
- `locationCountry` facet value "United States of America", id `bc33aa3152ec42d4995f4791a106ed09`, facet count 922.
- Querying with `appliedFacets {"locationCountry": [id]}` returns `total = 941` (the filtered total is the authority; the 19 extra are probably jobs listed in the US and another country). 941 is below the result cap, so it pages plainly: 48 pages.
- Inside the US filter `jobFamilyGroup` and `timeType` sum to 941; `workerSubType` sums to 3,152 (multi-valued).

**3. Proposal.**
- Static config entry for Accenture only (config.py, keyed by the tenant slug), holding the facet name `locationCountry` and the descriptor "United States of America". No generalisation: other tenants have no known country facet name, and not every board has one.
- Resolve the id from page 1 of the unfiltered query at the start of each scan (1 extra request), so a re-keyed id does not break the scan.
- Fetch with `applied = {locationCountry: [id]}` and `used = ("locationCountry",)`; `reported_total` is the filtered total. If the US slice becomes capped (decided by the per-tenant probe in P2), the normal planner (including window and search) runs inside the US filter, starting from the US only.
- If the US value is missing from the facet list, do not fetch the whole board: report the scan as not complete with a note.
- Exception (review 26, 2026-11-27): page 1 that reports `total` 0 and no postings is an empty board, reported complete with `reported_total` 0. A missing `total` or a failed request is not.
- OPEN: where the config lives exactly, and tests (not written).

## Parallel-fetch test record, VM, 2026-11-17/18 (why parallel was dropped; INFERRED model, nothing here is a production setting)

Scratchpad `sim12.py` with `--rate-per-company` / `--rate-total` pacing, `curl_cffi` client, Oracle VM. All numbers measured except where stated.
- Accenture alone, 8 in flight, with search: 28.5 min, 5,672 requests, 96.5% coverage, no 429, about 350 req/min before the search phase and about 125 req/min during it.
- Target alone: 8 workers clean at 6.0 req/s; 12 workers tripped at about 7.9 req/s. Target + CVS unpaced (4 workers each) tripped at 73 s (about 11 req/s total, CVS about 8 alone).
- 8 companies unpaced at about 32 req/s: 15 x 429 (cf) within 1.2 s.
- 8 companies paced (per company at most 5 req/s): total cap 8 -> 7.9 req/s, 331 s, clean; cap 10 -> 9.6 req/s, 271 s, clean; cap 12 -> 10.5 req/s, 248 s, clean; cap 16 -> tripped at 46 s (15.7 req/s).
- Durability at cap 9 (8.9 req/s): pass 1 and pass 2 clean (294 s, 293 s), pass 3 tripped at 45 s (18 x 429, cf). So a fixed rate ceiling does not exist; a time or cumulative component is INFERRED.
- Every 429 was `kind=cf` (challenge header), no Retry-After. The same companies (Micron, BofA, MGB, AppliedMat, CVS) tripped every time; Target, Citi, Nvidia did not. In-flight count was ruled out as the trigger. Zoom baselines after each trip were normal.

---------------------------------------------------------------------------------------------------

---------------------------------------------------------------------------------------------------

## P4. Large boards take hours to fetch — SUPERSEDED 2026-11-18 (sequential only; see Decisions). Record kept below.

**1. Bug.** `_fetch_pages` (workday.py 170-228) is strictly sequential. Target takes about 1,923 s for the list alone; Accenture was killed after about 4 h in sequential simulation.

**2. Behaviour today / measured.**
- Page-only threading inside one slice scales weakly (Target: 4 threads 805 s, 16 threads 572 s).
- Slice-parallel (slices of a split and their pages in flight together, bounded by a semaphore): Target 16 workers 167 s (9.1 req/s), 8 workers 253 s (6.0 req/s), same 1,527 requests, 14,122/14,122 complete.
- Motorola burst: no 429 up to 16 threads. BofA sustained test was inconsistent (confounded) and is not a basis for tuning.
- OPEN: Accenture 16-worker run (out9_Accenture.txt) result. The 2026-11-15 stress runs above (P4b) show the 8-worker cap was chosen against a throttle that only hits the production HTTP client.
- Scan time here is list-only. Detail fetch is a separate worker.

**3. Proposal.**
- Slice-parallel fetching with at most `WORKDAY_MAX_IN_FLIGHT = 8` requests in flight per company scan (config.py, env override). In-process only, no Redis limiter.
- Request volume is the same as sequential; only wall time shrinks.
- Early-exit scans (a `stop_check`/gate is passed) stay sequential in page order, because the gate needs ordered pages. Parallel applies to full enumeration without a gate. (Design choice to confirm.)
- Failure rule: if any request fails after retries, mark the report failed and keep what was fetched, as today.
- Within one scan, a 429 stops all of that scan's threads for the backoff (shared in-process event), instead of only the thread that got it.
- Threads add no DB connections: `record_request` only enqueues to the single writer thread. The 429 alert check (`_check_rate_limit_alert`) runs once per burst per scan, not per thread.
- `api_health` counting, sub-type counters and baselines are unchanged. Time only the HTTP call, not waiting for a slot.
- Feeder rows are always `context='normal'` today (`_record` never passes context), so `get_run_429_rate` reads one row per day; leave as is.

---------------------------------------------------------------------------------------------------

## P4b. The "429" is a Cloudflare challenge, and it depends on the HTTP client (added 2026-11-15) — SUPERSEDED 2026-11-18 (no parallel fetch, no `curl_cffi`; the "never retry a cf 429 at once" rule stays)

**1. Bug / risk.** Parallel fetching (P4) multiplies request pressure on one host. The parked per-host ceiling chain was parked because the DB showed no 429 spike; that evidence came from sequential fetching.

**2. Behaviour today (all PROVEN by scratchpad runs unless marked OPEN).**
- **What the 429 is.** `Cf-Mitigated: challenge`, a ~28 KB HTML body, no `Retry-After`. It is Cloudflare in front of Workday, not a Workday JSON error. `sim11.py` tags every non-200 as `cf` (challenge header) or `origin/<server>`: across every run so far, 100% were `cf` and none came from Workday's own side.
- **Production client.** `jobs/ats/base.py` `fetch_json_post` uses plain `requests.post`: no Session, no cookies, Python TLS fingerprint, headers from `WORKDAY_HEADERS` (workday.py:39). ADP, Paradox and the career detectors already use `curl_cffi` with Chrome impersonation.
- **Stress test with urllib (`sim10.py`, dev PC).** 16 companies at once, up to 16 in flight each (peak 132): first challenge at 11 s (~1,000 requests in), then 54% of requests challenged. wd1 tenants first (11-13 s), wd5 at 25-27 s, wd103 (Accenture) only at 73 s. Whether the limit is per pod or per IP is OPEN. A baseline Zoom request after the test was normal, so no lasting block.
- **Client cost.** `requests.post` costs ~420 ms CPU per call on the dev PC (CA bundle reloaded every call); `Session.post` 53 ms. `requests.post` therefore plateaus at ~5.5 req/s and cannot reach the rate that triggers the challenge. Linux VM cost per call is OPEN.
- **A/B at 8 in flight (`ab.py`, 5 wd1 tenants, 1,500 requests per run, dev PC).** `requests.Session` per thread (production-like headers, cookies cleared): challenged at request #400 and #479 in two runs, then ~78% challenged. `curl_cffi` Chrome session (cookies kept): 1,500/1,500 OK, 0 challenges, twice, ~14 req/s. Which of the TLS fingerprint or the cookies matters is not separated.
- **Full `curl_cffi` stress on the dev PC (`sim11.py`, 16 companies in parallel, 32 workers each; INTERIM, run still going).** At 4,419 s: 87,599 requests, 87,461 OK, **0 challenges**, 127 other errors, 11 timeouts, ~21 req/s, peak in flight 207, p50 1.55 s. Per-company results print only at the end.
- **Same `curl_cffi` stress on the Oracle VM at 8 workers per company** (`out_vm_w8.txt`): 14 of 17 boards complete with fetched == detected size and 0 leaf mismatches (BofA 2,009, MGB, Applied Materials, Nvidia, Micron, CVS 18,048, all the small boards). Accenture, Target and Citi did not complete. **1,231 requests were Cloudflare challenges even with `curl_cffi`, and none came from Workday's side.** So the VM's datacenter IP is challenged where the dev PC was not. The client fix alone does not remove the challenge on the VM.
- **VM client errors.** 1,257 errors at 8 workers (2,561 at 32): `getaddrinfo() thread failed to start`, "Could not resolve host", `error setting certificate verify locations`. Not explained by `ulimit -u` (43,274), cgroup `pids.max` (max) or `ulimit -n` (1,024; not ruled out for the cert error). The limiting resource is OPEN (parent systemd slice `TasksMax`, memory, stack size).
- OPEN: Workday's own limit behind Cloudflare (never observed); `curl_cffi` at higher counts on the VM; thread safety of one `curl_cffi` Session shared by threads (tests used one per thread).

**3. Proposal (client and pressure; needs agreement).**
- Do not revive the parked `ats_get` / Redis ceiling chain by default. But the 8-in-flight cap is a **request-rate budget** problem: several concurrent company scans x 8 in flight each can reach the level that triggered the challenge. Make the cap per process first; the existing `manager._check_rate_limit_trend` (daily 429%) stays the tripwire, and a challenge response must raise a visible signal (WARNING with host) rather than only a 429 count.
- Replace the per-call `requests.post` with a client that reuses connections: either `requests.Session` per worker thread (cheap, but challenged at ~400 requests on the dev PC) or `curl_cffi` Chrome impersonation as ADP/Paradox do (0 challenges on the dev PC, challenged on the VM at high concurrency). Choose after a VM A/B at the intended in-flight cap.
- Back off, never bypass: on a `cf-mitigated: challenge` response, pause that host for a growing delay, shrink the in-flight cap, and mark the scan deferred (the deferral mechanism itself belongs to the later common outage design, see P5). Do not build anything that solves or evades the challenge page.
- Before raising the in-flight cap on the VM, find and fix the thread-creation limit (above); until then the VM cannot be used to measure what a higher cap does.
- Load test for sizing: all Workday companies from the DB (slug JSON: `slug`, `wd`, `path`, optional `site` for `myworkdaysite`), with a stepped global in-flight cap (128, 256, 512, then the real daily peak). Not built; the read-only export of the company list is pending.

---------------------------------------------------------------------------------------------------

## P5. Workday outage looks like "0 jobs OK" and floods alerts

**STATUS 2026-11-23: OUT OF SCOPE for the Workday redesign. DECIDED by the user.** Outages are rare (the first one since monitoring began) and are a different mechanism from partial fetching. Other ATS platforms can have outages too, so the handling must be ONE common mechanism shared by all feeders (shared classification of "tenant unavailable", deferred scan, no empty-day or empty-poll count, one collapsed alert line), not a Workday-specific fix. To be designed later as its own item. Nothing below is to be built inside the Workday change. The sections below are kept as evidence for that later design (the 200-with-HTML outage page, the empty-day to false ATS re-detection chain, the adaptive poll counted as success with 0 new jobs, the log_monitor non-grouping), and the "AGREED" side-channel and 5xx-bucket lines are inputs to it, not commitments. Unaffected: the `cf-mitigated` short-circuit in `fetch_json_post` (step 0), which stays in the Workday change.

**1. Bug.** When Workday is down the scan is not recorded as unavailable, and each tenant produces its own alert.

**2. Behaviour today.**
- PROVEN (live probe): 22 of 46 stored tenants answered HTTP 200 with a ~34 KB HTML "Workday is currently unavailable" page on every try; 23 returned jobs; NXP returned 422. Cloudflare shows the same condition as 521 on the VM.
- PROVEN (code): `fetch_json_post` calls `resp.json()` on a 200 (base.py:203); the HTML raises, the generic `except` at line 224 logs at DEBUG and returns `None`. A 5xx retries twice and also returns `None`.
- Status 200 is counted as OK in `api_health` before parsing.
- OPEN: that the 138 failures with no logged status are this case (not seen in VM logs).
- TRACED 2026-11-23 (read only), fullscan: a failed Workday fetch returns an empty list with a `request_failed` report (`workday.py:197-204`). `fullscan.py:1130-1134` retries it hourly up to `FULLSCAN_PARTIAL_MAX_RETRIES` (3, config.py), then completes the scan with the incomplete verdict recorded. On that completion `fullscan.py:1442` calls `update_company_check(company, found_jobs=(len(valid_jobs) > 0))`, so an outage that outlasts the retries counts as an EMPTY day, and `consecutive_empty_days >= JOB_MONITOR_REDETECT_DAYS` triggers ATS re-detection (workers/discover_h1b_ats_worker.py:248). This is the real harm of P5, not just the alert flood. The retry budget (about 3 hours) is shorter than a typical Workday outage.
- TRACED 2026-11-23, adaptive (scan_worker): a failed fetch yields `fetched = 0`, report not complete (`scan_worker.py:513-519`), nothing is queued. A failed Workday fetch raises no exception, so the run still reaches `upsert_poll_stats(new_count=0)` (`scan_worker.py:625`) and `result["success"] = True` (`scan_worker.py:629`). Consequences: it is counted as an EMPTY poll (`db/job_monitor.py:1044,1064-1068`: `empty_polls` +1, `consecutive_empty` +1; the docstring at line 1036 says "a failed scan never reaches here", which is wrong for this case), and `on_adaptive_complete(success=True)` (`scheduler.py:861-867`) feeds `new_jobs = 0` into `update_poll_interval`, so the poll interval is lengthened as if the board were quiet, and `consecutive_errors` is reset to 0 (no error-streak alert). The failed-poll path (`scheduler.py:872-880`, `consec_errors + 1`, interval kept) is only reached when the scan raises. So an outage today (a) hides itself from the error-streak alert, (b) pushes the company toward a longer interval. Fix: when the report carries the "tenant unavailable" reason, `scan_worker` must not call `upsert_poll_stats` and must return `success=False` (or a dedicated deferred result), so the scheduler keeps the interval and counts a failed poll. Whether a deferred result should count toward the error-streak alert (an outage would trip it for every tenant) is a decision for the user = OPEN.
- TRACED 2026-11-23, log_monitor: `_ALERT_LEVELS` includes WARNING (log_monitor.py:99), so the Workday warnings are flagged. The Workday warning (`workday.py:201`, `workday fetch: request failed at offset=%d (total=%s) for %r applied=%s — ...`) has no exception or traceback frame, so it takes the normalised-line branch (log_monitor.py:287-297). That branch strips `company=` tokens, hashes and numbers of 4+ digits, but the company here is printed as `%r` (not `company=...`), `applied=` varies, and offsets/totals under 4 digits are kept. So the lines do NOT group: each tenant (and offset) gets its own fingerprint = PROVEN by reading the regexes. The outage warning must therefore use a fixed message with no company, offset or applied text in the fingerprinted part, or log_monitor needs a Workday-outage rule.

**3. Proposal.**
- (Return mechanism AGREED, see the side-channel bullet below.) Workday detects a "tenant unavailable" condition for 5xx, Cloudflare 52x and a 200 with a non-JSON body, logged at WARNING with status and host.
- Workday marks the scan deferred: requeue with a delay, no empty-day count, no absence tracking, no health penalty.
- `log_monitor` collapses these to one "Workday outage: N tenants" line. TRACED: `log_monitor._fingerprint` (scripts/log_monitor.py:230) fingerprints a flagged line by exception type plus file/line, else by the line with timestamps, ids and company names stripped, so identical Workday warnings may already group; the "N tenants" count line would be new. Traced: the current Workday warning is NOT normalised enough to group (see the log_monitor TRACED bullet above).
- `api_health`: record the outage page as an error rather than OK. AGREED 2026-11-23: reuse the existing 5xx (server error) bucket, no separate counter, no schema change. The exact `api_health` recording code is to be read at implementation.
- AGREED 2026-11-23: `fetch_json_post` keeps returning `None` (it is shared by other platforms). The "tenant unavailable" reason travels on a side channel, a field on the Workday fetch report, so fullscan and scan_worker can tell an outage from an empty board. Details of the field are for implementation.
- This does not depend on the parked ceiling or outage chain.

---------------------------------------------------------------------------------------------------

## P6. NXP stored with the wrong host

**1. Bug.** NXP is stored as `wd3`, but the API answers only on the bare host `nxp.myworkdayjobs.com`.

**2. Behaviour today.** PROVEN: 422 on 3 of 3 tries. It is the only wrong stored slug among the tenants that were up.

**3. Proposal (SUPERSEDED, see section 5 below).** ~~On a 422, probe the bare host once.~~ User decision 2026-11-23: no fetch-time probing for other tenants; support bare slugs in the fetcher and verify slugs at detection time.

**4. TRACED 2026-11-23 (read only), the two former OPEN questions.**
- Where the host is stored: JSON in `company_ats.slug` (or `prospective_companies.ats_slug` for non-`ca:` keys), e.g. `{"slug":"nxp","wd":"wd3","path":"..."}` (career_detector.py:282, registry.py:412). The host part is the `wd` key.
- How workday.py builds the URL: `_build_url` (workday.py:48-55) formats `BASE_URL = "https://{slug}.{wd}.myworkdayjobs.com/wday/cxs/{slug}/{path}/jobs"` and `_build_domain` (58-64) formats `BASE_DOMAIN`; both always insert `.{wd}`. A bare host (`nxp.myworkdayjobs.com`) cannot be expressed today.
- Persistence already exists: `fetch_jobs` may change `slug_info` in place and `scan_worker.py:442-467` (and the fullscan equivalent, `fullscan.py:1088`) writes the changed JSON back, with a log line naming the changed keys. So P6 needs no new storage code, only a change to `slug_info` inside `fetch_jobs`.

**5. REVISED 2026-11-23 (user decision, scope AGREED), replaces the "probe on failure" idea above.** No fetch-time probing: the fetcher never guesses a different host for a stored slug. P6 is now two fixes (detection parsing and fetching); slug verification is a separate LATER item (section 6).

**5a. Representation (AGREED 2026-11-23).** A bare Workday host (`nxp.myworkdayjobs.com`) is stored as `"wd": ""` (key present, empty string), e.g. `{"slug":"nxp","wd":"","path":"..."}`. A MISSING `wd` key keeps today's legacy defaults (registry.py:411 `wd5`, serper.py:171 `wd1`). One shared helper builds the Workday host from `slug_info`, and every place below uses it instead of formatting `.{wd}` itself.

**5b. Fix 1: detection must parse a Workday URL with no `wdN` (every way a slug reaches the DB).** `match_ats_pattern()` (patterns.py:507) is the single parser; its Workday rule (patterns.py:115) requires `.wdN.`. Entry points that call it (so one rule fix covers them): prospective form (`prospective_form_sync.py:560/615/665`, `form_sync.py:112`, `detect_from_sheet.py:185`); Discover job-URL box (`3_Discover.py:748`) and manual edit/override (`db/company_ats_admin.py:75` `match_job_url`); ATS discovery Phase 1 / known-careers-URL shortcut (`discover_h1b_ats.py:2063,2074`), Phase 5 (`:1238`, `:1470`), Phase 6 (`jobs/career_page.py:452,537,559`); also `serper.py:408`, `pipeline.py:94`, `oracle_hcm.py:152`. Separate copies of the Workday regex that need the same change: Phase 7 `career_detector.py:278` (and the myworkdaysite one at 285 only if needed), `build_ats_slug_list.py:518-548` (finds the tenant by counting host labels and rejects any non-`wdN` host, so a bare host needs its own branch), and `scripts/poc_ats_enum.py:52,189` (one-off script, low priority). Rule to implement: `{tenant}.myworkdayjobs.com` with optional `.wdN`, still excluding aggregator hosts (`jobs.`, `apply.`, `www.`), path/locale handling unchanged; bare host yields `"wd": ""`. Also `jobs/careers_url_check.py:101-124` (`_tenant_matches`) takes the first non-provider host label, which already works for a bare host (to be confirmed by a test).

**5c. Fix 3: fetching with or without `wdN`.** Places that break on `wd == ""` today (PROVEN by read): `workday.py:48-64` URL builders always insert `.{wd}`; `workday.py:341` `fetch_job_detail` does `if not all([slug, wd, path, external_path]): return job`, so a bare slug would SILENTLY skip every detail fetch; `workday.py:352` detail URL; `workday.py` `_normalize` sets `_wd` on each job and `fullscan.py:753` / `scan_worker.py:699` forward it, so they must carry an empty `_wd` through; `workers/http_client.py:471` host key `workday_{wd}`; `db/company_ats_admin.py:60-67` `validate_platform_slug` plus `SLUG_REQUIRED_KEYS["workday"] = ("slug","wd")` (registry.py:368) reject an empty `wd`, so a bare slug could not be saved from Discover or `--override`; `serper.py:160-171` and `registry.parse_slug` (:411-412) default a MISSING `wd` (keep, but an empty string must not be defaulted); `enrich_ats_companies.py:244` skips when `wd` is falsy; `scripts/diagnose_atci_raw.py:87,122` and `outreach/report_templates/detection_report.py:333` format `.{wd}`. Tests to add or adjust at implementation: parser tests for NXP-style bare URLs, URL-builder tests, detail-guard test, `validate_platform_slug` test, `test_ats_patterns_*`.

**6. LATER (not part of the Workday change): slug/ATS verification for ALL platforms. User requirement 2026-11-23, design to be agreed later.**
- After detection by any entry point above, fetch one page with the detected (platform, slug) (every ATS: Greenhouse, Lever, Workday, ...) and save the verification status in the DB.
- Discover shows the status. A VERIFIED ats/slug lets the user enable monitoring in Discover without opening the career page.
- An ats/slug that could not be verified is STILL stored (UNVERIFIED). The user then checks the career page by hand: if it matches, enable monitoring; if not, next steps are fixing a detection phase or the detector, or giving the job link in Discover and detecting from it.
- Facts gathered while tracing (for the later design): detection today only extracts and stores, nothing fetches jobs to check a slug; `company_ats` is UNIQUE (domain, platform) (schema.py:2203), so two candidate Workday slugs for one domain (NXP lists both a `wd3` and a bare URL) can only store one; `jobs/ats_verifier.py` already probes some platforms by API (Greenhouse, Lever, Ashby, iCIMS, SmartRecruiters, not Workday) and may be the base; it needs new status columns (schema change); which feeders can do a cheap page-1-only fetch is OPEN (registry.py:353).
- Open for that design: whether an UNVERIFIED slug may be enabled for monitoring; how the existing wrong NXP row gets corrected (re-run detection or one manual edit); the exact set of entry points ("three Discover pages" was not pinned down; the detection entry points are listed in 5b).

---------------------------------------------------------------------------------------------------

## Open items and later

- Netflix returns 0 jobs and counts as `ok`.
- Fidelity and Snap on `myworkdaysite`.
- Job shifting while paging (a removal mid-scan can skip a job; not measured).
- Id rule on down tenants; the 3 unseen companies in the email PDF.
- Optional: interleaved BofA rerun with a 1-thread baseline if the 8 cap needs tuning; cache the per-company split plan in Redis.

### Step 0 findings (read only, 2026-11-23)

**A. `fetch_json_post` (jobs/ats/base.py:137-228), PROVEN by reading.**
- HTTP 429: sleeps 60 s and retries, `retries=2` so up to 3 attempts (about 120 s of sleeping), then returns `None`. It never retries at once, so the "never retry a cf 429 at once" rule already holds for 429.
- Any other non-200 (including a 403) returns `None` with no retry; 5xx retries with 1 s / 2 s backoff; timeout and connection error retry after 1 s / 2 s.
- It does NOT read the `cf-mitigated` header, so a Cloudflare challenge and a real rate limit look the same, and the caller only gets `None` (workday.py:193 passes `platform="workday"`, tracked).
- Consequence for the port: with sequential fetching a challenged page costs up to about 2 minutes of sleep per request; the planner must treat `None` as `rep["failed"]` (not complete) and must not loop over further requests after a challenge. DECIDED 2026-11-23: short-circuit ONLY when the response carries `cf-mitigated`: return `None` at once (no sleep, no retry), the Workday fetch marks the report not complete and stops paging that board, and the board is retried at its next scheduled scan. A plain 429 (no `cf-mitigated`) keeps the current 60 s wait and retry. Not implemented. Note `fetch_json_post` is shared by other platforms, so the change goes in only for the `cf-mitigated` case and is checked against their callers at implementation time.

**B. job_id downstream (P1), PROVEN by reading.**
- `scan_worker.py:497-601` and `fullscan.py:1195-1260`: job_id is the key for in-cycle dedup, the Redis `adaptive_seen:{company}` set and the old/new bloom.
- The DB decision is `save_pending_detail` (db/job_monitor.py:803-869): insert only when no row with the same `(company, ats_platform, job_id)` exists (`NOT EXISTS`, plus the partial unique index `idx_job_postings_company_platform_jobid`, schema.py:1237) and `job_postings.job_url` is `UNIQUE NOT NULL` (schema.py:596); `ON CONFLICT DO NOTHING`. `seen_job_ids` is only defined and cleaned in db/schema.py; no code in db/job_monitor.py reads it, so it is not the new-job path.
- So today collapsed ids DO hide new jobs: on Intel/Motorola/Wisconsin only the first job per shared id is inserted; the rest count as `db_known`, are added to `adaptive_seen` and are never detailed (PROVEN by the code path; the number hidden was not measured).
- After P1 the correct ids are new to the dedup keys, but the existing rows keep the same `job_url`, so the insert is blocked by the UNIQUE job_url and those jobs are NOT re-queued as long as their URL is unchanged; the previously hidden jobs (new URL, new id) WOULD be inserted once and detailed. Existing rows keep the old wrong `job_id` in the DB.
- SETTLED 2026-11-23 (user agreed): (1) no migration of `job_id` on existing rows; (2) the first scans after deploy see every id of the 3 boards as new to the old bloom / `adaptive_seen`, read them fully and run the filter/DB step; known URLs are blocked by UNIQUE job_url, previously hidden jobs are inserted and detailed once; nothing to do from our side (no clearing, no one-time plan); (3) no VM count of hidden jobs; (4) P1 ships in the same release as the planner. Still true: a URL-changed job whose id changed would be hidden by `ON CONFLICT DO NOTHING`, but with stable correct ids this no longer applies.

## Result ordering vs the early-exit gate (live probe 2026-11-18, read only; scratchpad `probe_order.py`, `sim_gate.py`)

The adaptive gate (`workers/paginator.py:31`, `PAGINATOR_CONFIRM_PAGES = 2`) stops after 2 consecutive pages whose jobs are all seen. It is only safe when new jobs come first.

**Method.** Real page order via the production headers, sequential, 0.4 s apart. Age from `postedOn` (Today 0, Yesterday 1, N Days 1..29, 30+ = 30). The replay treats a job as "seen" when its age is at least S (S = 1, 2, 3), applies the real stop rule and counts the new jobs behind the stop point. Age is a proxy for the bloom / `adaptive_seen`; the sample is one day per board.

**PROVEN (this sample):**
| Query | Result |
|---|---|
| Capped unsplit query (total 2000), MGB | Not newest-first: ages run 0..30 over the first 3 pages, then restart at 0 from page 4. Replay (S=2): gate stops at page 2, 3 of 279 new jobs found, 276 missed |
| Capped unsplit query, Accenture | Not newest-first: ages 0..14 over pages 1-6, 30 at offset 400, age 0 again at offsets 1000 and 1500. Replay (S=2): gate stops at page 2, 16 of 1,467 found, 1,451 missed |
| Capped unsplit query, AppliedMat | Mostly fine; 30 -> 0 jump inside pages 1-3, no miss at S=2 (stops at page 11, finds all 124), but 81 missed at S=1 (stops at page 1) |
| Capped unsplit query, Target, Nvidia, Micron, Citi | Sorted newest-first with 1-day inversions only; replay finds all new jobs at S=1,2,3 |
| Uncapped queries: BofA unsplit (1,991), Marvell (385), Cadence (691) | All new jobs found before the stop |
| One facet leaf (below the cap) on MGB (549), Accenture (1,353), AppliedMat (1,129), BofA (1,213) | Sorted; replay finds all new jobs at S=1,2,3 |
| Zoom | List returns no `postedOn`, so order cannot be checked from the list |

**Reading.** In this sample, the unsplit query is unreliable only when Workday has capped it (MGB, Accenture; AppliedMat marginal). Queries below the cap were sorted on every board and leaf tried. The cause is CLOSED as "not chased" (user decision 2026-11-23: this is how Workday builds the capped window; the rule below already avoids it by never gating a capped unsplit query). Today's production code already runs this gate per facet slice, so the leaf result is the case that matters now; the capped-unsplit failure is what a "page the unsplit query from the top" shortcut would hit.

**Rule (AGREED 2026-11-23).** Two board types, decided only by the per-tenant cap probe (any cap value; a board far larger than 2,000 that the probe flags as capped is a capped board):
- **Uncapped board** (flat boards below any cap, and big boards that page to the end such as CVS/Micron): page from the top and stop after `PAGINATOR_CONFIRM_PAGES` (2) consecutive pages whose jobs are all seen (old bloom or `adaptive_seen`). No gate on the probe.
- **Capped board:** use the same facet split as the fullscan (the one that builds the bloom for Target and similar); gate each leaf with the same 2-pages-seen rule. Never gate the unsplit capped query, a direct window or the search.

Consequences:
1. Each leaf costs at least 2 pages even with nothing new.
2. An early-exited leaf is deliberately short, so the node check credits the rows it skipped and no others (updated in review; replaces "skip union, window and search for the scan"). The credit is the rows at offsets never requested (2026-11-26): a short or replayed page that was requested stays a gap.
   - Same date: a child slice over the cap that no facet can split no longer marks the report capped by itself; its parent node's coverage check (5% tolerance) decides, so a small excess inside the tolerance reads complete. A root that cannot split is still capped. The report note counts such slices.
   - 2026-12-01 (supersedes the ledger notes above, reviews 26-29): the 5% rule (decision 3) is now the ONLY completeness verdict. `fetch_jobs` reports `reported_total` = the root node's promised count (split) or the board's page-1 total (flat); `FetchReport.finalize` marks complete False when fetched < 95% of it. A short node, a flat-board leaf mismatch or an unsplittable child slice no longer sets `capped`/`page_cap` by itself; they stay notes. `capped` remains only for an unsplittable root and a count that reaches the cap on a capped tenant (true size unknown). The growth/shrink ledgers (`grown_leaves`, `shrunk_leaves`, `_node_target`) were deleted. The 0.5%/10-job tolerance in `_recover` only decides when to spend recovery requests.
3. Expect the unexpected: leaf order is "sorted newest-first" only on the 4 leaves tested (one per board, one day). Order check (UPDATED 2026-11-23 after reading the code): no new script or fullscan counter is needed. `scripts/early_exit_miss_rate.py` is DB-only and platform-agnostic (groups `job_postings` by `ats_platform` and by company, using `found_by`: fullscan inserts older than the lag = likely miss), so it already covers Workday (`workday` is in `LISTING_DATE_RELIABLE`, registry.py:322, and `_normalize` derives `posted_at` from `postedOn` at day precision). The same indicator is written nightly as `adaptive_poll_metrics.early_exit_missed` per platform and company (`db/adaptive_metrics.py`, 23:00 manager run) and shown in the weekly adaptive-health digest. Limits (PROVEN by reading): it is an INDICATOR, not a bound (other causes also qualify), has no per-leaf or per-page view, and the "30+" bucket gives posted_at = 30 days. Use: run the script for Workday before the deploy (baseline) and again after, and watch `early_exit_missed` for `workday` in the weekly digest. Fullscan (never gated) stays the safety net.
4. A board whose `postedOn` is empty (Zoom) cannot be order-checked; keep the gate on (it uses ids, not dates) but list such boards in the check in (a).

## Blast radius (checked 2026-11-18, read only; grep + file reads, cross-checked with `graphify query`; the CLI is `%APPDATA%\Python\Python313\Scripts\graphify.exe`, not on this session's PATH, so call it by full path)

Graph cross-check (`graphify query` on `FetchReport` consumers) adds three report consumers not in my first grep list: `scripts/audit_fetch_health.py` (`_audit_one`), `db/scan_health.py` (`record_scan`) and `workers/fullscan.py` (`_record_fetch_failure`, `_run_fullscan`), plus `jobs/job_monitor.py` (`_process_company`). They read `FetchReport` fields only, so they stay unaffected as long as the field names and `complete`/`shortfall` semantics do not change.

Starting point: the repo's `jobs/ats/workday.py` still has only the OLD planner (`_fetch_pages` / `_flatten_facets` / `_pick_split_facet` / `_collect`, trigger `total >= WORKDAY_FACET_SPLIT_AT`). The new planner (cost score, node union, window, search, board size) exists ONLY in the scratchpad prototype `sim12.py` (548 lines, threaded). Porting it is a rewrite of the list-fetch half of `workday.py`, not a patch.

**Changes (PROVEN by grep/read):**
| Area | What | Evidence |
|---|---|---|
| `jobs/ats/workday.py` | Replace `_fetch_pages`/`_collect`/`_pick_split_facet`; keep `_flatten_facets` (reusable), `_build_url`, `_build_domain`, `detect`, `fetch_job_detail`, `_normalize` (only the job_id lines 578-584 change for P1), `WORKDAY_HEADERS` | read lines 1-602 |
| `config.py` 125-132 | Remove `WORKDAY_FACET_SPLIT_AT`; `WORKDAY_SPLIT_FACETS` is replaced by the cost-score planner (facets are no longer an ordered list); add planner constants and the Accenture US config | grep: imported only by workday.py:7 |
| `jobs/ats/fetch_report.py` | Possibly a new note/field only; `TOTAL_FACET_SUM`, `STOP_PAGE_CAP`, `finalize` 5% rule stay | lines 34-72 |
| `docs/known_issues.md` 339-341, `docs/configuration.md` 351-354 | Reword/remove the removed settings | grep |
| `tests/test_workday_split.py` (160 lines) | Imports private `workday._flatten_facets` (112) and `workday._pick_split_facet` (123); tests assume the old threshold split. Must be rewritten for the new planner | grep |
| `tests/test_feeder_paging.py` 245-260 | Patches `workday.WORKDAY_PAGE_SIZE`; keep that name | grep |
| `tests/test_job_monitor.py` 536, 1395; `tests/test_ats_payload_contract.py` 57 | Import `workday`; expected to still pass, must be run | grep |

**Callers that must keep working unchanged (signature `fetch_jobs(slug_info, company, stop_check=None)`):**
- `workers/scan_worker.py:408` (adaptive, passes `stop_check` = `EarlyExitGate`; `accepts_stop_check` in `jobs/ats/registry.py:351` inspects the signature), `:410` plain.
- `workers/fullscan.py:1041`, `jobs/job_monitor.py:1000` (no gate).
- `jobs/serper.py:95` imports `_build_url`; `scripts/diagnose_atci_raw.py:19` imports `WORKDAY_HEADERS`; `scripts/test_accenture.py:51` calls `fetch_jobs`/`fetch_job_detail`. Keep these names.
- Result contract: list of normalized dicts with `job_id`, `job_url`, `_external_path`, `_slug`, `_wd`, `_path`, `_site` (fullscan.py:773/794 list the required keys) plus `FetchReport` via `attach`.

**Downstream of P1 (job_id change): traced 2026-11-23, see "Step 0 findings" B (the text below is the pre-trace note; the "re-queued for detail fetch" claim is corrected there: known jobs are blocked by the UNIQUE job_url):** `scan_worker.py:497-599` drops jobs without `job_id`, dedups on `job_id` in-cycle and in the Redis `adaptive_seen_key`; `db/schema.py` has `UNIQUE(company, job_id)` / `seen_job_ids`. Intel, Motorola, Wisconsin would get new ids, so their whole board looks new once (about 870 / 860 / 355 jobs) and would be re-queued for detail fetch. Must be traced and a migration/one-time plan agreed BEFORE P1 is deployed. P1 ships WITH the planner in one release (agreed 2026-11-23) from the planner.

**Risks specific to the port (design points to settle in the steps):**
1. `sim12.py` is threaded (`ThreadPoolExecutor`, `Pacer`, `MAXW`); production is sequential. Port as plain loops: no executors, no pacer. Keep the request budget (planned x 1.10 + 2 per slice) as a hard stop.
2. Adaptive early-exit gate (`stop_check`) vs the leaf planner: today the gate is applied per page and per slice (`gate.fresh()`). Rule AGREED 2026-11-23, see "Result ordering vs the early-exit gate" above (gate only on uncapped boards and on leaves of capped boards; never on a capped unsplit query, the probe, window or search).
3. Cap probe: VERIFIED live 2026-11-23 (scratchpad `probe_cap.py`, offsets 0 / 1980 / 2000 / 2020, one page each). On Target (capped, total 2000) offsets 2000 and 2020 return the SAME first jobs as offset 0 (a repeat of PAGE 1, not of the last page; the old comment at workday.py:123-124 "repeat the last page" is wrong). On Micron (total 2,889) and CVS (total 18,123) offsets 2000/2020 return different jobs (real deep paging, uncapped). BofA (total 1,980 today, was 1,991) returns 0 jobs past the end. So the probe = fetch offset `WORKDAY_RESULT_CAP` and compare it with page 1: a repeat = capped (as built: at least half of page 1's posting keys come back, not just the first). Only boards whose page-1 total is >= the cap need the probe. Caution: do not read `total` from a deep page (Target offset 1980 returned total 0 with 20 jobs); take it from page 1. Fix the stale comment when workday.py is rewritten.
4. A failed request mid-plan: `rep["failed"]` semantics must stay (report not complete, no silent short result). `fetch_json_post` cf-429 handling was read 2026-11-23, see "Step 0 findings" under Open items (PROVEN: it does not tell a Cloudflare challenge from a rate limit).
5. Accenture US filter: first-page descriptor lookup adds 1 request; a missing "United States of America" value must give a not-complete report, never an unfiltered 39k fetch.
6. Memory/CPU: one `dict` per job keyed by `_job_key`; Target 14k and Accenture 39k are fine in memory (the same shape as today).

## Implementation steps, earlier draft (superseded by "Implementation steps FINAL" at the end of this file; kept for the step wording)

0. DONE 2026-11-23 (read only): `fetch_json_post` cf 429 handling and the P1 new-job path are traced; findings under "Step 0 findings". Decision from it: add the `cf-mitigated` short-circuit in `fetch_json_post` (own commit, with a test of the header case and a plain-429 case), before the planner port.
1. `config.py`: add planner constants (FLOOR 0.9, MAXSHARE 0.9, TOL 0.02, GAP_PEN 20, WINDOW_MAX 2, search term length 4 / chunk 10 pages / min-new 5% / idle 3, budget factor 1.10, Accenture US config); remove `WORKDAY_FACET_SPLIT_AT` and `WORKDAY_SPLIT_FACETS` (all values env-overridable, no hard-coded numbers in workday.py).
2. `workday.py` P2: per-tenant yes/no cap probe (offset at `WORKDAY_RESULT_CAP` vs offset 0), one per board, cached for the scan; uncapped boards page flat (BofA/Micron/CVS) with no facets.
3. `workday.py` planner: facet candidates, `board_size`, `score`, `choose`, iterative work list producing leaves; sequential `fetch_leaves`; leaf mismatch recorded.
4. `workday.py` recovery: node union check (deepest first), direct window for nodes <= WINDOW_MAX x CAP, `search_node` last and only when the gap is above tolerance.
5. `workday.py` report: `FetchReport` fields (reported_total = board size or filtered total, `total_source`, note listing shortfall / nodes still short); gate integration per the agreed answer to risk 2; delete the old `_collect` path.
6. Accenture US filter wired into step 3 (`applied={locationCountry:[id]}`, `reported_total` = filtered total, fall back to the planner inside the filter if the US slice is capped).
7. Tests: rewrite `tests/test_workday_split.py` with a fake `fetch_json_post` board model covering: uncapped >2000 board pages flat, capped board splits by lowest score, node short -> window -> search order, search skipped when the gap is within tolerance, Accenture US filter and missing-value case, failed page => not complete, early-exit gate. Run `test_feeder_paging`, `test_fetch_report`, `test_job_monitor`, `test_ats_payload_contract`, `test_scan_health_db`, `test_health_verdict`.
8. Live check read-only (dev PC, sequential): Target, BofA, Accenture US, one small board; compare distinct vs reported and request counts with the simulator figures.
9. P1 id rule in `_normalize` (workday.py ~578-584): part of the SAME release as the planner (AGREED 2026-11-23: ship everything together; commits may stay separate per step but the VM deploy is one). Decisions: no migration of old `job_id` rows; no clearing of bloom/`adaptive_seen` and no one-time handling (the first scans after deploy read the 3 boards fully and the DB check blocks known URLs); no VM count of hidden jobs (not needed, every job is fetched with the correct id from now on).
10. Docs: `docs/known_issues.md`, `docs/configuration.md`, codebase map, `graphify update .`; commit authored as Rutvij Mavani only, no Co-Authored-By; VM deploy and verify.
- Deferred, separate changes: P5 as a COMMON cross-ATS outage mechanism (user decision 2026-11-23, design later, not Workday-specific). (P6 is no longer deferred: it is in scope, see the FINAL steps.)

## Blast radius addendum (checked 2026-11-23, read only; grep + file reads)

Covers what the 2026-11-18 section above did not: the `cf-mitigated` short-circuit (step 0) and P6 (bare host, `"wd": ""`).

### A. `cf-mitigated` short-circuit in `fetch_json_post` (jobs/ats/base.py:137-228)
- Callers (PROVEN by grep): only `jobs/ats/workday.py:76` (`detect`, `track=False`) and `:193` (`_fetch_pages`), plus the diagnostic `scripts/diagnose_atci_raw.py`. No other platform uses the POST helper, so the change cannot affect them. (`fetch_json`, the GET helper, is separate and untouched.)
- Must keep: the 429 is still recorded once (`_record(platform, 429, ...)`) and `_check_rate_limit_alert(platform)` still runs, otherwise the rate-limit trend and alert lose the Cloudflare challenges. Only the sleep and the retry are skipped, and `backoff_s` recorded for that response must be 0 (no sleep happened).
- TEST TRAP (PROVEN): `tests/test_rate_limit_trend.py:38-43` builds the response with `mock.Mock()`, so `resp.headers.get("cf-mitigated")` returns a truthy Mock and `test_429_recorded_once_with_backoff_and_alert_checked` (expects `[429, 200]`, backoff 60) would wrongly take the short-circuit. The check must require a real string value (`isinstance(value, str) and value`). Add one test with the header and keep the existing plain-429 test unchanged.
- Other tests that patch `fetch_json_post` at the workday module (`test_workday_split.py`, `test_feeder_paging.py:250/261`, `test_job_monitor.py:551-645`) are unaffected by this step.

### B. P6: places a bare host (`"wd": ""`) breaks that the 2026-11-23 trace did NOT list (PROVEN by reading the guards)
The first trace looked for places that FORMAT the host. This pass looked for places that TEST `wd` / `_wd` for truthiness. All of these treat `""` as "missing" today, so a bare-host Workday company would be rejected or silently skipped there:

| # | Place | What it does with an empty `_wd` today | Needed change |
|---|---|---|---|
| 1 | `workers/scan_worker.py:731-737` (`_build_detail_payload` forward loop, truthiness) and `:747-760` (`_REQUIRED`, `not payload.get(k)`) | drops `_wd`, then RAISES `ValueError` ("detail payload missing required keys") for every job of that company | forward `_wd` when the key is present and not None; drop `_wd` from the truthiness check (presence check) |
| 2 | `workers/fullscan.py:780-785` and `:793-806` | same two blocks, same ValueError | same change, both tiers must stay identical (the code comment at 781 says so) |
| 3 | `jobs/ats/registry.py:445-451` (`should_fetch_detail`, workday branch) | `job.get("_wd")` false, so detail fetch is never attempted: jobs are saved without location/description | presence check for `_wd` |
| 4 | `workers/detail_worker.py:429-431` (`_REQUIRED_DETAIL_KEYS`) and `:663-679` | logs an ERROR "MISSING required keys" and pushes the job to the dead-letter queue | presence check for `_wd` |
| 5 | `jobs/ats/workday.py:341` (`fetch_job_detail` guard `not all([...])`) | returns the job unenriched, no request | presence check for `wd` (already listed in 5c) |
| 6 | `scripts/purge_stale_detail_payloads.py:44,70` | treats `_wd == ''` as a stale payload and would DELETE a valid bare-host payload | exempt `_wd` from the emptiness test |
| 7 | `workers/http_client.py:484-485` and `workers/scheduler.py:1977-1978` (concurrency key) | falls back to `workday_default`; no crash | no change needed; bare-host companies share the `workday_default` concurrency bucket (accepted, note only) |
| 8 | `scripts/seed_test_companies.py`, `scripts/test_e2e.py`, `scripts/test_accenture.py`, `scripts/diagnose_*` | only format/print `wd`; diagnostics break on a bare slug (`diagnose_atci_raw.py:46,87,122`) | update the two diagnostics that format the host with the shared helper; others ignore |

- **DECIDED 2026-11-23 (user): PRESENCE CHECK.** `"wd": ""` stays; `_wd` / `wd` counts as present when the key exists (value may be empty); a MISSING key is still an error. One shared predicate in the Workday module is used by table rows 1-6. The marker alternative (`"wd": "-"`) is REJECTED. Rationale below is kept for reference.
- Rationale (originally a decision point): rows 1-5 mean the empty string must be treated as PRESENT for `_wd` only. Recommended: one shared predicate in the Workday module (e.g. "slug_info has the key `wd`, value may be empty") used by rows 1-6, instead of repeating `is not None` in six files. Alternative (rejected unless the user prefers it): keep the truthiness guards and store a non-empty marker for the bare host (e.g. `"wd": "-"`), which avoids touching rows 1-6 but needs the URL builder to translate the marker, and a marker is easy to leak into URLs.
- Existing queued detail payloads and stored job rows all have a non-empty `_wd`, so they are unaffected. Nothing is stored with an empty `_wd` until a bare slug is saved, which is why the ORDER matters (see FINAL steps: guards before detection).
- `scripts/test_e2e.py` and `scripts/test_accenture.py` reference Workday but are manual scripts, not part of the test run.

### C. Tests touched by P6 (PROVEN by grep)
- `tests/test_ats_payload_contract.py:260-266` (`test_workday_guard_fires_missing_wd`: asserts `_wd=""` fires the guard) must change: `_wd=""` becomes valid, a MISSING `_wd` key still fires. Lines 108-132, 183, 218-222, 254-300, 439, 483-485 read `_wd` and keep passing with `wd1`.
- `tests/test_detail_worker_contracts.py` (5 `_wd` uses): re-run, expected to need one new case (empty `_wd` is not "missing").
- `tests/test_company_ats_admin.py:40-41` and `tests/test_override_validation.py:11,76`: add a case where `{"slug":"nxp","wd":"","path":"..."}` validates, and `{"slug":"nxp","path":"..."}` (no `wd` key) is still rejected for hand-written slugs.
- New parser tests for NXP-style bare URLs: `match_ats_pattern` (tests that cover `myworkdayjobs`: `test_ats_discovery.py`, `test_careers_url_check.py`, `test_job_scraper.py`, `test_job_monitor.py`, `test_detail_worker_contracts.py`). Add to the existing patterns test module, not a new file.
- `tests/test_workday_split.py` is rewritten anyway for the planner.

### D. Overall risk ranking
1. HIGH: the planner port (rewrite of the list-fetch half of `workday.py`, all Workday companies, every scan). Mitigation: sequential, request budget as a hard stop, fullscan never gated, live check on 4 boards before deploy.
2. MEDIUM: P1 job_id rule (Intel/Motorola/Wisconsin, about 870/860/355 jobs read again once; DB blocks known URLs). Already settled.
3. MEDIUM: P6 truthiness guards (rows 1-6 above): a miss means silent no-detail or per-job ValueError for ONLY bare-host companies, which today is zero companies. Blast radius of a bug is limited to companies that get a bare slug.
4. LOW: `cf-mitigated` short-circuit (one caller family, tested).
5. LOW: config constant removal (`WORKDAY_FACET_SPLIT_AT`, `WORKDAY_SPLIT_FACETS` imported only by workday.py) and docs.

## Implementation steps FINAL (2026-11-23; NOT started; wait for the user's go; each step is its own commit and the related tests run after it; ONE VM deploy at the end)

Rule for every step: after code changes run `graphify update .` (full path `C:\Users\rutvi\AppData\Roaming\Python\Python313\Scripts\graphify.exe`), update the codebase map memory, commits authored as Rutvij Mavani only with no Co-Authored-By.

**Group 1: shared plumbing (no behaviour change for existing companies)**
1. `jobs/ats/base.py` `fetch_json_post`: `cf-mitigated` short-circuit (real string header only; record 429 once with backoff 0; run the alert check; return None; no sleep, no retry). Tests: new header case; `tests/test_rate_limit_trend.py` unchanged and green.
2. `config.py`: add planner constants and the Accenture US config (all env-overridable); remove `WORKDAY_FACET_SPLIT_AT` and `WORKDAY_SPLIT_FACETS` together with their import in `workday.py:7` (same commit as step 5, because `workday.py` still uses them until then).

**Group 2: P6 bare host (can ship and be tested independently of the planner)**
3. Workday host helper in `jobs/ats/workday.py` (one function: slug_info to host, `wd == ""` means bare, `myworkdaysite` unchanged) plus the presence predicate for `wd`/`_wd`. `_build_url`, `_build_domain`, `fetch_job_detail` guard (:341) and URL (:352) use them. `detect()` (:67-94) stays as is for auto-detect (it only tries `wdN` variants; adding a bare variant is OPTIONAL and not part of this scope).
4. Guards that must treat empty `wd` as present (table B rows 1-6): `scan_worker._build_detail_payload`, `fullscan` equivalent, `registry.should_fetch_detail`, `detail_worker._REQUIRED_DETAIL_KEYS` and its audit, `purge_stale_detail_payloads.py`. Tests: `test_ats_payload_contract.py:260` rewritten, new empty-`_wd` cases in `test_detail_worker_contracts.py`.
5. Validation: `registry.SLUG_REQUIRED_KEYS["workday"]` stays `("slug","wd")` but `db/company_ats_admin.validate_platform_slug` (:59-60) accepts an empty string for `wd` on workday only (key must exist, value may be empty); `registry.parse_slug` (:412) and `serper.py:170-171` keep defaulting a MISSING key but never an empty one. `enrich_ats_companies.py:244` and `detection_report.py:333`, `diagnose_atci_raw.py:46,87,122` use the helper. Tests: `test_company_ats_admin.py`, `test_override_validation.py`.
6. Detection parsing: `jobs/ats/patterns.py:99-120` accepts `{tenant}.myworkdayjobs.com` with an optional `.wdN` (aggregator hosts excluded), yields `"wd": ""` for the bare host; same rule in `career_detector.py:278` (Phase 7) and `build_ats_slug_list.py:518-548` (own branch: it counts host labels and requires `wdN`); `scripts/poc_ats_enum.py` last and only if cheap. Check `careers_url_check._tenant_matches` with a bare host. Tests: NXP-style URLs through `match_ats_pattern` in the existing pattern tests; one test per entry point that has a test module (prospective form, Discover job-URL, Phase 6 `career_page`).
7. NXP data fix (after step 6 is deployed, NOT before): re-run detection for the NXP domain or edit its slug once in Discover; confirm the first scan returns jobs and a detail fetch works (this is the end-to-end check for rows 1-5).

**Group 3: the planner (HIGH risk; steps 8-13 stay one release with P1)**
8. `workday.py` P2: per-tenant yes/no cap probe (offset `WORKDAY_RESULT_CAP` vs offset 0, capped when at least half of page 1's posting keys repeat; only when page-1 total >= cap; total taken from page 1); uncapped boards page flat; fix the stale comment at workday.py:123-124.
9. Planner: facet candidates, `board_size`, `score`, `choose`, iterative work list producing leaves, sequential `fetch_leaves`, request budget (planned x 1.10 + 2 per slice) as a hard stop.
10. Recovery: node union check (deepest first), direct window for nodes <= WINDOW_MAX x CAP, `search_node` last and only when the gap is above tolerance.
11. Report and gate: `FetchReport` fields (`reported_total`, `total_source`, note), gate only on uncapped boards and capped-board leaves, never on the unsplit capped query/probe/window/search; an early-exited leaf is credited only for the rows it never requested, and other leaves' gaps are still recovered (union/window/search are not skipped); delete the old `_collect` path.
12. Accenture US filter inside the planner (first-page descriptor lookup; a missing "United States of America" value gives a not-complete report, never an unfiltered fetch).
13. P1 job_id rule in `_normalize` (done: `_job_req_id`; do not add it again). No migration, no clearing.
14. Tests: rewrite `tests/test_workday_split.py` (fake board model: uncapped flat, capped split, union to window to search order, search skipped inside tolerance, Accenture US and missing value, failed page not complete, gate). Run `test_feeder_paging`, `test_fetch_report`, `test_job_monitor`, `test_ats_payload_contract`, `test_scan_health_db`, `test_health_verdict`, `test_rate_limit_trend`.
15. Live read-only check (dev PC, sequential): Target, BofA, Accenture US, one small board; compare distinct vs reported and request counts with the simulator. NXP is checked after step 17 (its data fix, step 7, needs the deploy).

**Group 4: close-out**
16. Docs: `docs/known_issues.md` 339-341, `docs/configuration.md` 351-354, codebase map; before deploy run `scripts/early_exit_miss_rate.py` for Workday as the baseline.
17. One VM deploy (guards and parser before the NXP data fix, planner and P1 together); afterwards watch `early_exit_missed` for `workday` in the weekly digest.
    - After the deploy, do the step 7 NXP data fix, then the NXP live check (distinct vs reported, one detail fetch).
    - After that deploy, run `bash setup_cron.sh` once on the VM. The first rollout is executed by the `deploy.sh` already running there (it does not have the "`setup_cron.sh` changed" check), and a later deploy with nothing new to pull has no pending flag, so the changed `setup_cron.sh` would not be applied.
    - Athena bare-host discovery is forward-only: crawls already in `scanned_crawls` are not queried again, so the new query first runs on the next new crawl. Optional rescan: delete the wanted crawls' rows from `scanned_crawls` in `data/ats_discovery.db`, then run `build_ats_slug_list.py` (any crawl is safe to rescan: `last_seen_crawl` only moves forward).

Not in this change: P5 common outage mechanism; section 6 slug/ATS verification for all platforms; `myworkdaysite` parsing (Fidelity, Snap); Netflix 0-jobs-as-ok.
