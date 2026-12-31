import json
import os
from dotenv import load_dotenv

load_dotenv()

EMAIL = os.getenv("GMAIL_EMAIL")
APP_PASSWORD = os.getenv("GMAIL_APP_PASSWORD")

RESUME_PATH = "Resume.pdf"


# MAX_EMAIL_COUNT = 3
# JOB_TEXT_LIMIT = 4000

SEND_WINDOW_START    = 9     # 9:00 AM
SEND_WINDOW_END      = 11    # 11:00 AM preferred end
GRACE_PERIOD_HOURS   = 1     # hard cutoff at 12:00 PM
SEND_TIMEZONE        = "America/New_York"
SEND_INTERVAL_DAYS   = 7

# ─────────────────────────────────────────
# CAREERSHIFT QUOTA SETTINGS
# ─────────────────────────────────────────
MAX_CONTACTS_HARD_CAP = 3    # maximum recruiters to find per company
MAX_RECRUITERS_PER_APPLICATION = 3  # max recruiters linked per application

# ─────────────────────────────────────────
# QUOTA HEALTH MONITOR SETTINGS
# ─────────────────────────────────────────
QUOTA_UNDERUTILIZED_THRESHOLD = 0.40   # alert if using < 40% of daily limit
QUOTA_EXHAUSTED_THRESHOLD     = 0      # alert if remaining = 0
QUOTA_ALERT_CONSECUTIVE_DAYS  = 3      # consecutive days to trigger alert

# ─────────────────────────────────────────
# LOG FILE RETENTION (days)
# ─────────────────────────────────────────
# Daily command logs (monitor, outreach, sync, verify_filled …)
LOG_RETENTION_DAILY_DAYS   = 14

# Monthly command logs (monthly, enrich, build_ats_slug_list)
# 35 days = 1 month + 4-day buffer so the next month's log is always
# written before the previous month's is deleted.
LOG_RETENTION_MONTHLY_DAYS = 35

# Worker process logs (domain_enrichment_worker, discover_h1b_ats_worker)
# 30 days — longer than daily because staleness cycle is 90 days and regression
# comparisons need a few weeks of history across sporadic runs.
LOG_RETENTION_WORKER_DAYS  = 30

# ─────────────────────────────────────────
# DATA RETENTION SETTINGS (days)
# ─────────────────────────────────────────
RETENTION_OUTREACH_SENT        = 30
RETENTION_OUTREACH_PENDING     = 30
RETENTION_OUTREACH_FAILED      = 30
RETENTION_AI_CACHE             = 21
RETENTION_JOB_CACHE            = 21
RETENTION_MODEL_USAGE          = 21
RETENTION_CAREERSHIFT_QUOTA    = 30
RETENTION_QUOTA_ALERTS         = 30
RETENTION_MONITOR_STATS        = 60
RETENTION_VERIFY_FILLED_STATS  = 60
APPLICATION_AUTO_CLOSE_DAYS    = 60
RETENTION_COVERAGE_STATS       = 60
RETENTION_API_HEALTH           = 60
RETENTION_PIPELINE_ALERTS      = 30
RETENTION_SCAN_HEALTH_DAYS     = int(os.getenv("RETENTION_SCAN_HEALTH_DAYS", "90"))  # scan_health — one row per scan, history checks need weeks
DIAGNOSTICS_AUTO_RESOLVED_DAYS = 60
RETENTION_WORKER_SCALING_EVENTS_DAYS = int(os.getenv("RETENTION_WORKER_SCALING_EVENTS_DAYS", "90"))  # worker_scaling_events — crash/outage/canary/ceiling events
RETENTION_ADAPTIVE_POLL_METRICS_DAYS = int(os.getenv("RETENTION_ADAPTIVE_POLL_METRICS_DAYS", "90"))  # adaptive_poll_metrics — covers the 14-day score window + 7-day backfill
RETENTION_ATS_SWITCH_DAYS = int(os.getenv("RETENTION_ATS_SWITCH_DAYS", "90"))  # ats_switch applied/unusable rows (docs/redetect-safe-switch-design.md)
# Platforms whose job_postings.posted_at carries a real time of day (not a date or
# a relative "N days ago"), so created_at - posted_at can fill the 1h/4h/24h
# detection buckets. Verified in jobs/ats/<platform>.py 2026-11-07; confirm on the
# VM with the posted_at/timed query in docs/adaptive-metrics-snapshot-design.md.
ADAPTIVE_TIMED_POSTED_AT_PLATFORMS = tuple(
    p.strip() for p in os.getenv(
        "ADAPTIVE_TIMED_POSTED_AT_PLATFORMS",
        "eightfold,lever,greenhouse,ashby,smartrecruiters,jibe",
    ).split(",") if p.strip()
)
# Snapshot backfills at most this many missed days per run.
ADAPTIVE_SNAPSHOT_BACKFILL_DAYS = int(os.getenv("ADAPTIVE_SNAPSHOT_BACKFILL_DAYS", "7"))
# A job counts as a likely early-exit miss when a fullscan inserted it and it was
# posted more than this many hours before the insert (same default as
# scripts/early_exit_miss_rate.py).
ADAPTIVE_MISS_LAG_HOURS = int(os.getenv("ADAPTIVE_MISS_LAG_HOURS", "36"))
RETENTION_CUSTOM_ATS_DIAGNOSTIC= 30
RETENTION_ENRICHMENT_METRICS_DAYS = 90  # h1b_enrichment_metrics — keep longer than monitor_stats
RETENTION_EXTERNAL_API_HEALTH  = 60     # external_api_health — matches RETENTION_API_HEALTH (same shape/cadence)
VERIFY_TASK_QUEUE_CAP          = 200    # max concurrent+queued background verify/enrich tasks

# scripts/audit_fetch_health.py — read-only live audit for silently under-fetched companies
AUDIT_WORKERS               = int(os.getenv("AUDIT_WORKERS", "4"))                # parallel companies
AUDIT_DROPPED_RATIO         = float(os.getenv("AUDIT_DROPPED_RATIO", "0.2"))      # flag when >= this share of raw jobs lack job_url/job_id
AUDIT_ROUND_COUNTS          = os.getenv("AUDIT_ROUND_COUNTS", "10,20,25,50,100")  # raw counts that look like one full page
AUDIT_STORED_FETCHED_RATIO  = float(os.getenv("AUDIT_STORED_FETCHED_RATIO", "0.5"))  # flag when title-matched < this share of stored open jobs
AUDIT_STORED_MIN_OPEN       = int(os.getenv("AUDIT_STORED_MIN_OPEN", "5"))        # ...and stored open jobs >= this
AUDIT_BIG_EMPLOYER_PETITIONS = int(os.getenv("AUDIT_BIG_EMPLOYER_PETITIONS", "100"))  # "big employer" = at least this many H1B petitions
AUDIT_BIG_EMPLOYER_MAX_RAW  = int(os.getenv("AUDIT_BIG_EMPLOYER_MAX_RAW", "20"))  # ...yet fetched fewer raw jobs than this
AUDIT_NO_NEW_DAYS           = int(os.getenv("AUDIT_NO_NEW_DAYS", "30"))          # window for "no new job stored"
AUDIT_NO_NEW_MIN_RAW        = int(os.getenv("AUDIT_NO_NEW_MIN_RAW", "100"))      # only flag no-new-jobs for boards at least this large
AUDIT_CEILING_RETRIES       = int(os.getenv("AUDIT_CEILING_RETRIES", "5"))       # retries when the platform concurrency ceiling is hit
AUDIT_CEILING_WAIT_S        = float(os.getenv("AUDIT_CEILING_WAIT_S", "5"))      # wait between ceiling retries

# Company health verdict (jobs/health_verdict.py, db/company_health.py) — fullscan rows of scan_health only
HEALTH_Z                    = float(os.getenv("HEALTH_Z", "3"))                  # a count is suspect when it is this many spreads below the company's median
HEALTH_MIN_HISTORY          = int(os.getenv("HEALTH_MIN_HISTORY", "4"))          # good fullscans a company needs before its own band is trusted
HEALTH_BASELINE_SCANS       = int(os.getenv("HEALTH_BASELINE_SCANS", "8"))       # good fullscans (before the latest) that form the baseline
HEALTH_FAILING_CONSECUTIVE  = int(os.getenv("HEALTH_FAILING_CONSECUTIVE", "2"))  # consecutive bad fullscans that turn suspect into failing
HEALTH_UNVERIFIED_WINDOW_DAYS = int(os.getenv("HEALTH_UNVERIFIED_WINDOW_DAYS", "3"))  # a board counts as "no reported total" only if its latest fullscan row is this recent (drops disabled companies)
HEALTH_PEER_PERCENTILE      = float(os.getenv("HEALTH_PEER_PERCENTILE", "90"))   # cold start: percentile of same-platform relative spreads used as the band
HEALTH_MIN_PEERS            = int(os.getenv("HEALTH_MIN_PEERS", "5"))            # companies with their own band a platform needs before peers are trusted
HEALTH_DIGEST_MAX_LISTED    = int(os.getenv("HEALTH_DIGEST_MAX_LISTED", "10"))   # problem companies listed in the digest email body (the PDF lists all)

# scripts/probe_feeder_totals.py — read-only probe of the total/paging fields each ATS exposes
PROBE_MAX_CALLS             = int(os.getenv("PROBE_MAX_CALLS", "4"))             # responses recorded per company before the fetch is aborted
PROBE_MAX_SCALARS           = int(os.getenv("PROBE_MAX_SCALARS", "60"))          # scalar fields kept per recorded JSON response
MCLOUD_API_BASE             = os.getenv("MCLOUD_API_BASE", "https://jobsapi-google.m-cloud.io/api/job/search")  # m-cloud (Google Talent Solution wrapper) search endpoint
MCLOUD_PAGE_SIZE            = int(os.getenv("MCLOUD_PAGE_SIZE", "100"))          # rows per m-cloud search call
MCLOUD_MAX_PAGES            = int(os.getenv("MCLOUD_MAX_PAGES", "100"))          # page cap per employer in the probe
MCLOUD_PROBE_WORKERS        = int(os.getenv("MCLOUD_PROBE_WORKERS", "8"))        # parallel career-page scans in the m-cloud/Taleo probe
MCLOUD_PROBE_TIMEOUT        = int(os.getenv("MCLOUD_PROBE_TIMEOUT", "20"))       # seconds per HTTP call in the m-cloud/Taleo probe
MCLOUD_PROBE_MAX_LINKS      = int(os.getenv("MCLOUD_PROBE_MAX_LINKS", "6"))      # same-host job/career links followed one level deep per company

# jobs/ats/fetch_report.py — a fetch counts as complete when distinct jobs >= reported total less this tolerance
FETCH_TOLERANCE_PCT         = float(os.getenv("FETCH_TOLERANCE_PCT", "5"))       # % under the ATS-claimed total still accepted as complete
FETCH_SERVER_SHORT_MIN_PCT  = float(os.getenv("FETCH_SERVER_SHORT_MIN_PCT", "50"))  # advisory totals (Taleo): a clean end this far under the total is the server's doing; further under is suspect

# jobs/ats/workday.py — Workday caps each search at WORKDAY_RESULT_CAP results regardless of the real board size
WORKDAY_PAGE_SIZE           = int(os.getenv("WORKDAY_PAGE_SIZE", "20"))          # Workday rejects larger limits
WORKDAY_RESULT_CAP          = int(os.getenv("WORKDAY_RESULT_CAP", "2000"))       # observed hard ceiling of `total` (Nvidia, T-Mobile)
# Workday partial-fetch planner (docs/workday-partial-fetch-design.md)
WORKDAY_FACET_SUM_TOL       = float(os.getenv("WORKDAY_FACET_SUM_TOL", "0.02"))    # facet sums within this fraction of each other agree on the board size
WORKDAY_FACET_FLOOR         = float(os.getenv("WORKDAY_FACET_FLOOR", "0.9"))       # a facet must cover at least this share of its slice
WORKDAY_FACET_MAXSHARE      = float(os.getenv("WORKDAY_FACET_MAXSHARE", "0.9"))    # prefer facets whose biggest value is at most this share of the slice
WORKDAY_GAP_PENALTY         = float(os.getenv("WORKDAY_GAP_PENALTY", "20"))        # score: a job the facet would miss costs as much as this many requests
WORKDAY_PLAN_MAX_DEPTH      = int(os.getenv("WORKDAY_PLAN_MAX_DEPTH", "5"))        # deepest facet nesting the planner will split
WORKDAY_GAP_TOL             = float(os.getenv("WORKDAY_GAP_TOL", "0.005"))         # node-level gap (fraction) still treated as complete
WORKDAY_GAP_MIN             = int(os.getenv("WORKDAY_GAP_MIN", "10"))              # node-level gap (jobs) always tolerated
WORKDAY_WINDOW_MAX          = int(os.getenv("WORKDAY_WINDOW_MAX", "2"))            # direct window only for nodes up to this many x WORKDAY_RESULT_CAP
WORKDAY_SEARCH_CHUNK_PAGES  = int(os.getenv("WORKDAY_SEARCH_CHUNK_PAGES", "10"))   # pages per searchText chunk (x WORKDAY_PAGE_SIZE rows)
WORKDAY_SEARCH_MIN_NEW      = float(os.getenv("WORKDAY_SEARCH_MIN_NEW", "0.05"))   # stop a search term when a chunk adds under this share of new jobs
WORKDAY_SEARCH_IDLE_TERMS   = int(os.getenv("WORKDAY_SEARCH_IDLE_TERMS", "3"))     # stop a node after this many search terms in a row add nothing
WORKDAY_SEARCH_TERM_MIN_LEN = int(os.getenv("WORKDAY_SEARCH_TERM_MIN_LEN", "4"))   # shortest title word used as a search term
WORKDAY_SEARCH_STOPWORDS    = frozenset(os.getenv("WORKDAY_SEARCH_STOPWORDS", "and,the,for,with,of,in,to,at,a,an,senior,junior,lead,manager,analyst,specialist,associate,new").split(","))  # title words never used as search terms
WORKDAY_BUDGET_SLACK        = float(os.getenv("WORKDAY_BUDGET_SLACK", "0.10"))     # request budget = planned x (1 + this) + WORKDAY_BUDGET_PAD per slice; hard stop
WORKDAY_BUDGET_PAD          = int(os.getenv("WORKDAY_BUDGET_PAD", "2"))            # extra requests per slice in the request budget
# Accenture reports ~40k jobs but only US jobs are kept: fetch the US country facet only (tenant slug -> facet name, descriptor)
WORKDAY_COUNTRY_FILTER_TENANT     = os.getenv("WORKDAY_COUNTRY_FILTER_TENANT", "accenture")                    # Workday tenant slug that gets the filter
WORKDAY_COUNTRY_FILTER_FACET      = os.getenv("WORKDAY_COUNTRY_FILTER_FACET", "locationCountry")               # facet id used in appliedFacets
WORKDAY_COUNTRY_FILTER_DESCRIPTOR = os.getenv("WORKDAY_COUNTRY_FILTER_DESCRIPTOR", "United States of America")  # facet value looked up on page 1

# jobs/ats/jibe.py — page-count safety cap (loop normally ends at totalCount; this only bounds a runaway feed)
JIBE_MAX_PAGES              = int(os.getenv("JIBE_MAX_PAGES", "200"))            # x 100 per page = 20,000 jobs

# jobs/ats/oracle_hcm.py — offset paging, 200 rows/page, stops at items[0].TotalJobsCount
ORACLE_HCM_MAX_PAGES        = int(os.getenv("ORACLE_HCM_MAX_PAGES", "100"))      # x 200 per page = 20,000 jobs; hitting it = incomplete

# jobs/ats/eightfold.py — offset paging, the server returns ~10 rows/page whatever num= says
EIGHTFOLD_MAX_PAGES         = int(os.getenv("EIGHTFOLD_MAX_PAGES", "5000"))      # x ~10 per page = ~50,000 jobs (Starbucks ~21,500 today); hitting it = incomplete

# jobs/ats/paradox.py — Paradox (Olivia) careers sites: /jobs/page/N HTML with an embedded __PRELOAD_STATE__ JSON
PARADOX_PAGE_SIZE           = int(os.getenv("PARADOX_PAGE_SIZE", "100"))         # honored only for 50/100 (FedEx); other values silently fall back to 25
PARADOX_MAX_PAGES           = int(os.getenv("PARADOX_MAX_PAGES", "200"))         # x 100 per page = 20,000 jobs (FedEx ~4,650 = 47 pages); hitting it = incomplete
PARADOX_TIME_BUDGET_S       = int(os.getenv("PARADOX_TIME_BUDGET_S", "900"))     # wall-clock ceiling on one listing crawl (FedEx ~230s); exceeding it = incomplete (page_cap)
PARADOX_REQUEST_TIMEOUT_S   = int(os.getenv("PARADOX_REQUEST_TIMEOUT_S", "30"))  # per-request read timeout (pages are ~500 KB)
PARADOX_PAGE_RETRIES        = int(os.getenv("PARADOX_PAGE_RETRIES", "2"))        # extra tries per page (fresh warmed session each) before the crawl fails
PARADOX_RETRY_WAIT_S        = float(os.getenv("PARADOX_RETRY_WAIT_S", "2"))      # pause x attempt number before re-warming and retrying a failed page
PARADOX_IMPERSONATE        = os.getenv("PARADOX_IMPERSONATE", "chrome146")      # curl_cffi browser profile; empty = plain requests only

# jobs/ats/jobvite.py — unfiltered /search?p=N paging (50 rows/page) + XML-feed completeness check
JOBVITE_MAX_PAGES             = int(os.getenv("JOBVITE_MAX_PAGES", "200"))            # x 50 per page = 10,000 jobs; hitting it = incomplete
JOBVITE_FEED_VERIFY_INTERVAL_H = int(os.getenv("JOBVITE_FEED_VERIFY_INTERVAL_H", "24"))  # feed cross-check at most once per company per N hours (Redis gate)
JOBVITE_FEED_MAX_ATTEMPTS     = int(os.getenv("JOBVITE_FEED_MAX_ATTEMPTS", "3"))      # tries per feed/redirect request when the server answers 429
JOBVITE_FEED_DEFAULT_WAIT_S   = int(os.getenv("JOBVITE_FEED_DEFAULT_WAIT_S", "30"))   # wait after a 429 that carries no Retry-After (observed server value: 30)
JOBVITE_FEED_MAX_WAIT_S       = int(os.getenv("JOBVITE_FEED_MAX_WAIT_S", "120"))      # ceiling on a server-supplied Retry-After so one request cannot stall a worker
JOBVITE_FEED_TIMEOUT_S        = int(os.getenv("JOBVITE_FEED_TIMEOUT_S", "120"))       # read timeout; feeds run 25 KB – 6.6 MB
JOBVITE_FEED_TRACE_MAX        = int(os.getenv("JOBVITE_FEED_TRACE_MAX", "300"))       # max feed-only jobs traced (redirect lookup) per check; the rest = unresolved
JOBVITE_FEED_TRACE_BUDGET_S   = int(os.getenv("JOBVITE_FEED_TRACE_BUDGET_S", "600"))  # wall-clock ceiling on the feed-only trace loop; remaining ids = unresolved

# ─────────────────────────────────────────
# Companies known to use fully custom ATS — skip Serper entirely
# These will never appear on Workday/Oracle/Greenhouse/Lever/Ashby
KNOWN_CUSTOM_ATS = {
    "Amazon",           # jobs.amazon.com
    "Apple",            # jobs.apple.com
    "Google",           # careers.google.com
    "Meta",             # metacareers.com
    "Microsoft",        # careers.microsoft.com
    "Netflix",          # jobs.netflix.com (custom)
    "Uber",             # uber.com/careers (custom)
    "Lyft",             # lyft.com/careers (custom)
    "Twitter",          # careers.twitter.com
    "X",                # same as Twitter
}

# SERPER.DEV SEARCH API (used for Workday + Oracle detection only)
SERPER_API_KEY        = os.getenv("SERPER_API_KEY", "")
SERPER_API_URL        = "https://google.serper.dev/search"
SERPER_TOTAL_LIMIT    = 2500  # total free credits on signup
SERPER_LOW_CREDIT_THRESHOLD = 50  # send email alert when below this
DETECT_ATS_BATCH_SIZE = 10    # companies per --detect-ats --batch run

# GOOGLE CUSTOM SEARCH ENGINE (PSE) — kept for CX reference
GOOGLE_CX             = os.getenv("GOOGLE_CX", "")

# GOOGLE SHEETS INTEGRATION
# ─────────────────────────────────────────
GOOGLE_SHEET_ID = os.getenv("GOOGLE_SHEET_ID")

# ─────────────────────────────────────────
# RECRUITER VALIDATION SETTINGS
# ─────────────────────────────────────────
CAREERSHIFT_SAMPLE_SIZE       = 10   # cards per batch
CAREERSHIFT_HIGH_CONFIDENCE   = 90   # skip remaining HR terms
CAREERSHIFT_MEDIUM_CONFIDENCE = 70   # continue to next HR term
CAREERSHIFT_MAX_PROFILES      = 3    # hard cap — never visit more than this
CAREERSHIFT_UI_CAPTURE_DIR    = os.getenv("CAREERSHIFT_UI_CAPTURE_DIR", "data/cs_ui")  # selftest screenshots/HTML
CAREERSHIFT_LOGIN_URL         = os.getenv("CAREERSHIFT_LOGIN_URL", "https://njit.careershift.com/signin/njit")  # selftest login entry
MIN_BUFFER_SIZE               = 2    # minimum for domain consistency check
MIN_RECRUITERS_PER_COMPANY    = 1    # minimum active recruiters to start outreach
                                      # pipeline tops up to MAX_CONTACTS_HARD_CAP over time
GEMINI_VERIFY_RETRY_DAYS      = 5    # days to retry Gemini verification


# ─────────────────────────────────────────
# PARALLEL JOB MONITORING (Phase 1)
# ─────────────────────────────────────────
 
# Number of companies processed in parallel (thread pool size).
# MAX_WORKERS just controls how many companies are in-flight at once.
# MONITOR_PLATFORM_CONCURRENCY below limits concurrent requests per platform, but its
# semaphores are per PROCESS (threading.Semaphore), not shared across the scheduler's
# worker processes, and scans are not gated by them; the real cross-process limit is
# the worker count.  A shared per-platform limiter is the parked D7 chain (DOC-SEM).
MONITOR_MAX_WORKERS = int(os.getenv("MONITOR_MAX_WORKERS", "20"))

# Max concurrent requests per ATS platform.
# Platforms sharing one API domain (Greenhouse, SmartRecruiters)
# are throttled more aggressively than per-subdomain platforms (Workday).
MONITOR_PLATFORM_CONCURRENCY = {
    # Workday: each company has its own subdomain BUT parallel fetches
    # still share the OS TCP connection pool.  At concurrency=20 with
    # 36 companies each making multiple paginated requests, the pool
    # saturates → requests_error spikes → companies return 0 jobs →
    # coverage drops.  Observed: concurrency=20 → 32 errors, 14 companies
    # lost from coverage (98→84).  concurrency=5 keeps max simultaneous
    # Workday connections to ~5 and eliminates the errors.
    "workday":          5,
    "greenhouse":       5,   # all hit boards-api.greenhouse.io
    "lever":            5,   # all hit api.lever.co
    "smartrecruiters":  5,   # all hit api.smartrecruiters.com
    "ashby":            5,   # all hit api.ashbyhq.com
    "oracle_hcm":       5,   # per-tenant subdomain
    "icims":            5,   # per-tenant subdomain
    "talentbrew":       3,
    "phenom":           3,
    "jobvite":          3,
    "successfactors":   2,   # slow avg (7161ms) — keep low
    "avature":          2,
    "paradox":          2,   # bot-managed tenant host (Akamai), ~500KB listing pages — keep low
    "custom":           5,   # varies per company
    # default for unlisted: 5
}
MONITOR_PLATFORM_CONCURRENCY_DEFAULT = 5
 

# ─────────────────────────────────────────
# PIPELINE PERFORMANCE THRESHOLDS
# ─────────────────────────────────────────
METRIC1_ALERT_THRESHOLD       = 50   # find-only performance % (Red)
METRIC2_ALERT_THRESHOLD       = 60   # outreach coverage % (Red)
METRIC_ALERT_CONSECUTIVE_DAYS = 3    # days before alert fires
API_FAILURE_RATE_THRESHOLD     = 0.10 # api_failures / requests_made
API_FAILURE_CONSECUTIVE_DAYS   = 3

# ─────────────────────────────────────────
# JOB MONITORING SETTINGS
# ─────────────────────────────────────────

# Priority 1 — Job title keywords (broad match)
TARGET_JOB_TITLES = [
    "software engineer",
    "software developer",
    "software development engineer",
    "backend engineer",
    "frontend engineer",
    "full stack engineer",
    "full stack developer",
    "web developer",
    "platform engineer",
    "application engineer",
    "member of technical staff",
    "swe",
]

# Priority 2 — Seniority (soft score only — no hard reject)
TARGET_SENIORITY = [
    "senior", "staff", "principal", "lead",
]

# Priority 3 — Skills (soft score — description match)
TARGET_SKILLS = [
    "python", "javascript", "typescript",
    "react", "node.js", "aws", "go",
    "java", "kubernetes", "docker",
]

# Priority 4 — USA location filtering
# Handled dynamically in job_filter.py via:
#   - SimpleMaps US city dataset   (data/uscities.csv)
#   - geonamescache state codes/names
#   - pycountry country name/ISO detection

# Freshness
JOB_MONITOR_DAYS_FRESH        = 3    # days to consider a job fresh
JOB_MONITOR_REDETECT_DAYS     = 14   # re-detect ATS after X consecutive empty days
DISCOVER_BATCH_SIZE           = int(os.getenv("DISCOVER_BATCH_SIZE", "100"))  # companies per daily pipeline run
DISCOVER_REDETECT_EMPTY_DAYS  = int(os.getenv("DISCOVER_REDETECT_EMPTY_DAYS", "30"))  # step 3.5: re-discover after N empty days
JOB_MONITOR_PDF_RETENTION     = 30   # days to keep PDF digest files
JOB_MONITOR_MAX_JOBS          = 0    # 0 = no cap (show ALL matching jobs)
JOB_MONITOR_API_TIMEOUT       = 10   # seconds per API request


# Job filled variables
VERIFY_FILLED_BATCH_SIZE   = 200  # max verifications per run
VERIFY_FILLED_MISSING_DAYS = 3    # days missing before verification
VERIFY_FILLED_RETENTION    = 7    # days to keep 'filled' before delete

# ATS detection
ATS_PLATFORMS = ["greenhouse", "lever", "ashby",
                 "smartrecruiters", "workday"]

# ATS confidence scoring
ATS_DETECTION_THRESHOLD = 50    # min final_score to accept any detection
ATS_MIN_CONFIDENCE      = 80    # min confidence% standalone (0-100)
ATS_CLOSE_CALL_GAP      = 10    # % gap between top two — below = close call
ATS_SAMPLE_SIZE         = 20    # max jobs to sample when scoring response

# Tie-break order by date field reliability (best → worst)
ATS_DATE_RELIABILITY = [
    "ashby",           # publishedAt  — exact original date ✓✓✓
    "lever",           # createdAt    — Unix ms, never changes ✓✓✓
    "oracle_hcm",      # PostedDate   — original date ✓✓✓
    "workday",         # postedOn     — original date ✓✓
    "smartrecruiters", # releasedDate — original date ✓✓
    "greenhouse",      # updated_at   — changes on edit ✗ (last resort)
]

# ATS platforms that require Google detection (can't be slug-guessed)
ATS_GOOGLE_ONLY = ["oracle_hcm", "successfactors"]  # icims now supported

# ATS detection status values
ATS_STATUS_DETECTED       = "detected"     # found via Google, supported ✓
ATS_STATUS_UNSUPPORTED    = "unsupported"  # found via Google, not yet supported
ATS_STATUS_CLOSE_CALL     = "close_call"   # API buffer close call (legacy)
ATS_STATUS_UNKNOWN        = "unknown"      # not found anywhere
ATS_STATUS_CUSTOM         = "custom"       # uses fully custom ATS (no standard URL)
ATS_STATUS_MANUAL         = "manual"       # manually overridden, never re-detected

# Stop words excluded from company keyword extraction
ATS_KEYWORD_STOP_WORDS = {
    "inc", "corp", "llc", "ltd", "co", "the", "and",
    "jobs", "careers", "group", "holding", "holdings",
    "technologies", "technology", "tech", "systems",
    "solutions", "services", "america", "usa", "us",
    "global", "international", "national", "interactive",
}

# Alert thresholds
MONITOR_COVERAGE_ALERT        = 0.70  # alert if < 70% companies returned jobs
MONITOR_ATS_UNKNOWN_ALERT     = 0.20  # alert if > 20% companies unknown ATS
MONITOR_RELIABILITY_ALERT     = 0.90  # alert if < 90% runs succeed (7 days)
MONITOR_MATCH_RATE_LOW_ALERT  = 0.05  # alert if < 5% fetched jobs match filters
MONITOR_MATCH_RATE_HIGH_ALERT = 0.60  # alert if > 60% fetched jobs match filters

# ─────────────────────────────────────────
# RATE LIMITING & API HEALTH
# ─────────────────────────────────────────

# Alert thresholds
RATE_LIMIT_CRITICAL_THRESHOLD = 10   # % 429s in one run → immediate email
RATE_LIMIT_WARNING_THRESHOLD  = 2    # % 429s → warning in daily digest
SLOW_RESPONSE_THRESHOLD_MS    = 3000 # avg ms → warning in daily digest

# Sustained-429 trend trigger (manager health check).  Daily 429 rate is read from
# api_health per calendar day; a weekly average hides single-day spikes (Workday
# 2-3% on 2026-10-20..23 averaged to 0.8% for the week).  A WARNING alert fires
# when at least RATE_LIMIT_TREND_DAYS_HIT of the last RATE_LIMIT_TREND_WINDOW_DAYS
# days each had a 429 rate >= RATE_LIMIT_TREND_PCT with >= RATE_LIMIT_TREND_MIN_REQ
# requests.  Meaning: this platform is being rate limited often enough that the
# per-platform concurrency limit design (docs/scaling-redesign.md Q10/Q13) is due.
RATE_LIMIT_TREND_PCT         = float(os.environ.get("RATE_LIMIT_TREND_PCT", "1.0"))
RATE_LIMIT_TREND_WINDOW_DAYS = int(os.environ.get("RATE_LIMIT_TREND_WINDOW_DAYS", "5"))
RATE_LIMIT_TREND_DAYS_HIT    = int(os.environ.get("RATE_LIMIT_TREND_DAYS_HIT", "3"))
RATE_LIMIT_TREND_MIN_REQ     = int(os.environ.get("RATE_LIMIT_TREND_MIN_REQ", "1000"))
SERPER_CRITICAL_THRESHOLD     = 0    # credits remaining → immediate email
SERPER_WARNING_THRESHOLD      = 50   # credits remaining → warning in digest

# Per-platform delays (seconds) — minimal, evidence-based
# Increase only if 429s appear in api_health table
PLATFORM_DELAYS = {
    "greenhouse":      {"base": 0.2, "jitter": 0.1},
    "lever":           {"base": 0.3, "jitter": 0.1},
    "ashby":           {"base": 0.2, "jitter": 0.1},
    "smartrecruiters": {"base": 0.3, "jitter": 0.1},
    "workday":         {"base": 1.0, "jitter": 0.3},
    "oracle_hcm":      {"base": 0.5, "jitter": 0.2},
    "icims":           {"base": 0.5, "jitter": 0.2},
}

# Delay between companies during --monitor-jobs
MONITOR_BETWEEN_COMPANIES = {"base": 0.5, "jitter": 0.2}

# Enrichment daily limits per platform
# Increase only after 30 days of clean api_health data
ENRICH_DAILY_LIMITS = {
    "greenhouse":      300,
    "ashby":           300,
    "lever":           150,
    "icims":           100,
    "workday":          30,
    "oracle_hcm":       30,
    "smartrecruiters":  50,
}
ENRICH_WINDOW_HOURS = 18   # spread requests over this many hours

# Alert deduplication window
ALERT_DEDUP_HOURS = 24     # don't re-send same alert within N hours

# ─────────────────────────────────────────
# LLM INFERENCE SERVER (llama-server)
# ─────────────────────────────────────────
LLM_BASE_URL          = os.getenv("LLM_BASE_URL", "")           # e.g. http://127.0.0.1:8080/v1
LLM_MODEL             = os.getenv("LLM_MODEL", "qwen3")         # model name passed to API
LLM_SERVER_BIN        = os.getenv("LLM_SERVER_BIN", "")         # path to llama-server binary
LLM_MODEL_PATH        = os.getenv("LLM_MODEL_PATH", "")         # path to .gguf model file
LLM_CTX_SIZE          = int(os.getenv("LLM_CTX_SIZE", "8192"))  # context window tokens
LLM_POLL_S            = int(os.getenv("LLM_POLL_S", "5"))       # wrapper health-check interval
LLM_STARTUP_TIMEOUT_S = int(os.getenv("LLM_STARTUP_TIMEOUT_S", "600"))  # max model load wait
LLM_HEALTH_URL        = os.getenv("LLM_HEALTH_URL", "http://127.0.0.1:8080/health")
LLM_SLOTS_URL         = os.getenv("LLM_SLOTS_URL",  LLM_HEALTH_URL.replace("/health", "/slots"))
LLM_REQUEST_TIMEOUT   = int(os.getenv("LLM_REQUEST_TIMEOUT", "60"))   # HTTP timeout for inference calls

# ─────────────────────────────────────────
# H1B DISAMBIGUATION STREAM
# ─────────────────────────────────────────
H1B_DISAMBIG_STREAM        = os.getenv("H1B_DISAMBIG_STREAM", "llm:h1b:disambiguate")
H1B_DISAMBIG_GROUP         = os.getenv("H1B_DISAMBIG_GROUP", "h1b-llm-workers")
H1B_DISAMBIG_CONSUMER      = os.getenv("H1B_DISAMBIG_CONSUMER", "h1b-llm-worker-1")
H1B_DISAMBIG_BLOCK_MS      = int(os.getenv("H1B_DISAMBIG_BLOCK_MS", "5000"))
H1B_DISAMBIG_MAXLEN        = int(os.getenv("H1B_DISAMBIG_MAXLEN", "50000"))  # max stream length
H1B_DISAMBIG_MAX_DELIVERIES = int(os.getenv("H1B_DISAMBIG_MAX_DELIVERIES", "5"))  # DLQ after N failures
H1B_DISAMBIG_DLQ_STREAM    = os.getenv("H1B_DISAMBIG_DLQ_STREAM", "llm:h1b:dlq")

# LLM provider for H1B disambiguation: "gemini" (Google AI API) or "local" (llama-server/Qwen3)
# RPM / TPM / RPD limits live in db/connection.py (shared with ai_full_personalizer)
H1B_LLM_PROVIDER           = os.getenv("H1B_LLM_PROVIDER", "gemini")
H1B_LLM_GEMINI_MODEL       = os.getenv("H1B_LLM_GEMINI_MODEL", "gemma-4-31b-it")

# LLM provider for email classification: "gemini" (Google AI API) or "local" (llama-server/Qwen3)
# RPM / TPM / RPD limits live in db/connection.py (shared with ai_full_personalizer)
EMAIL_LLM_PROVIDER         = os.getenv("EMAIL_LLM_PROVIDER", "gemini")
EMAIL_LLM_GEMINI_MODEL     = os.getenv("EMAIL_LLM_GEMINI_MODEL", "gemma-4-26b-a4b-it")

# LLM provider for ATS career-URL disambiguation in discover_h1b_ats.py
# RPM / TPM / RPD limits live in db/connection.py
DISCOVER_ATS_LLM_PROVIDER  = os.getenv("DISCOVER_ATS_LLM_PROVIDER", "gemini")
DISCOVER_ATS_GEMINI_MODEL  = os.getenv("DISCOVER_ATS_GEMINI_MODEL", "gemma-4-26b-a4b-it")

# Brave results requested per Phase 4 search (API max 20; one request = one quota call at any count)
BRAVE_RESULT_COUNT = int(os.getenv("BRAVE_RESULT_COUNT", "20"))

# ── Cron job watcher (scripts/cron_watch.py, driven by log_monitor every 15 min) ──
CRON_WATCH_ENABLED          = os.getenv("CRON_WATCH_ENABLED", "true").lower() == "true"
CRON_WATCH_LOOKBACK_HOURS   = int(os.getenv("CRON_WATCH_LOOKBACK_HOURS", "24"))    # how far back to check for missed slots
CRON_WATCH_START_GRACE_MIN  = int(os.getenv("CRON_WATCH_START_GRACE_MIN", "10"))   # window after a slot for the "started" line
CRON_WATCH_STALL_FLOOR_MIN  = int(os.getenv("CRON_WATCH_STALL_FLOOR_MIN", "30"))   # min silence before "stalled" (>= 2 monitor cycles)
CRON_WATCH_STALL_MULTIPLIER = float(os.getenv("CRON_WATCH_STALL_MULTIPLIER", "2")) # stall window = this x longest healthy silence
CRON_WATCH_RUNTIME_MULTIPLIER = float(os.getenv("CRON_WATCH_RUNTIME_MULTIPLIER", "3"))  # runaway = this x longest healthy runtime
CRON_WATCH_MIN_HISTORY_RUNS = int(os.getenv("CRON_WATCH_MIN_HISTORY_RUNS", "3"))   # runs before the learned baseline is trusted
CRON_WATCH_HISTORY_DAYS     = int(os.getenv("CRON_WATCH_HISTORY_DAYS", "14"))      # history kept (matches daily-log retention)
CRON_WATCH_REALERT_HOURS    = int(os.getenv("CRON_WATCH_REALERT_HOURS", "24"))     # re-alert interval while a problem persists
# ";;"-separated regexes of crontab lines the watcher skips (keep-alive loop, log_monitor itself, 9 AM fallback line).
# ";;" not "," so regexes containing commas (quantifiers like {1,3}) stay intact.
CRON_WATCH_IGNORE_PATTERNS  = os.getenv(
    "CRON_WATCH_IGNORE_PATTERNS",
    r"hashlib;;scripts/log_monitor\.py;;^\S+\s+\S+\s+\S+\s+\S+\s+\S+\s+grep -q",
)

CF_WORKER_URL    = os.getenv("CF_WORKER_URL", "") # Cloudflare probe-worker endpoint
CF_WORKER_SECRET = os.getenv("CF_WORKER_SECRET", "")  # Bearer token (wrangler secret put PROBE_SECRET)
# Free-tier Workers plan resets daily (100K req/day); stop calling the worker
# before the account gets throttled/suspended for the day. Tracked atomically
# via db/external_api_health.py (service="cf_worker"), same pattern as Brave's
# monthly quota — see _BRAVE_QUOTA_LIMIT in scripts/discover_h1b_ats.py.
CF_WORKER_DAILY_LIMIT = int(os.getenv("CF_WORKER_DAILY_LIMIT", "85000"))
# Redirect hops the probe Worker follows per request (jobs/public_domain.py::_fetch_via_worker sends it as
# max_hops; the Worker caps it at 20). Should match the direct tier's hop budget.
CF_WORKER_MAX_HOPS = int(os.getenv("CF_WORKER_MAX_HOPS", "8"))

CERTSPOTTER_API_KEY = os.getenv("CERTSPOTTER_API_KEY", "")  # SSLmate CT Search API (Bearer token)

# Public-domain confirmation gate fix (docs/discovery-pipeline-hardening.md Part 1) —
# transient (429/503) pd resolutions get plain-retried up to PD_RETRY_CAP times, spaced
# PD_RETRY_INTERVAL_DAYS apart, before escalating to the mobile relay queue (Part 3).
PD_RETRY_CAP           = int(os.getenv("PD_RETRY_CAP", "4"))
PD_RETRY_INTERVAL_DAYS = int(os.getenv("PD_RETRY_INTERVAL_DAYS", "2"))

# Parked/challenge page classification (jobs/pd_classify.py) + per-domain probe record
# (db/pd_probe.py). Values mirror data/parked_domain_scan_v4.py so scan and production agree.
PD_SMALL_BODY_BYTES = int(os.getenv("PD_SMALL_BODY_BYTES", "2000"))   # a 2xx body under this is a "stub", not a full page
PD_SNIPPET_CHARS    = int(os.getenv("PD_SNIPPET_CHARS", "300"))      # body prefix stored in pd_probe_observation.snippet
PD_BODY_MAX_BYTES   = int(os.getenv("PD_BODY_MAX_BYTES", "65536"))   # bounded body read per probe; larger body is dropped (marked oversize = full page)
PD_PROBE_RECORD_ENABLED = os.getenv("PD_PROBE_RECORD_ENABLED", "1") != "0"   # write each probe to pd_probe_observation (evidence log only)
# Weekly candidate-mining job (scripts/pd_candidates.py --notify). Retention is applied by that job only,
# AFTER it has mined + emailed, so evidence is never deleted before it was looked at. The seen-cluster
# memory must outlive the evidence it refers to (else a still-probed cluster would be emailed again).
PD_PROBE_RETENTION_DAYS          = int(os.getenv("PD_PROBE_RETENTION_DAYS", "30"))           # pd_probe_observation rows by probed_at
PD_CANDIDATE_SEEN_RETENTION_DAYS = int(os.getenv("PD_CANDIDATE_SEEN_RETENTION_DAYS", "90"))  # pd_candidate_seen rows by last_seen_at
PD_CANDIDATE_TITLE_STORE_CHARS   = int(os.getenv("PD_CANDIDATE_TITLE_STORE_CHARS", "200"))   # title chars kept in pd_candidate_seen
PD_CANDIDATE_TITLE_EMAIL_CHARS   = int(os.getenv("PD_CANDIDATE_TITLE_EMAIL_CHARS", "60"))    # title chars shown in the weekly email
PD_BACKFILL_RECHECK_WORKERS      = int(os.getenv("PD_BACKFILL_RECHECK_WORKERS", "8"))        # threads re-probing parked rows in scripts/pd_backfill_from_scan.py
PD_NAME_GATE_MIN_LABEL           = int(os.getenv("PD_NAME_GATE_MIN_LABEL", "3"))             # shortest domain brand label that may match by containment (cme -> cmegroup)
PD_NAME_GATE_MIN_TOKEN           = int(os.getenv("PD_NAME_GATE_MIN_TOKEN", "4"))             # shortest employer-name word / domain that counts as a match in jobs/pd_name_gate.py

# ─────────────────────────────────────────────────────────────────────────────
# ATS PIPELINE QUEUES  (universal member schema: {fein, trigger, source})
# ─────────────────────────────────────────────────────────────────────────────
# head_check worker — both lanes are LISTs (FIFO, no score needed)
HEAD_CHECK_ON_DEMAND   = "head_check:on_demand"   # LIST — api.py (careers_url known)
HEAD_CHECK_BATCH       = "head_check:batch"        # LIST — staleness_checker, job_monitor
HEAD_CHECK_DLQ         = "head_check:dlq"          # LIST — failed head checks
HEAD_CHECK_INFLIGHT    = "head_check:inflight"     # COUNTER -- items currently being processed

# enrichment worker — on_demand is LIST (priority), batch is ZSET (score=petition_count)
ENRICHMENT_ON_DEMAND   = "enrichment:on_demand"   # LIST — api.py (careers_url NULL), head_check Cases 3,4,6
ENRICHMENT_BATCH       = "enrichment:batch"        # ZSET — fuzzy_match, staleness, head_check Cases 3,4,6
ENRICHMENT_DELAYED     = "enrichment:delayed"      # ZSET — score=not_before (Certspotter 429)
ENRICHMENT_INFLIGHT    = "domain_enrichment:inflight"  # ZSET — crash recovery (key kept stable)
ENRICHMENT_DLQ         = "enrichment:dlq"          # LIST — failed enrichment

# discovery worker — redetect drains before batch (ZPOPMAX redetect first)
DISCOVERY_REDETECT     = "discovery:redetect"      # ZSET — score=petition_count (jobs went silent)
DISCOVERY_BATCH        = "discovery:batch"          # ZSET — score=petition_count (staleness, passthrough)
DISCOVERY_DELAYED      = "discovery:delayed"        # ZSET — score=not_before (KG quota exhaustion)
DISCOVERY_INFLIGHT     = "discovery:inflight"       # ZSET — crash recovery
DISCOVERY_DLQ          = "discovery:dlq"            # LIST — failed discovery

# mobile relay worker (discovery-pipeline-hardening Part 3) — third-tier fallback for
# IP-reputation-blocked lookups, routed through a WireGuard tunnel to a home-PC SOCKS5
# proxy bound only to the tunnel interface (see scripts/mobile_relay_socks5.py).
MOBILE_RELAY_QUEUE    = "mobile_relay:queue"     # ZSET — score=enqueue timestamp (FIFO), payload carries attempts
MOBILE_RELAY_INFLIGHT = "mobile_relay:inflight"  # ZSET — popped, currently being processed (crash recovery)
MOBILE_RELAY_PROXY_HOST = os.getenv("MOBILE_RELAY_PROXY_HOST", "10.10.0.2")  # home PC's WireGuard interface IP
MOBILE_RELAY_PROXY_PORT = int(os.getenv("MOBILE_RELAY_PROXY_PORT", "1080"))  # scripts/mobile_relay_socks5.py default port
MOBILE_RELAY_MAX_ATTEMPTS = int(os.getenv("MOBILE_RELAY_MAX_ATTEMPTS", "5"))       # capped retries before permanent drop
MOBILE_RELAY_PROBE_TIMEOUT_S = int(os.getenv("MOBILE_RELAY_PROBE_TIMEOUT_S", "2")) # cheap reachability check, not a real fetch
# Per-FEIN SET NX guard (scripts/discover_h1b_ats.py::_push_mobile_relay) replacing an
# O(n) ZRANGE scan of the whole queue for dedup — prevents two racing pushers from both
# enqueuing the same fein. Guard is cleared explicitly by mobile_relay_drain_worker.py
# whenever the queued item is dropped or removed (resolved or permanently exhausted);
# the TTL below is a safety-net expiry only, sized generously since a relay item can
# legitimately sit queued for days waiting on the home PC (see mobile_relay_drain_worker.py
# module docstring) — not a normal-path expiry.
MOBILE_RELAY_GUARD_PREFIX = os.getenv("MOBILE_RELAY_GUARD_PREFIX", "mobile_relay:guard:")
MOBILE_RELAY_GUARD_TTL_S = int(os.getenv("MOBILE_RELAY_GUARD_TTL_S", str(30 * 86400)))
# On-demand relay start (2026-09-28): scripts/mobile_relay_watcher.py runs on the home
# PC as an auto-start Windows service (NSSM), bound only to the tunnel interface like
# the relay itself — never 0.0.0.0. workers/manager.py pushes a one-line "START" trigger
# to it whenever the mobile-relay queue has backlog but the relay port isn't reachable
# yet, so scripts/mobile_relay_socks5.py only runs while there's real work, not 24/7.
MOBILE_RELAY_WATCHER_HOST = os.getenv("MOBILE_RELAY_WATCHER_HOST", MOBILE_RELAY_PROXY_HOST)  # same home PC, tunnel IP
MOBILE_RELAY_WATCHER_PORT = int(os.getenv("MOBILE_RELAY_WATCHER_PORT", "1081"))  # scripts/mobile_relay_watcher.py control port
MOBILE_RELAY_WATCHER_TRIGGER_TIMEOUT_S = int(os.getenv("MOBILE_RELAY_WATCHER_TRIGGER_TIMEOUT_S", "2"))  # best-effort push, never blocks the autoscaler cycle
MOBILE_RELAY_IDLE_STOP_S = int(os.getenv("MOBILE_RELAY_IDLE_STOP_S", "300"))  # relay subprocess auto-stops after this long with no new START trigger

ATS_STALE_TTL_DAYS              = int(os.getenv("ATS_STALE_TTL_DAYS",              "30"))   # days before stale company_ats rows are purged
ATS_MANAGER_SCALE_UP_THRESHOLD  = int(os.getenv("ATS_MANAGER_SCALE_UP_THRESHOLD",  "50"))   # queue depth → start 2nd enrichment/discovery worker
ATS_MANAGER_IDLE_CYCLES         = int(os.getenv("ATS_MANAGER_IDLE_CYCLES",         "3"))    # consecutive empty poll cycles → stop workers
HEAD_CHECK_MAX_RETRIES          = int(os.getenv("HEAD_CHECK_MAX_RETRIES",           "3"))
HEAD_CHECK_HEARTBEAT_S          = int(os.getenv("HEAD_CHECK_HEARTBEAT_S",           "30"))
HEAD_CHECK_CACHE_PREFIX         = "head_check:"  # Redis key prefix for the per-FEIN HEAD-result cache (head_check:{fein}); shared so enrichment can invalidate it
HEAD_CHECK_CACHE_TTL_S          = int(os.getenv("HEAD_CHECK_CACHE_TTL_S",           str(6 * 3600)))  # Redis TTL for head_check:{fein} cache
HEAD_CHECK_ENQUEUE_GUARD_TTL_S  = int(os.getenv("HEAD_CHECK_ENQUEUE_GUARD_TTL_S",   str(24 * 3600)))  # fallback expiry for staleness_checker's HEAD_CHECK_BATCH dedup guard (crash safety; normally released explicitly by head_check_worker)
ENRICHMENT_MAX_RETRIES          = int(os.getenv("ENRICHMENT_MAX_RETRIES",           "3"))
ENRICHMENT_HEARTBEAT_S          = int(os.getenv("ENRICHMENT_HEARTBEAT_S",           "30"))
DISCOVERY_MAX_RETRIES           = int(os.getenv("DISCOVERY_MAX_RETRIES",            "3"))
DISCOVERY_HEARTBEAT_S           = int(os.getenv("DISCOVERY_HEARTBEAT_S",            "30"))

# Staleness checker thresholds
ENRICH_STALENESS_DAYS             = int(os.getenv("ENRICH_STALENESS_DAYS",             "90"))   # re-enrich after N days
STALENESS_DISCOVERY_MIN_PETITIONS = int(os.getenv("STALENESS_DISCOVERY_MIN_PETITIONS", "5"))    # min petition_count for discovery re-run
STALENESS_ZADD_BATCH              = int(os.getenv("STALENESS_ZADD_BATCH",              "500"))  # Redis pipeline batch size for staleness queue pushes
if STALENESS_ZADD_BATCH <= 0:
    raise ValueError(f"STALENESS_ZADD_BATCH must be > 0, got {STALENESS_ZADD_BATCH}")

# Tables whose planner statistics staleness_checker refreshes (ANALYZE) before its passes.
# Autovacuum's analyze threshold (~50 rows + 10% of the table) never fires on small changes that
# shift selectivity (e.g. ~660 careers_url rows filled in), and the stale estimates turned an 8s
# pass into 505s. Comma-separated plain identifiers; validated because they are interpolated into SQL.
STALENESS_ANALYZE_TABLES = tuple(
    t.strip() for t in os.getenv(
        "STALENESS_ANALYZE_TABLES",
        "fein_domain_map,uscis_h1b_petitions,dol_h1b_employers,uscis_dol_fuzzy_map",
    ).split(",") if t.strip()
)
for _t in STALENESS_ANALYZE_TABLES:
    if not (_t.replace("_", "").isalnum() and _t.isascii() and not _t[0].isdigit()):
        raise ValueError(f"STALENESS_ANALYZE_TABLES: invalid table identifier {_t!r}")

# health_check ATS-pipeline rules
ATS_HEALTH_DLQ_WARN = int(os.getenv("ATS_HEALTH_DLQ_WARN", "50"))  # WARN when a lane's DLQ depth exceeds this

# career_detector.py tuning — all adjustable via env vars, no hardcoded values
FETCH_TIMEOUT                  = int(os.getenv("CAREER_DETECTOR_FETCH_TIMEOUT",    "15"))
CONNECT_TIMEOUT                = int(os.getenv("CAREER_DETECTOR_CONNECT_TIMEOUT",   "5"))
CAREER_DETECTOR_MAX_PAGES      = int(os.getenv("CAREER_DETECTOR_MAX_PAGES",        "25"))
CAREER_DETECTOR_MAX_JS_BUNDLES = int(os.getenv("CAREER_DETECTOR_MAX_JS_BUNDLES",   "15"))
CAREER_DETECTOR_MAX_API_PROBES = int(os.getenv("CAREER_DETECTOR_MAX_API_PROBES",   "10"))
CAREER_DETECTOR_LISTING_PAGES  = int(os.getenv("CAREER_DETECTOR_LISTING_PAGES",     "2"))
CAREER_DETECTOR_DETAIL_SAMPLE  = int(os.getenv("CAREER_DETECTOR_DETAIL_SAMPLE",     "3"))
# Max bytes read from any single career-page / JS-bundle / API response (career_detector, career_page)
# Wall-clock limit for one browser sub-request in the job scraper (request and whole body), in seconds
JOB_SCRAPER_REQUEST_DEADLINE_S = float(os.getenv("JOB_SCRAPER_REQUEST_DEADLINE_S", "60"))
HTTP_FETCH_MAX_BYTES           = int(os.getenv("HTTP_FETCH_MAX_BYTES",   str(10 * 1024 * 1024)))
if HTTP_FETCH_MAX_BYTES <= 0:
    raise ValueError(f"HTTP_FETCH_MAX_BYTES must be > 0, got {HTTP_FETCH_MAX_BYTES}")

# ─────────────────────────────────────────
# REDIS / ADAPTIVE POLLING
# ─────────────────────────────────────────
REDIS_URL         = os.getenv("REDIS_URL", "redis://localhost:6379/0")
WORKER_BLOCK_SECS = 5      # BLPOP timeout — keeps workers responsive to Ctrl+C

# ── Redis key names (Section 15) ──────────────────────────────────────────────
REDIS_POLL_ADAPTIVE    = "poll:adaptive"          # ZSET — next adaptive poll time per company
REDIS_POLL_FULLSCAN    = "poll:fullscan"           # ZSET — next full scan time per company
REDIS_DETAIL_ADAPTIVE  = "queue:detail:adaptive"  # LIST — high priority detail fetches
REDIS_DETAIL_FULLSCAN  = "queue:detail:fullscan"  # LIST — low priority detail fetches
REDIS_DETAIL_DLQ       = "queue:detail:dlq"       # LIST — dead-letter queue for dropped payloads (≤200)
REDIS_EMAIL_PUSH       = "queue:email:push"        # LIST — incoming Pub/Sub email notifications
# When Gmail no longer holds the saved history cursor (HTTP 404), the watch renewal re-reads this many of the
# newest INBOX messages instead, so a long outage does not leave the watch unrenewed and the interval unread.
GMAIL_RECONCILE_MAX_MESSAGES = int(os.getenv("GMAIL_RECONCILE_MAX_MESSAGES", "200"))
# ...and never reads further back than this (Gmail keeps history about a week), nor before the last time the
# mailbox's cursor was written, so mail from before the outage is not sent through classification.
GMAIL_RECONCILE_MAX_AGE_DAYS = int(os.getenv("GMAIL_RECONCILE_MAX_AGE_DAYS", "7"))
# Before the cursor moves past recovered mail, Redis must confirm (WAITAOF, Redis 7.2+) that the queued
# entries are on disk; it waits at most this long. Redis flushes its log once a second, so this is normally ~1 s.
GMAIL_RECOVERY_AOF_WAIT_MS = int(os.getenv("GMAIL_RECOVERY_AOF_WAIT_MS", "5000"))
REDIS_EMAIL_DLQ        = "queue:email:dlq"         # LIST — dead-letter queue for failed email jobs (≤200)
REDIS_CYCLE_START      = "cycle:start"             # STRING — Unix ts of today's cycle start
REDIS_FEED_VERIFY_PREFIX = "verify:feed"           # STRING per company — set NX with TTL JOBVITE_FEED_VERIFY_INTERVAL_H; present = checked recently
REDIS_DIGEST_FULLSCAN_COUNTS = "digest:fullscan_counts"  # HASH — company → "fetched:matched" from its latest completed full scan this cycle
# Backstop expiry if the digest never runs to reset the hash (record_cycle_start deletes it).
DIGEST_FULLSCAN_COUNTS_TTL_S = int(os.getenv("DIGEST_FULLSCAN_COUNTS_TTL_S", str(3 * 86400)))
REDIS_PAUSE_CHANNEL    = "pipeline:pause"          # PubSub — nightly maintenance pause
REDIS_RESUME_CHANNEL   = "pipeline:resume"         # PubSub — nightly maintenance resume
REDIS_CRONCHAIN_ALIVE  = "cronchain:alive"         # STRING TTL=300 — cron chain heartbeat
REDIS_DB_MAINTENANCE   = "db:maintenance"          # STRING no-TTL — maintenance flag
REDIS_GEMINI_LOCK      = "gemini:discover_ats:active"  # STRING TTL=8h — set while discover_h1b_ats.py runs; email_processor yields
REDIS_INFLIGHT_FULLSCAN = "inflight:fullscan"      # ZSET — companies currently being full-scanned
                                                   # score = scan start Unix timestamp
                                                   # written at scan start, removed on completion/error
                                                   # read by _get_worker_missed_companies() to exclude
                                                   # in-progress scans from fallback re-fetch
REDIS_INFLIGHT_FULLSCAN_DC_PREFIX  = "inflight:fullscans"           # ZSET per-DC fullscan concurrency
                                                                    # key: {prefix}:{dc_key}, member: company
WORKER_CURRENT_JOB_FULLSCAN_PREFIX = "worker:current_job:fullscan" # STRING per-worker pid
                                                                    # key: {prefix}:{pid}, value: "company|dc_key"
WORKER_CURRENT_JOB_FULLSCAN_TTL    = 3600                          # 1 h backstop (scheduler cleanup is primary)

# Scan queue (scan_worker skeleton → replaced by scheduler in Phase 4)
SCAN_QUEUE        = "scan:queue"
RESULT_CHANNEL    = "scan:results"

# ── Adaptive interval engine (Section 6) ──────────────────────────────────────
# Recency-biased weights for the 5-poll rolling window (oldest → newest)
ADAPTIVE_WEIGHTS       = [0.10, 0.15, 0.20, 0.25, 0.30]
ADAPTIVE_MIN_POLLS     = 3      # minimum polls before score is trusted
ADAPTIVE_CAP_PER_POLL  = 10     # max new_jobs contribution per poll (burst cap)
ADAPTIVE_SMOOTHING     = 0.3    # EMA factor for dormancy decay (going quiet)
                                # reactivation (going active) uses no smoothing

# Band → interval mapping (seconds).
# ADAPTIVE_BANDS is kept for backward-compat imports; the live thresholds are
# computed daily by recalibrate_band_thresholds() and stored in Redis under
# REDIS_BAND_THRESHOLDS.  DEFAULT_THRESHOLDS (in adaptive.py) mirrors these
# values and is used as the cold-start fallback.
ADAPTIVE_BANDS = [
    # (score_threshold, interval_seconds)
    (1.5,  9 * 3600),   # < 1.5  →  9h low activity
    (3.5,  6 * 3600),   # < 3.5  →  6h moderate
    (6.0,  4 * 3600),   # < 6.0  →  4h active
]
ADAPTIVE_MIN_INTERVAL     = 3 * 3600    # 3h — very active floor
ADAPTIVE_DEFAULT_INTERVAL = 12 * 3600  # 12h — before 3 polls of history

# Score-tiered MAX_INTERVAL caps (Section 8)
ADAPTIVE_MAX_INTERVAL_ACTIVE   = 6 * 3600   # moderate+ companies → 6h cap
ADAPTIVE_MAX_INTERVAL_DORMANT  = 12 * 3600  # dormant/low companies → 12h cap

# ── Rank-based band calibration (Section 6 — dynamic thresholds) ─────────────
# Instead of comparing a company's score against hardcoded absolute values,
# we rank active companies against each other.  Daily,
# recalibrate_band_thresholds() queries all active scores, Winsorizes the top
# 5% to neutralise outliers, then computes the score at each rank boundary and
# writes those three values to Redis so every worker uses the same live
# thresholds.
#
# Target distribution of *active* companies (score > 0) across bands:
#   Top    10%  →  3h  (exceptional, consistent new postings)
#   Next   15%  →  4h  (clearly above-average hiring activity)
#   Next   25%  →  6h  (moderate — worth checking twice a day)
#   Bottom 50%  →  9h  (quiet relative to peers, baseline service)
#
# Companies with score=None (insufficient history) or score=0 (no new jobs
# in rolling window) always get ADAPTIVE_DEFAULT_INTERVAL (12h) and are
# excluded from ranking entirely.
ADAPTIVE_BAND_TOP_PCT            = 0.10   # top 10%  → 3h / 4h boundary
ADAPTIVE_BAND_ACTIVE_PCT         = 0.15   # next 15% → 4h / 6h boundary
ADAPTIVE_BAND_MODERATE_PCT       = 0.25   # next 25% → 6h / 9h boundary
# remaining 50% → 9h (no constant needed — it is the catch-all)
ADAPTIVE_WINSORIZE_PCT           = 0.05   # cap top 5% before rank computation
ADAPTIVE_MIN_COMPANIES_CALIBRATE = 5      # need >= 5 active cos to calibrate
ADAPTIVE_CALIBRATION_LOOKBACK_DAYS = 30   # ignore scores older than N days

# Redis key where live band thresholds are stored (hash: low/moderate/active)
REDIS_BAND_THRESHOLDS = "adaptive:band_thresholds"

# ── Scheduler (Section 5) ─────────────────────────────────────────────────────
# Estimated average scan time per company (seconds).
# Used by rebuild_poll_queues() to compute a dynamic startup/recovery spread
# window that matches actual worker throughput:
#   window = ceil(N_companies / N_workers) * STARTUP_AVG_SCAN_TIME_S
# Tune upward if your ATS calls average > 30s (check api_health.duration_ms).
STARTUP_AVG_SCAN_TIME_S        = 30         # ~30s per company per scan worker

CYCLE_START_HOUR               = 7          # monitoring day runs 7 AM → 7 AM
                                             # used by rebuild_poll_queues() to
                                             # distinguish stale (previous cycle) from
                                             # current-cycle companies on restart.
# Live registration sweep (workers/scheduler.py::_registration_sweep_loop):
# picks up companies enabled for monitoring after scheduler start (e.g. via the
# Discover page) without a scheduler restart.  Spread uses the same
# ceil(N / WORKER_FLOOR) * STARTUP_AVG_SCAN_TIME_S window as rebuild_poll_queues().
COMPANY_REGISTRATION_SWEEP_INTERVAL_S = int(os.getenv("COMPANY_REGISTRATION_SWEEP_INTERVAL_S", "300"))
# A registered company is not re-registered until this TTL lapses (covers the
# window between dispatch and the first fullscan writing its company_poll_stats
# row; a failed first scan is retried after the TTL).
COMPANY_REGISTRATION_MARKER_TTL_S     = int(os.getenv("COMPANY_REGISTRATION_MARKER_TTL_S", "21600"))
SCHEDULER_FULL_SCAN_BUFFER_S   = 300        # 5-min buffer after adaptive → full scan
SCHEDULER_FULL_SCAN_INTERVAL_S = 86400      # default full scan every 24h
SCHEDULER_HEARTBEAT_TTL        = 300        # worker heartbeat TTL (seconds)
SCHEDULER_TICK_SECS            = 1.0        # scheduler loop tick interval

# ── Smart early exit (Section 11) ─────────────────────────────────────────────
PAGINATOR_CONFIRM_PAGES        = 2          # consecutive fully-seen pages (every job seen) to stop
# Master switch for the adaptive early exit; "0" makes every adaptive scan read the whole board.
ADAPTIVE_EARLY_EXIT_ENABLED    = os.getenv("ADAPTIVE_EARLY_EXIT_ENABLED", "1") != "0"

# ── Dynamic concurrency (Section 19) ──────────────────────────────────────────
CONCURRENCY_ERROR_RATE_REDUCE   = 0.10      # > 10% errors → reduce concurrency
CONCURRENCY_ERROR_RATE_INCREASE = 0.02      # < 2% errors → increase concurrency
CONCURRENCY_WINDOW_MINUTES      = 10        # sliding window bucket size (minutes)
CONCURRENCY_WINDOW_TTL          = 1200      # errwin key TTL (2 × 600s buckets)
CONCURRENCY_BACKOFF_BASE        = 0.5       # initial back-off before retry (seconds)
CONCURRENCY_BACKOFF_MAX         = 5.0       # max back-off jitter ceiling (seconds)
CONCURRENCY_MAX_RETRIES         = 4         # max semaphore-acquire retries before giving up
CONCURRENCY_WORKDAY_DEFAULT     = 3         # conservative start for each Workday DC
REDIS_ERRWIN_PREFIX             = "errwin"          # sliding window key prefix
REDIS_CONCURRENCY_ACTIVE_PREFIX = "concurrency:active"   # in-flight counter prefix
REDIS_CONCURRENCY_LIMIT_PREFIX  = "concurrency:limit"    # current allowed max prefix

# Per-platform concurrency floor and ceiling for the feedback loop.
# Floor = never go below this (prevents starvation).
# Ceil  = never go above this (prevents hammering even when error-free).
CONCURRENCY_FLOOR = {
    "workday":         1,
    "greenhouse":      1,
    "lever":           1,
    "smartrecruiters": 1,
    "ashby":           1,
    "oracle_hcm":      1,
    "icims":           1,
    "talentbrew":      1,
    "phenom":          1,
    "jobvite":         1,
    "successfactors":  1,
    "avature":         1,
    "paradox":         1,
    "custom":          1,
}
CONCURRENCY_FLOOR_DEFAULT = 1

CONCURRENCY_CEIL = {
    "workday":         6,
    "greenhouse":      8,
    "lever":           8,
    "smartrecruiters": 8,
    "ashby":           8,
    "oracle_hcm":      6,
    "icims":           6,
    "talentbrew":      4,
    "phenom":          4,
    "jobvite":         4,
    "successfactors":  3,
    "avature":         3,
    "paradox":         3,
    "custom":          6,
}
CONCURRENCY_CEIL_DEFAULT = 6

# ── Baseline error-rate cache (Section 20 — Fix 2) ────────────────────────────
# 30-day historical error rate per platform cached in Redis for real-time use.
REDIS_BASELINE_PREFIX             = "baseline:error_rate"  # key: {prefix}:{platform}
BASELINE_CACHE_TTL                = 3600    # 1h — refresh from api_health on miss
CONCURRENCY_BASELINE_MIN_DAYS     = 7       # min days of api_health history before
                                            # spike_factor is used; below this, only
                                            # raw error_rate threshold applies
CONCURRENCY_SPIKE_FACTOR_THRESHOLD = 5.0   # spike_factor > this → concurrency-induced
                                            # → aggressive reduction (drop limit by 2)
                                            # ≤ this → normal variance → cautious (by 1)

# ── Dynamic worker pools (Section 9) ──────────────────────────────────────────
# Scheduler manages scan + detail worker processes via multiprocessing.Process.
# Every pool starts at WORKER_FLOOR; workers/manager.py owns all later sizing.
# MONITOR_MAX_WORKERS is the cold-start fallback ceiling only (day 1, no history).
WORKER_SHUTDOWN_TIMEOUT_S         = 30     # seconds before forced SIGKILL on shutdown
WORKER_FAST_CHECK_INTERVAL_S      = 300    # 5 min — error-triggered worker reduction
WORKER_SLOW_CHECK_INTERVAL_S      = 1800   # 30 min — throughput-driven scaling
WORKER_FLOOR                      = 2      # minimum workers per pool (redundancy)
WORKER_DEPRIORITISE_SECS          = 300    # seconds to push erroring platform's
                                           # companies forward in poll:adaptive
DETAIL_QUEUE_HIGH_WATERMARK       = 1000   # cascade trigger — detail queue above this
                                           # → stop adding scan workers, drain first

# ── Phase 11 — Monitoring and alerting thresholds ────────────────────────────

# Error streak: fire a WARNING alert when a company's adaptive scan has failed
# this many times in a row without a single success.  Individual company, not
# platform-wide — severity stays WARNING so it doesn't page at 3 AM.
WORKER_ERROR_STREAK_THRESHOLD     = 5

# Reactivation lag alert: fire when a company recovers (first success after
# N consecutive errors) but was dark for longer than this many hours.
# A long lag means the backoff / outage recovery was slow and we may have
# missed jobs during the blackout window.  4h is a good default — it covers
# one missed full-poll cycle without being too noisy for brief 1-2h gaps.
REACTIVATION_LAG_ALERT_HR         = 4.0

# Detail queue depth alert: fire when queue:detail:adaptive stays above
# DETAIL_QUEUE_HIGH_WATERMARK for this many consecutive slow-check cycles
# (each cycle = WORKER_SLOW_CHECK_INTERVAL_S = 30 min).
# Default 3 cycles = 90 min of sustained high depth before alerting.
DETAIL_QUEUE_ALERT_CYCLES         = 3

# Redis memory alert: fire a CRITICAL alert when Redis used_memory exceeds
# this percentage of maxmemory.  Hitting the limit under noeviction policy
# causes write failures — the poll queues and seen-sets would stop accepting
# new entries, silently dropping jobs.  0 = Redis has no maxmemory limit set.
REDIS_MEMORY_ALERT_PCT            = 80

# Per-process DB connection pool (db/connection.py): every process opens
# DB_POOL_MINCONN connections at once and may grow to DB_POOL_PROCESS_MAXCONN.
# This is a per-process limit only; it is not the manager's worker budget.
DB_POOL_PROCESS_MAXCONN           = int(os.getenv("DB_POOL_PROCESS_MAXCONN", "25"))
DB_POOL_MINCONN                   = int(os.getenv("DB_POOL_MINCONN", "2"))

# Worker seats the manager starts with, counted in workers (not connections).
# The manager raises it when pools are short, never past what Postgres can host.
WORKER_SEAT_BUDGET                = int(os.getenv("WORKER_SEAT_BUDGET", "22"))

# Capacity overflow (docs/scaling-redesign.md Layer 2): the raise step is counted
# in connections; the manager turns it into seats with the live connections per
# worker.  The ceiling is read from Postgres each cycle (workers/db_capacity.py):
# max_connections - superuser_reserved_connections - DB_CAPACITY_MARGIN, minus the
# connections held by non-worker processes.
DB_POOL_RAISE_STEP                = int(os.getenv("DB_POOL_RAISE_STEP", "5"))
DB_CAPACITY_MARGIN                = int(os.getenv("DB_CAPACITY_MARGIN", "10"))

# Layer 0 target: real per-job service time s = busy time / jobs finished,
# summed over this many manager cycles (one cycle is too noisy).
SERVICE_TIME_WINDOW_CYCLES        = int(os.getenv("SERVICE_TIME_WINDOW_CYCLES", "5"))

# Layer 1 nightly recompute: runs once per local day from this hour on, and the
# daily_peak record is labelled with that local date.
MANAGER_RECOMPUTE_HOUR            = int(os.getenv("MANAGER_RECOMPUTE_HOUR", "23"))
MANAGER_RECOMPUTE_TZ              = os.getenv("MANAGER_RECOMPUTE_TZ", "America/New_York")

# Per-pool soft ceiling = (budget - reserved) // divisor (Phase 2 of the ceiling
# plan); spare slots then fill shortages in priority order (Phase 4).
POOL_CEIL_DIVISOR                 = {"scan": 2, "detail": 3, "fullscan": 5}
# Safety buffer assumed for a pool still in bootstrap (no 28-day history yet).
BOOTSTRAP_BUFFER                  = 2

# Layer 0 utilization gates: scale-up fires above SCALE_UP_UTIL, scale-down below
# SCALE_DOWN_UTIL.  Scan/fullscan size their steady load so it runs at SCALE_UP_UTIL
# (one value for gate and sizing, no slack-free 100% target).
MANAGER_SCALE_UP_UTIL             = float(os.getenv("MANAGER_SCALE_UP_UTIL", "0.80"))
MANAGER_SCALE_DOWN_UTIL           = float(os.getenv("MANAGER_SCALE_DOWN_UTIL", "0.50"))

# Lowest delay_warn_s the manager derives for the scan / fullscan pools
# (scan: 10% of P10 current_interval_s, fullscan: 10% of AVG full_scan_interval_s).
SCAN_DELAY_WARN_MIN_S             = int(os.getenv("SCAN_DELAY_WARN_MIN_S", "300"))
FULLSCAN_DELAY_WARN_MIN_S         = int(os.getenv("FULLSCAN_DELAY_WARN_MIN_S", "600"))

# Detail pool ceiling and admission (docs/detail-pool-ceiling-th-design.md).
# Window T over which arrivals are summed (bucket size); the design delay D
# follows from it.  Utilisation u reuses MANAGER_SCALE_UP_UTIL.
DETAIL_BUCKET_WINDOW_MIN          = int(os.getenv("DETAIL_BUCKET_WINDOW_MIN", "30"))
# Per-minute arrivals history the nightly ceiling is computed from; used once at
# least DETAIL_ARRIVALS_MIN_HOURS of rows exist, bootstrap defaults before that.
DETAIL_ARRIVALS_HISTORY_DAYS      = int(os.getenv("DETAIL_ARRIVALS_HISTORY_DAYS", "28"))
DETAIL_ARRIVALS_MIN_HOURS         = int(os.getenv("DETAIL_ARRIVALS_MIN_HOURS", "24"))
# Coverage ladder: start at START_PCT and step down by 1 to the first level whose
# ceiling fits the seats left for detail; below FLOOR_PCT the alert is critical.
DETAIL_COVERAGE_START_PCT         = int(os.getenv("DETAIL_COVERAGE_START_PCT", "99"))
DETAIL_COVERAGE_FLOOR_PCT         = int(os.getenv("DETAIL_COVERAGE_FLOOR_PCT", "75"))
# Longest acceptable detail wait; the nightly run alerts when the design delay or
# the simulated drain time of the biggest backlog exceeds it.
DETAIL_MAX_WAIT_MIN               = int(os.getenv("DETAIL_MAX_WAIT_MIN", "120"))
# Detail drainer wakes every k x tick with k = ceil(DRAIN_MIN_WAKE_S / tick), so
# one wake releases a whole number of tokens.
DRAIN_MIN_WAKE_S                  = float(os.getenv("DRAIN_MIN_WAKE_S", "1"))
# Lifetime of the drainer's heartbeat key (at least 3 wakes); the watchdog alerts
# when it is missing or stale.
DRAIN_HEARTBEAT_TTL_S             = int(os.getenv("DRAIN_HEARTBEAT_TTL_S", "30"))

# Per-company load table (workers/company_load.py): replaced by the nightly rebuild,
# so it expires one hour after the recompute period if that rebuild stops running.
COMPANY_LOAD_TTL_S                = int(os.getenv("COMPANY_LOAD_TTL_S", str(25 * 3600)))

# ── Phase 10 — Adaptive protection + resilience hardening (Section 18) ────────
#
# Exponential backoff per-company per-operation (scan / detail / fullscan).
# Formula: min(BASE * 2**retry_count, CAP).  After CAP is exceeded (retry ≥ 5)
# the company is pushed 24h forward — effectively skipped for the rest of today.
# All backoff counters expire automatically at 86400s (next cycle, no reset needed).
WORKER_BACKOFF_BASE_S              = 300     # 5 min  — delay after 1st failure
WORKER_BACKOFF_CAP_S               = 3600    # 1h     — maximum per-retry cap
WORKER_BACKOFF_GIVEUP_S            = 86400   # 24h    — give-up after cap exceeded
REDIS_BACKOFF_PREFIX               = "retry:backoff"  # key: {prefix}:{op}:{company}

# ATS outage detection.
# When WORKER_CONSEC_REDUCTIONS_THRESHOLD consecutive worker reductions fail to
# improve a platform's error rate, the platform enters outage mode: all dispatches
# for that platform are paused for WORKER_OUTAGE_TTL_S seconds.
# At WORKER_CANARY_INTERVAL_S into the outage, one canary dispatch is attempted
# for early recovery detection.
WORKER_OUTAGE_TTL_S                = 3600    # 60-min dispatch pause on outage
WORKER_CANARY_INTERVAL_S           = 1800    # 30 min into outage → try canary dispatch
WORKER_CONSEC_REDUCTIONS_THRESHOLD = 3       # ineffective reductions before outage
WORKER_CONSEC_REDUCTIONS_TTL       = 3600    # TTL for consec_reductions counter (1h)

# Scaling lock: fast_error_check_loop sets this after any error-triggered action.
# slow_throughput_check_loop skips scale-up for any platform with an active lock,
# preventing it from immediately undoing a deliberate error-driven reduction.
WORKER_SCALING_LOCK_TTL            = 1800    # 30 min = WORKER_SLOW_CHECK_INTERVAL_S

# Per-DC in-flight scan tracking (drift-proof ZSET).
# Score = dispatch timestamp.  Entries are released by completion, the reaper
# (claim_stale_work) and sweep_inflight — never by age.
REDIS_INFLIGHT_PREFIX              = "inflight:scans"  # key: {prefix}:{dc_key}

# ── Full scan (Section 9) ─────────────────────────────────────────────────────
# The bloom is the fullscan's "already handled" gate (a hit = no DB insert), so it must outlive several
# fullscan intervals: if it expires, every previously rejected job is DB-checked and re-inserted once.
FULLSCAN_BLOOM_TTL             = int(os.getenv("FULLSCAN_BLOOM_TTL_S", str(7 * 24 * 3600)))   # default 7 days
FULLSCAN_BLOOM_ERROR_RATE      = 0.001      # 0.1% false positive rate
# Initial BF.RESERVE size = jobs fetched this scan * (1 + headroom), never below the floor. The filter is
# scalable, so a board that grows past it still works; this only sets where it starts. No hard cap.
# Hourly retries after a fetch that ended request_failed. Past the limit the scan completes normally with its
# incomplete verdict recorded, so a board that always fails mid-way is not retried forever.
REDIS_FULLSCAN_PARTIAL_PREFIX  = "fullscan:partial_retries"   # key: {prefix}:{company}
FULLSCAN_PARTIAL_MAX_RETRIES   = int(os.getenv("FULLSCAN_PARTIAL_MAX_RETRIES", "3"))
FULLSCAN_PARTIAL_RETRY_TTL_S   = int(os.getenv("FULLSCAN_PARTIAL_RETRY_TTL_S", str(24 * 3600)))   # counter resets after a quiet day

# ── Adaptive seen cache (Section 12 / 13) ────────────────────────────────────
# Per-company Redis SET tracking all job IDs touched by adaptive scan today.
# Prevents redundant DB lookups across multiple adaptive scans within a day.
# Cleared explicitly at the start of each full scan; TTL is a safety net.
REDIS_ADAPTIVE_SEEN_PREFIX     = "adaptive_seen"
ADAPTIVE_SEEN_TTL              = 24 * 3600  # 24h fixed TTL

# ── Redis Streams — two-layer scheduler (Section 5 / 9 redesign) ──────────────
# Architecture: ZSET (scheduling ledger, when is each company due?) +
#               Stream (crash-safe delivery queue, PEL holds in-flight work).
#
# If a worker dies mid-scan the stream message stays in the PEL and is
# reclaimed by XAUTOCLAIM after idle_ms = p95_scan_ms * 3, preventing lost work.
# No separate heartbeat / watchdog needed for scan workers.
# No MAXLEN on these streams: a count cap deletes entries no worker has taken
# (company already ZREM'd → lost).  The scheduler trims delivered entries only
# (stream_backlog).
REDIS_STREAM_ADAPTIVE   = "stream:adaptive"     # adaptive scan delivery stream
REDIS_STREAM_FULLSCAN   = "stream:fullscan"     # full scan delivery stream
STREAM_CONSUMER_GROUP   = "scan-workers"        # shared consumer group for all workers
# Short (0.5s) so workers check pause_event within ~1s of signal.
STREAM_BLOCK_MS         = 500                   # XREADGROUP BLOCK timeout (ms)
# CL: a consumer with no pending messages that has been idle this long belongs
# to a worker that is gone (every restart/respawn creates a new consumer name);
# the scheduler deletes it so the group's consumer list does not grow forever.
STREAM_CONSUMER_PRUNE_IDLE_S = int(os.getenv("STREAM_CONSUMER_PRUNE_IDLE_S", "3600"))
MAX_STREAM_REDELIVERIES = 5                     # reaps of one company (reaped:{op}:{company},
                                                # reset on a successful scan) after which
                                                # the reap logs a repeat-offender warning;
                                                # the backoff itself grows from reap 1
REDIS_REAPED_PREFIX     = "reaped"              # key: {prefix}:{op}:{company} — reaps since last success
REDIS_INFLIGHT_MSG_PREFIX = "inflight:msg"      # key: {prefix}:{op}:{company} — stream id of the
                                                # dispatched message holding the inflight slot

# Worker progress reports (workers/progress.py): while a worker holds a stream
# message it publishes worker:cur:{consumer} = {msg_id, alive_until}.  The deadline
# after each checkpoint is the longest silent gap ever seen between checkpoints for
# that dc_key (high-water mark in the progress:gap hash) x PROGRESS_GAP_FACTOR,
# never below PROGRESS_COLD_GAP_S (also the allowance before any gap is learned and
# for an HTTP read with no timeout).  Past alive_until the owner counts as stalled.
PROGRESS_GAP_FACTOR     = float(os.getenv("PROGRESS_GAP_FACTOR", "3"))
PROGRESS_COLD_GAP_S     = int(os.getenv("PROGRESS_COLD_GAP_S", "600"))
# Watchdog self-heal pacing (D2).  Restarts are counted per ACTION TARGET (every alert
# that restarts the scheduler shares one budget).  Cooldown = minimum gap between two
# restarts of the same target: two watchdog cycles (10 min) so a restart has its
# start-up allowance plus one full check to show an effect.  Block = how long restarts
# of a target stay off after the attempt budget is spent (alert emails continue on
# their own cooldown).
WATCHDOG_HEAL_COOLDOWN_S = int(os.getenv("WATCHDOG_HEAL_COOLDOWN_S", "600"))
WATCHDOG_HEAL_BLOCK_S    = int(os.getenv("WATCHDOG_HEAL_BLOCK_S", "7200"))
# Restart budget per target and the TTL of its attempt counter.
WATCHDOG_HEAL_MAX_ATTEMPTS = int(os.getenv("WATCHDOG_HEAL_MAX_ATTEMPTS", "3"))
WATCHDOG_HEAL_ATTEMPT_WINDOW_S = int(os.getenv("WATCHDOG_HEAL_ATTEMPT_WINDOW_S", "1800"))
# Jobs processed between pause / shutdown checks in a fullscan (the board is
# fetched in one call, so this is the only point where a maintenance pause is honoured).
FULLSCAN_CHUNK_SIZE = int(os.getenv("FULLSCAN_CHUNK_SIZE", "50"))
REDIS_PROGRESS_GAP_HASH = "progress:gap"        # HASH dc_key -> longest silent gap seen (s)
REDIS_WORKER_CUR_PREFIX = "worker:cur"          # key per consumer: current msg + deadline
REDIS_WORKER_HEALTH_STREAM = "worker:health_history"   # STREAM of periodic pool snapshots
WORKER_HEALTH_SNAPSHOT_INTERVAL_S = int(os.getenv("WORKER_HEALTH_SNAPSHOT_INTERVAL_S", "3600"))
WORKER_HEALTH_STREAM_MAXLEN = int(os.getenv("WORKER_HEALTH_STREAM_MAXLEN", "2000"))

# Autofill: length of the question-embedding vectors (the embedding model's output size).
# 0 = do not add the embedding column yet; it also needs pgvector installed (db/schema_autofill.py).
AUTOFILL_EMBEDDING_DIM = int(os.getenv("AUTOFILL_EMBEDDING_DIM", "0"))

# Resume upload on the profile page: biggest file (MB) and allowed file endings (comma separated).
AUTOFILL_RESUME_MAX_MB = int(os.environ.get("AUTOFILL_RESUME_MAX_MB", "5"))
AUTOFILL_RESUME_TYPES = os.environ.get("AUTOFILL_RESUME_TYPES", "pdf,doc,docx")

# Decision log (autofill_decision/): most candidate names kept per field and longest name kept (characters).
AUTOFILL_DECISION_MAX_CANDIDATES = int(os.getenv("AUTOFILL_DECISION_MAX_CANDIDATES", "50"))
AUTOFILL_DECISION_NAME_MAX = int(os.getenv("AUTOFILL_DECISION_NAME_MAX", "300"))

# Check results (autofill_check_result, design 11.6): days the per-pair rows are kept; the run row is kept for good.
AUTOFILL_CHECK_RESULT_KEEP_DAYS = int(os.getenv("AUTOFILL_CHECK_RESULT_KEEP_DAYS", "90"))
# Training pairs (autofill_training, design 6): days a pair is kept once a live model has learned it.
AUTOFILL_TRAINING_KEEP_DAYS = int(os.getenv("AUTOFILL_TRAINING_KEEP_DAYS", "90"))

# Application log (autofill_fill_log/): most fills taken from one message, the largest count or time
# (ms) taken for one number, how old a fill's click time may be (days) and how far ahead of this
# server's clock (minutes; the browser's clock may differ a little).
AUTOFILL_FILL_LOG_MAX_FILLS = int(os.getenv("AUTOFILL_FILL_LOG_MAX_FILLS", "200"))
AUTOFILL_FILL_LOG_MAX_NUMBER = int(os.getenv("AUTOFILL_FILL_LOG_MAX_NUMBER", "86400000"))
AUTOFILL_FILL_LOG_MAX_AGE_DAYS = int(os.getenv("AUTOFILL_FILL_LOG_MAX_AGE_DAYS", "30"))
AUTOFILL_FILL_LOG_CLOCK_SKEW_MINUTES = int(os.getenv("AUTOFILL_FILL_LOG_CLOCK_SKEW_MINUTES", "10"))
AUTOFILL_FILL_LOG_ID_MAX = int(os.getenv("AUTOFILL_FILL_LOG_ID_MAX", "64"))

# The VM's receiver of the autofill server's log lines (scripts/autofill_log_receiver.py). It listens on
# the VM's Tailscale address only: no sign-in, the private link is the proof. HOST must be set (the
# address `tailscale ip -4` shows) or the receiver will not start; PORT and the largest request follow.
AUTOFILL_LOG_RECEIVER_HOST = os.getenv("AUTOFILL_LOG_RECEIVER_HOST", "")
AUTOFILL_LOG_RECEIVER_PORT = int(os.getenv("AUTOFILL_LOG_RECEIVER_PORT", "5056"))
AUTOFILL_LOG_RECEIVER_TIMEOUT_S = float(os.getenv("AUTOFILL_LOG_RECEIVER_TIMEOUT_S", "30"))
AUTOFILL_LOG_RECEIVER_TOTAL_TIMEOUT_S = float(os.getenv("AUTOFILL_LOG_RECEIVER_TOTAL_TIMEOUT_S", "60"))   # a whole request, headers and body
AUTOFILL_LOG_RECEIVER_RECENT_BATCHES = int(os.getenv("AUTOFILL_LOG_RECEIVER_RECENT_BATCHES", "1000"))   # batch ids remembered, to skip a retry
AUTOFILL_LOG_RECEIVER_STATE_FILE = os.getenv("AUTOFILL_LOG_RECEIVER_STATE_FILE", os.path.join("logs", "autofill_receiver_state.json"))   # batch ids and half-written batches, kept over a restart
AUTOFILL_LOG_RECEIVER_MAX_BYTES = int(os.getenv("AUTOFILL_LOG_RECEIVER_MAX_BYTES", "400000"))
AUTOFILL_LOG_RECEIVER_MAX_MSG_CHARS = int(os.getenv("AUTOFILL_LOG_RECEIVER_MAX_MSG_CHARS", "8000"))

# Sign-in (auth/): how long a sign-in lasts, the shortest password, and the password-hash cost.
AUTH_SESSION_DAYS = int(os.getenv("AUTH_SESSION_DAYS", "30"))
AUTH_PASSWORD_MIN_LENGTH = int(os.getenv("AUTH_PASSWORD_MIN_LENGTH", "10"))
AUTH_EMAIL_MAX_LENGTH = int(os.getenv("AUTH_EMAIL_MAX_LENGTH", "254"))  # longest address; longer is refused before any pattern runs
AUTH_SCRYPT_N = int(os.getenv("AUTH_SCRYPT_N", str(2 ** 14)))  # memory/CPU cost, a power of two
# Wrong passwords allowed for one email inside the window before sign-in is refused for the rest of it.
AUTH_MAX_FAILED_SIGNINS = int(os.getenv("AUTH_MAX_FAILED_SIGNINS", "5"))
AUTH_FAILED_WINDOW_MINUTES = int(os.getenv("AUTH_FAILED_WINDOW_MINUTES", "15"))
# Sign-ups hash a password (scrypt), and the public tunnel in front of the API sets no request limit, so the
# service caps them itself: at most AUTH_MAX_SIGNUPS per AUTH_SIGNUP_WINDOW_MINUTES for everyone together.
# Google Form user name -> pipeline user id, from the USER_NAME_MAP env var (JSON, e.g. {"alice": 1, "bob": 3}) so
# real names are never committed. Form Sync writes applications to the account with the mapped id, so sign-up
# must never hand one of those ids to a stranger: they stay free until scripts/add_user.py --user-id takes them.
USER_NAME_MAP = {str(name): int(uid) for name, uid in json.loads(os.getenv("USER_NAME_MAP", "{}")).items()}
RESERVED_USER_IDS = frozenset(USER_NAME_MAP.values())
AUTH_MAX_SIGNUPS =int(os.getenv("AUTH_MAX_SIGNUPS", "20"))
AUTH_SIGNUP_WINDOW_MINUTES = int(os.getenv("AUTH_SIGNUP_WINDOW_MINUTES", "15"))
# Password work (scrypt) one process does at once, for sign-in too; a request that cannot get a slot within
# AUTH_HASH_WAIT_SECONDS is answered "busy" (429). Independent of the email sent, so it cannot lock anyone out.
AUTH_MAX_CONCURRENT_HASHES = int(os.getenv("AUTH_MAX_CONCURRENT_HASHES", "4"))
AUTH_HASH_WAIT_SECONDS = float(os.getenv("AUTH_HASH_WAIT_SECONDS", "5"))
# A pool worker that is alive but has published no heartbeat within
# (slowest start-up seen for its type) x PROGRESS_GAP_FACTOR never finished starting
# and is killed and replaced.  No deadline until one start-up has been observed.
REDIS_START_LATENCY_HASH = "worker:start_latency"   # HASH worker type -> slowest spawn->heartbeat (s)

# ── WARMING lifecycle — new company onboarding (Section 25) ───────────────────
# NEW companies do their first full scan, then WARMING: 3 adaptive polls at a
# fixed 2h interval so the adaptive engine has enough data before going STABLE.
# Tracked by company_poll_stats.warming_polls_remaining (NULL = STABLE).
WARMING_POLLS_COUNT     = 3                     # polls at fixed interval before STABLE
WARMING_INTERVAL_S      = 2 * 3600             # 2h fixed interval during WARMING

# ── Published-email finder (jobs/published_email.py, scripts/find_email.py) ───
# Only addresses a company's own pages print are reported; nothing is guessed.
FIND_EMAIL_PAGE_WORDS     = [w.strip() for w in os.getenv(
    "FIND_EMAIL_PAGE_WORDS", "contact,about,team,career,job,people,company,leadership").split(",") if w.strip()]
FIND_EMAIL_MAX_PAGES      = int(os.getenv("FIND_EMAIL_MAX_PAGES", "15"))     # pages read per company
FIND_EMAIL_TIMEOUT_S      = int(os.getenv("FIND_EMAIL_TIMEOUT_S", "10"))
FIND_EMAIL_MAX_BYTES      = int(os.getenv("FIND_EMAIL_MAX_BYTES", str(2 * 1024 * 1024)))  # bytes read per page or robots.txt
FIND_EMAIL_MAX_REDIRECTS  = int(os.getenv("FIND_EMAIL_MAX_REDIRECTS", "5"))  # hops followed for one address, each checked against robots.txt
FIND_EMAIL_CONTEXT_LEVELS = int(os.getenv("FIND_EMAIL_CONTEXT_LEVELS", "4")) # how far up the page a name may sit from its address
FIND_EMAIL_CONTEXT_CHARS  = int(os.getenv("FIND_EMAIL_CONTEXT_CHARS", "300"))
FIND_EMAIL_ROBOTS_TOKEN   = os.getenv("FIND_EMAIL_ROBOTS_TOKEN", "recruiter-pipeline-email-finder")  # the name robots.txt groups match; always inside the User-Agent
FIND_EMAIL_USER_AGENT     = os.getenv("FIND_EMAIL_USER_AGENT", f"Mozilla/5.0 (compatible; {FIND_EMAIL_ROBOTS_TOKEN})")
