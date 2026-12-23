# jobs/ats/registry.py — Single source of truth for all ATS platforms.
#
# Adding a new ATS = add ONE entry here + create the module.
# No other shared file (job_monitor, ats_detector, pipeline) needs touching.
#
# Each entry defines:
#   module          Python module that implements the platform protocol
#   slug_type       "string" | "json"  — how the slug is stored in DB
#   detect_phases   Phases that can find this platform during ATS detection
#                   "sitemap"     → Phase 1 (ats_sitemap.py)
#                   "api"         → Phase 2 (ats_verifier.py name probe)
#                   "career_page" → Phase 3 (career_page.py HTML scan)
#   site_search     Google/Bing site: query used in career-page scan;
#                   None = platform not findable via search
#   listing_filter  "full"       → filter_jobs()  (title + location at listing)
#                   "title_only" → filter_jobs_title_only() (location deferred
#                                  to detail fetch — listing location absent/vague)
#   has_detail      True  → module exposes fetch_job_detail(job) -> dict
#                   False → all data available at listing stage
#   country_source  Documentation of where country data comes from:
#                   "text"       → plain-text location, use is_us_location()
#                   "alpha2"     → ISO alpha-2 code; module exposes
#                                  get_country_code(job) -> str
#                   "descriptor" → full country name embedded in location
#                                  string by the detail normaliser;
#                                  is_us_location() works fine

from jobs.ats import (
    greenhouse, lever, ashby, smartrecruiters, workday,
    oracle_hcm, icims, jobvite, avature, phenom,
    talentbrew, sitemap, successfactors, google,
    taleo, eightfold, jibe, custom_career, adp, paycom, paradox,
)

ATS_REGISTRY = {

    # ── Group A: listing-complete (title + location filter at listing stage) ──

    "greenhouse": {
        "module":          greenhouse,
        "slug_type":       "string",
        "detect_phases":   ["api"],
        "site_search":     "site:boards.greenhouse.io OR site:job-boards.greenhouse.io",
        "listing_filter":  "full",
        "has_detail":      False,
        "country_source":  "text",
    },

    "lever": {
        "module":          lever,
        "slug_type":       "string",
        "detect_phases":   ["api"],
        "site_search":     "site:jobs.lever.co",
        "listing_filter":  "full",
        "has_detail":      False,
        "country_source":  "text",
    },

    "ashby": {
        "module":          ashby,
        "slug_type":       "string",
        "detect_phases":   ["api"],
        "site_search":     "site:jobs.ashbyhq.com",
        "listing_filter":  "full",
        "has_detail":      False,
        "country_source":  "text",
    },

    "oracle_hcm": {
        # PrimaryLocationCountry gives ISO alpha-2 on every listing ("US","TR","IN" …)
        # → listing-level alpha-2 gate in job_monitor drops non-US before filter_jobs().
        # listing_filter="full" still runs after the alpha-2 gate for title + text location.
        # The listing description is ShortDescriptionStr (teaser); the detail fetch fills the full
        # description only (location/country/date are set at listing).
        "module":          oracle_hcm,
        "slug_type":       "json",
        "detect_phases":   ["career_page"],
        "site_search":     "site:oraclecloud.com/hcmUI",
        "listing_filter":  "full",
        "has_detail":      True,
        "country_source":  "alpha2",
    },

    "successfactors": {
        "module":          successfactors,
        "slug_type":       "json",
        "detect_phases":   ["api"],
        "site_search":     "site:successfactors.com OR site:jobs2web.com",
        "listing_filter":  "full",
        "has_detail":      False,
        "country_source":  "text",
    },

    "google": {
        "module":          google,
        "slug_type":       "json",
        "detect_phases":   ["sitemap"],
        "site_search":     None,
        "listing_filter":  "full",
        "has_detail":      False,
        "country_source":  "text",
    },

    "jibe": {
        # country_code field in API response gives ISO alpha-2 ("US", "IN", "GB" …)
        # on every listing → listing-level alpha-2 gate drops non-US before filter_jobs().
        "module":          jibe,
        "slug_type":       "string",
        "detect_phases":   ["career_page"],
        "site_search":     None,
        "listing_filter":  "full",
        "has_detail":      False,
        "country_source":  "alpha2",
    },

    # ── Group B: detail-required, structured country code ────────────────────
    # listing_filter="full" here means location is reliable at listing level;
    # get_country_code() provides a belt-and-suspenders check after detail.

    "smartrecruiters": {
        # fullLocation in listing has complete country name → filter_jobs() works.
        # Detail fetch is for description only (does not change location).
        # get_country_code() uses the alpha-2 code stored at listing time as a
        # secondary gate to catch "Remote but country=IN" edge cases.
        "module":          smartrecruiters,
        "slug_type":       "string",
        "detect_phases":   ["api"],
        "site_search":     "site:jobs.smartrecruiters.com",
        "listing_filter":  "full",
        "has_detail":      True,
        "country_source":  "alpha2",
    },

    "icims": {
        # Listing location is always empty — must defer to detail.
        # JSON-LD addressCountry gives ISO alpha-2; module stores it as
        # _country_code and exposes get_country_code().
        "module":          icims,
        "slug_type":       "string",
        "detect_phases":   ["career_page"],
        "site_search":     "site:icims.com careers",
        "listing_filter":  "title_only",
        "has_detail":      True,
        "country_source":  "alpha2",
    },

    # ── Group C: detail-required, text-based country detection ───────────────

    "workday": {
        # locationsText ("2 Locations", "London") too vague for listing filter.
        # Detail provides jobRequisitionLocation.country.alpha2Code ("US"/"IN")
        # stored as _country_code — used as Tier 1 gate in job_monitor.
        # Falls back to is_us_location() on descriptor-embedded location string
        # for tenants that omit alpha2Code.
        "module":          workday,
        "slug_type":       "json",
        "detect_phases":   ["sitemap", "career_page"],
        "site_search":     "site:myworkdayjobs.com OR site:myworkdaysite.com",
        "listing_filter":  "title_only",
        "has_detail":      True,
        "country_source":  "alpha2",
    },

    "jobvite": {
        "module":          jobvite,
        "slug_type":       "string",
        "detect_phases":   ["career_page"],
        "site_search":     "site:jobs.jobvite.com",
        "listing_filter":  "title_only",
        "has_detail":      True,
        "country_source":  "text",
    },

    "avature": {
        "module":          avature,
        "slug_type":       "json",
        "detect_phases":   ["career_page"],
        "site_search":     None,
        "listing_filter":  "title_only",
        "has_detail":      True,
        "country_source":  "text",
    },

    "phenom": {
        # JSON-LD addressCountry uses full official names ("United States of America").
        # fetch_job_detail() normalises via country_to_alpha2() → _country_code.
        # Post-detail alpha-2 gate in job_monitor drops non-US before text scan.
        "module":          phenom,
        "slug_type":       "json",
        "detect_phases":   ["api"],
        "site_search":     None,
        "listing_filter":  "title_only",
        "has_detail":      True,
        "country_source":  "alpha2",
    },

    "talentbrew": {
        # JSON-LD addressCountry is inconsistent across tenants: alpha-2 ("IN"),
        # alpha-3 ("USA"), or full name. fetch_job_detail() normalises all formats
        # via country_to_alpha2() → _country_code for the post-detail alpha-2 gate.
        "module":          talentbrew,
        "slug_type":       "json",
        "detect_phases":   ["career_page"],
        "site_search":     None,
        "listing_filter":  "title_only",
        "has_detail":      True,
        "country_source":  "alpha2",
    },

    "sitemap": {
        "module":          sitemap,
        "slug_type":       "json",
        "detect_phases":   ["sitemap"],
        "site_search":     None,
        "listing_filter":  "title_only",
        "has_detail":      True,
        "country_source":  "descriptor",
    },

    "taleo": {
        "module":          taleo,
        "slug_type":       "json",
        "detect_phases":   ["career_page"],
        "site_search":     None,
        "listing_filter":  "title_only",
        "has_detail":      True,
        "country_source":  "text",
    },

    "eightfold": {
        # standardizedLocations entries follow "City, State, CountryCode" format.
        # _extract_country_code() parses the trailing alpha-2 → _country_code.
        # listing-level alpha-2 gate drops non-US before any detail fetch.
        # "IN" (India) would otherwise conflict with Indiana in Signal 3 text scan.
        # Detail fetch is for description only (location/country set at listing).
        "module":          eightfold,
        "slug_type":       "json",
        "detect_phases":   ["career_page"],
        "site_search":     None,
        "listing_filter":  "full",
        "has_detail":      True,
        "country_source":  "alpha2",
    },

    "adp": {
        # Full description + location available at listing level — no detail fetch.
        # Location: "Charlotte, North Carolina, USA" / "Mississauga, Ontario, CAN".
        # country.codeValue is alpha-3 ("USA", "CAN") — get_country_code() converts
        # to alpha-2 ("US", "CA") for the listing-level country gate.
        "module":          adp,
        "slug_type":       "string",
        "detect_phases":   ["career_page", "api"],
        "site_search":     "site:myjobs.adp.com",
        "listing_filter":  "full",
        "has_detail":      False,
        "country_source":  "alpha2",
    },

    "paycom": {
        # Listing includes "locations" text ("Cranberry Township , PA") — filter at listing.
        # Description and authoritative location require detail fetch.
        # Slug is JSON {"host": "...", "key": "..."} — host and portal key vary per tenant.
        "module":         paycom,
        "slug_type":      "json",
        "detect_phases":  [],
        "site_search":    None,
        "listing_filter": "full",
        "has_detail":     True,
        "country_source": "text",
    },

    "paradox": {
        # Paradox (Olivia) careers site on the tenant's own domain (careers.fedex.com).
        # Listing rows carry locations[].countryAbbr (alpha-2) → stored as _country_code, so the
        # listing-level alpha-2 gate drops non-US before any detail fetch. Description and posted date
        # exist only on the detail page (JSON-LD JobPosting). Slug is JSON {"host": "..."}.
        "module":          paradox,
        "slug_type":       "json",
        "detect_phases":   ["career_page"],
        "site_search":     None,
        "listing_filter":  "full",
        "has_detail":      True,
        "country_source":  "alpha2",
    },

    # ── Custom: catch-all for companies with curl-captured ATS configs ────────

    "custom": {
        "module":          custom_career,
        "slug_type":       "json",
        "detect_phases":   [],        # no auto-detection; curl must be captured
        "site_search":     None,
        "listing_filter":  "title_only",   # be conservative; varies per config
        "has_detail":      True,           # conditional on slug config
        "country_source":  "text",
    },
}


# ─────────────────────────────────────────────────────────────────────────────
# Convenience accessors (used by job_monitor, ats_detector, pipeline, etc.)
# ─────────────────────────────────────────────────────────────────────────────

def get_module(platform: str):
    """Return the ATS module for platform, or None if unknown."""
    entry = ATS_REGISTRY.get(platform)
    return entry["module"] if entry else None


def get_config(platform: str) -> dict:
    """Return the full registry entry for platform, or {} if unknown."""
    return ATS_REGISTRY.get(platform, {})


# Platforms whose LISTING response carries a posting date that is the original posting date
# (verified in each module / against live feeds 2026-11-03). Only these may be date-filtered at
# scan time. Everything else is treated as undated at the listing and decided by the detail worker:
#   - detail-only dates: icims, avature, jobvite, phenom, talentbrew, paradox, paycom
#   - adp: posted_at is always None at listing level
#   - taleo: the date column is tenant-configured with no header (some tenants have none at all,
#     others could show a closing/updated date) -- cannot be trusted
#   - sitemap / custom / generic career pages: lastmod or a configurable field, not a posting date
LISTING_DATE_RELIABLE = frozenset({
    "greenhouse", "lever", "ashby", "smartrecruiters", "oracle_hcm", "jibe",
    "successfactors", "workday", "google", "eightfold",
})


def has_reliable_listing_date(platform: str) -> bool:
    """True when the platform's listing `posted_at` is the original posting date (see above)."""
    return platform in LISTING_DATE_RELIABLE


def all_platforms() -> list:
    """Return list of all supported platform names."""
    return list(ATS_REGISTRY.keys())


def is_supported(platform: str) -> bool:
    """Return True if platform is in the registry."""
    return platform in ATS_REGISTRY


# ─────────────────────────────────────────────────────────────────────────────
# Slug / detail-fetch helpers (used by adaptive scan_worker + detail_worker)
# ─────────────────────────────────────────────────────────────────────────────

import inspect as _inspect
import json as _json


def accepts_stop_check(ats_module) -> bool:
    """
    True when the feeder's fetch_jobs takes the optional `stop_check` page callback (adaptive early
    exit). Feeders are converted one at a time; scan_worker passes the callback only to those that
    declare it, so an unconverted feeder keeps reading the whole board.
    """
    try:
        return "stop_check" in _inspect.signature(ats_module.fetch_jobs).parameters
    except (TypeError, ValueError, AttributeError):
        return False


# Keys each json-slug platform's fetch_jobs cannot run without. Anything else has a default or is
# auto-discovered at fetch time (oracle_hcm site, talentbrew tenant_id, taleo portal_id, workday path,
# phenom sitemap, avature path). Checked when a slug is written by hand (--override, Discover edit):
# a slug missing one of these is stored fine and then silently scans nothing.
SLUG_REQUIRED_KEYS = {
    "workday":        ("slug", "wd"),
    "oracle_hcm":     ("slug",),
    "successfactors": ("slug", "dc", "region"),
    "avature":        ("base",),
    "phenom":         ("base",),
    "talentbrew":     ("base",),
    "sitemap":        ("url",),
    "taleo":          ("company",),
    "eightfold":      ("slug",),
    "paycom":         ("host", "key"),
    "paradox":        ("host",),
    "google":         (),            # one global feed — the slug is ignored
}


def parse_slug(platform: str, slug: str, config: dict):
    """
    Parse the raw DB slug into the form each ATS module expects.

    slug_type="string" → the bare slug (str). `override_ats` stores manual overrides as a JSON blob
                         {"_manual": true, "_platform": ..., "slug": "acme"} (the _manual flag stops
                         re-detection), so a blob is unwrapped to its "slug" value here — passing it
                         through would put the whole JSON into the ATS URL.
    slug_type="json"   → json.loads(slug); platform-specific defaults on error.

    Returns a string or dict.
    """
    if config.get("slug_type") != "json":
        if isinstance(slug, str) and slug.lstrip().startswith("{"):
            try:
                blob = _json.loads(slug)
            except (_json.JSONDecodeError, TypeError):
                return slug
            inner = blob.get("slug") if isinstance(blob, dict) else None
            if isinstance(inner, str) and inner.strip():
                return inner.strip()
        return slug
    try:
        slug_info = _json.loads(slug)
        if platform == "workday" and "path" not in slug_info:
            slug_info["path"] = "careers"
        return slug_info
    except (_json.JSONDecodeError, TypeError):
        defaults = {
            "workday":    {"slug": slug or "", "wd": "wd5", "path": "careers"},
            "oracle_hcm": {"slug": slug or "", "site": ""},
        }
        return defaults.get(platform, {})


def detail_key_present(platform: str, key: str, job: dict) -> bool:
    """
    True when `key` of a detail payload / job dict counts as present.

    Truthiness for every key except Workday `_wd`, where "" is the bare host ({slug}.myworkdayjobs.com)
    and only a missing key is an error (workday.wd_present). One predicate so scan_worker,
    fullscan, detail_worker and should_fetch_detail cannot drift apart.
    """
    if platform == "workday" and key == "_wd":
        return workday.wd_present(job.get("_wd"), job.get("_site"))
    return bool(job.get(key))


def should_fetch_detail(job: dict, platform: str, config: dict,
                         slug_info=None) -> bool:
    """
    Return True if fetch_job_detail() should be called for this job.

    Mirrors _should_fetch_detail() from jobs/job_monitor.py with the
    same platform-specific preconditions.
    """
    if not config.get("has_detail"):
        return False

    # Platforms that require a specific key in the job dict
    required_keys = {
        "icims":           "_base_url",
        "jobvite":         "_slug",
        "smartrecruiters": "_company_slug",
        "oracle_hcm":      "_detail_url",
    }
    if platform == "taleo":
        return bool(job.get("_contest_no") and job.get("_base_url"))
    key = required_keys.get(platform)
    if key is not None:
        return bool(job.get(key))

    # Workday: fetch_job_detail() guard requires ALL of _external_path, _slug,
    # _wd, and _path.  Gating only on _external_path (the detail URL) is not
    # enough — if _slug or _wd are missing (malformed stored ats_slug), the
    # guard fires silently and returns the job unchanged with no enrichment.
    if platform == "workday":
        return bool(
            job.get("_external_path")
            and job.get("_slug")
            and detail_key_present("workday", "_wd", job)
            and job.get("_path")
        )

    if platform == "sitemap":
        return bool(job.get("job_url")) and job.get("_feed_type") != "xml"

    if platform == "custom":
        return bool(
            slug_info
            and isinstance(slug_info, dict)
            and slug_info.get("detail")
            and not job.get("description")
        )

    return bool(job.get("job_url"))
