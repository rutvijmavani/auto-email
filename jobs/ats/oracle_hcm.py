# jobs/ats/oracle_hcm.py — Oracle HCM Cloud API client
# Date field: PostedDate (RELIABLE — original posting date)
# Used by: JPMorgan Chase, Goldman Sachs, and other enterprise companies
#
# URL format: {slug}.fa.oraclecloud.com/hcmUI/CandidateExperience/
#             en/sites/{site_id}/jobs

import html
import json
import logging
import re
from datetime import datetime

import requests

from config import ORACLE_HCM_MAX_PAGES
from jobs.ats.base import fetch_json
from jobs.utils import CLEAN_HTML_MAX_LENGTH, clean_html
from logger import get_logger

logger = get_logger(__name__)

# Why the page loop ended — STOP_* are shared with jobs/ats/fetch_report.py (re-exported here)
from jobs.ats.fetch_report import (  # noqa: E402
    FetchReport, STOP_ALL_PAGES, STOP_EARLY_EXIT, STOP_EMPTY_PAGE, STOP_NO_CONFIG, STOP_PAGE_CAP,
    STOP_REPEAT_PAGE, STOP_REQUEST_FAILED, TOTAL_ATS, attach, failed,
)


# Oracle HCM REST API endpoint
# Correct finder format discovered from browser XHR inspection:
#   finder=findReqs;siteNumber={site_id},limit={limit},offset={offset}
# Parameters are semicolon-separated key=value pairs inside the finder value
#
# URL variants:
#   Standard: {slug}.fa.oraclecloud.com                (JPMorgan)
#   Regional: {slug}.fa.{region}.oraclecloud.com       (Goldman Sachs → us2)
#   OCS:      {slug}.fa.ocs.oraclecloud.com            (Akamai, Nokia)
def _host(slug, region, ocs=False):
    """Tenant host: ocs → {slug}.fa.ocs.oraclecloud.com, region → {slug}.fa.{region}.oraclecloud.com,
    neither → {slug}.fa.oraclecloud.com."""
    if ocs:
        return f"{slug}.fa.ocs.oraclecloud.com"
    if region:
        return f"{slug}.fa.{region}.oraclecloud.com"
    return f"{slug}.fa.oraclecloud.com"


def _build_oracle_url(slug, region, site_id, limit, offset, ocs=False):
    """Build Oracle HCM API URL handling optional region/OCS subdomain.

    IMPORTANT: limit and offset must be inside the finder value
    as semicolon-separated params, NOT as separate URL params.
    Verified via browser XHR inspection on jpmc.fa.oraclecloud.com
    """
    host = _host(slug, region, ocs)
    # Build finder value with limit+offset embedded
    from urllib.parse import quote
    finder = (
        f"findReqs;siteNumber={site_id},"
        f"limit={limit},"
        f"offset={offset},"
        f"sortBy=POSTING_DATES_DESC"
    )
    return (
        f"https://{host}/hcmRestApi/resources/latest/"
        f"recruitingCEJobRequisitions?"
        f"onlyData=true&"
        f"expand=requisitionList.workLocation,"
        f"requisitionList.otherWorkLocations,"
        f"requisitionList.secondaryLocations,"
        f"requisitionList.requisitionFlexFields&"
        f"finder={quote(finder)}"
    )

def _build_careers_url(slug, region, site_id, ocs=False):
    """Build Oracle HCM careers page URL."""
    host = _host(slug, region, ocs)
    return f"https://{host}/hcmUI/CandidateExperience/en/sites/{site_id}/jobs"


def _build_detail_url(slug, region, site_id, req_id, ocs=False):
    """One job's full record (verified without cookies on jpmc.fa.oraclecloud.com, 2026-12-12)."""
    from urllib.parse import quote
    finder = f'ById;Id="{req_id}",siteNumber={site_id}'
    return (
        f"https://{_host(slug, region, ocs)}/hcmRestApi/resources/latest/"
        f"recruitingCEJobRequisitionDetails?onlyData=true&finder={quote(finder)}"
    )


def detect(company, domain):
    """
    Detect Oracle HCM tenant from company career page.
    Follows documented pipeline:
      company.com/careers -> oraclecloud URL -> tenant -> organizationName

    Returns slug_info dict or None.
    """
    import re
    import requests

    CAREER_PATHS = [
        "/careers",
        "/careers/",
        "/jobs",
        "/about/careers",
        "/company/careers",
        "/en/careers",
        "/global/careers",
        "/us/careers",
        "/about-us/careers",
        "/join-us",
        "/work-with-us",
        "/opportunities",
        "/career",
    ]
    HEADERS = {"User-Agent": "Mozilla/5.0"}

    if not domain:
        return None

    domain = re.sub(r"^https?://", "", domain).rstrip("/")
    # company is used for logging context
    logger.debug("Oracle detect: company=%s domain=%s", company, domain)

    # Steps 1+2: Visit career pages, find oraclecloud URL in HTML
    oracle_url = None
    # Match: {tenant}.fa.oraclecloud.com or {tenant}.fa.{region}.oraclecloud.com
    oracle_pattern = re.compile(
        r"https://[a-zA-Z0-9-]+\.fa(?:\.[a-z0-9]+)?\.oraclecloud\.com"
        r"/hcmUI/CandidateExperience[^\s\"'<>]*"
    )

    for path in CAREER_PATHS:
        try:
            resp = requests.get(
                f"https://{domain}{path}",
                headers=HEADERS, timeout=8,
                allow_redirects=True
            )
            if resp.status_code != 200:
                continue
            # Check 1: final redirect URL points directly to Oracle
            if oracle_pattern.search(resp.url):
                m = oracle_pattern.search(resp.url)
                oracle_url = m.group(0)
                break
            # Check 2: Oracle URL embedded in page HTML
            match = oracle_pattern.search(resp.text)
            if match:
                oracle_url = match.group(0)
                break
        except Exception as e:
            logger.debug("Oracle career page fetch failed %s%s: %s",
                         domain, path, e)
            continue

    if not oracle_url:
        return None

    # Step 3: Extract tenant/region/site_id from URL
    from jobs.ats.patterns import match_ats_pattern
    result = match_ats_pattern(oracle_url)
    if not result or result["platform"] != "oracle_hcm":
        return None

    try:
        slug_info = json.loads(result["slug"])
    except (ValueError, TypeError):
        return None

    # URL was found on company's own career page — it IS their tenant
    # No further API validation needed (company domain = ground truth)
    return slug_info


def _discover_site_id(slug, region, ocs=False):
    """
    Auto-discover the career site code for an Oracle HCM tenant.

    Called when the slug was detected from a JS fingerprint URL (no /sites/ in URL)
    and site_id was not captured at detection time.

    Oracle HCM exposes its site list at:
      /hcmRestApi/resources/latest/recruitingCESites?onlyData=true

    Returns the SiteNumber of the first active external site, or "" on failure.
    Typical values: "CX_1", "CX_1001", "CX_MAIN", "ERlive" …
    """
    host = _host(slug, region, ocs)

    url = f"https://{host}/hcmRestApi/resources/latest/recruitingCESites?onlyData=true"
    data = fetch_json(url, platform="oracle_hcm")
    if not data:
        return ""

    items = data.get("items", [])
    # Pick first active external site; fall back to first item if no status field
    for item in items:
        site_num = item.get("SiteNumber") or item.get("siteNumber") or item.get("SiteCode") or ""
        if site_num:
            return str(site_num).rstrip("/")

    return ""


def fetch_jobs(slug_info, company, stop_check=None):
    """
    Fetch all jobs for company from Oracle HCM.
    slug_info = {"slug": "jpmc", "site": "CX_1001"}
    Returns list of normalized job dicts.

    stop_check (adaptive scan only): called with each page's normalized jobs; True ends paging
    with STOP_EARLY_EXIT. The last page stays STOP_ALL_PAGES. Fullscan passes none.
    """
    if isinstance(slug_info, str):
        try:
            slug_info = json.loads(slug_info)
        except (json.JSONDecodeError, TypeError):
            return failed(STOP_NO_CONFIG, "slug_info is not valid JSON")

    slug    = slug_info.get("slug", "")
    site_id = slug_info.get("site", "")
    region  = slug_info.get("region", "")
    ocs     = slug_info.get("ocs", False)

    if not slug:
        return failed(STOP_NO_CONFIG, "slug_info has no slug")

    # site="" means the tenant was detected from a JS asset URL (custom-domain career page)
    # and /sites/{id} was not present — auto-discover the site number via the sites API.
    if not site_id:
        logger.debug("Oracle HCM: site_id missing for %r, attempting auto-discovery", slug)
        site_id = _discover_site_id(slug, region, ocs=ocs)
        if not site_id:
            logger.warning("Oracle HCM: could not discover site_id for slug=%r — skipping", slug)
            return failed(STOP_NO_CONFIG, "site_id not discoverable")
        logger.info("Oracle HCM: auto-discovered site_id=%r for slug=%r", site_id, slug)

    all_jobs    = []
    out         = []            # normalized jobs, built page by page
    seen_ids    = set()
    offset      = 0
    limit       = 200
    total       = None          # items[0].TotalJobsCount, read from page 1
    stop_reason = STOP_ALL_PAGES
    pages       = 0

    for _ in range(ORACLE_HCM_MAX_PAGES):
        url  = _build_oracle_url(slug, region, site_id, limit, offset, ocs=ocs)
        data = fetch_json(url, platform="oracle_hcm")  # tracked for api_health
        pages += 1
        if not data:
            stop_reason = STOP_REQUEST_FAILED
            break

        items = data.get("items", [])
        if not items:
            stop_reason = STOP_EMPTY_PAGE
            break

        # Oracle always returns 1 item wrapper — jobs are in requisitionList
        if total is None:
            try:
                total = int(items[0].get("TotalJobsCount"))
            except (TypeError, ValueError):
                total = None
        reqs = items[0].get("requisitionList", [])
        if not reqs:
            stop_reason = STOP_EMPTY_PAGE
            break

        new = 0
        page_raw = []
        for j in reqs:
            key = j.get("Id") or j.get("ExternalJobId") or j.get("RequisitionId")
            if key is not None:
                if key in seen_ids:
                    continue
                seen_ids.add(key)
            all_jobs.append(j)
            page_raw.append(j)
            new += 1
        if new == 0:
            stop_reason = STOP_REPEAT_PAGE
            break

        page_jobs = [_normalize(j, company, slug_info, slug, site_id)
                     for j in page_raw if j.get("Title")]
        out.extend(page_jobs)
        offset += len(reqs)

        # Done once the reported total is reached; with no total, a short
        # page is the only end signal.
        if total is not None:
            if offset >= total:
                break
        elif len(reqs) < limit:
            break
        if stop_check is not None and stop_check(page_jobs):
            stop_reason = STOP_EARLY_EXIT
            break
    else:
        stop_reason = STOP_PAGE_CAP

    if stop_reason == STOP_EARLY_EXIT:
        logger.info("oracle_hcm: %s early exit at %d of %s jobs", slug, len(all_jobs), total)
    elif total is not None and len(all_jobs) < total:
        logger.warning("oracle_hcm: %s fetched %d distinct of %d reported (stop=%s)",
                       slug, len(all_jobs), total, stop_reason)
    elif stop_reason != STOP_ALL_PAGES:
        logger.warning("oracle_hcm: %s stopped early at %d jobs (stop=%s, reported=%s)",
                       slug, len(all_jobs), stop_reason, total)

    return attach(out, FetchReport(
        stop_reason      = stop_reason,
        pages            = pages,
        fetched_distinct = len(seen_ids) if seen_ids else len(all_jobs),
        unusable         = len(all_jobs) - len(out),
        reported_total   = total,
        total_source     = TOTAL_ATS if total is not None else None,
        repeated_pages   = 1 if stop_reason == STOP_REPEAT_PAGE else 0,
    ))


def _normalize(job, company, slug_info, slug, site_id):
    """Normalize Oracle HCM job to standard format."""
    posted_at = None
    posted    = job.get("PostedDate")
    if posted:
        try:
            posted_at = datetime.fromisoformat(
                posted.replace("Z", "+00:00")
            )
        except (ValueError, AttributeError):
            posted_at = None

    # Location
    primary  = job.get("PrimaryLocation", "")
    location = primary if primary else ""

    # Country code (Tier 1 gate)
    # PrimaryLocationCountry is an ISO alpha-2 code present on every listing
    # ("US", "TR", "IN", "GB" …) — far more reliable than text-parsing PrimaryLocation.
    # Stored as _country_code; job_monitor's listing-level alpha-2 gate uses it
    # to drop non-US jobs before any further processing.
    country_code = (job.get("PrimaryLocationCountry") or "").strip().upper()

    # Build job URL
    req_id  = job.get("Id", "") or \
            job.get("ExternalJobId", "") or \
            job.get("RequisitionId", "")
    region  = slug_info.get("region", "") if isinstance(slug_info, dict) else ""
    ocs     = slug_info.get("ocs", False) if isinstance(slug_info, dict) else False
    job_url = (
        f"{_build_careers_url(slug, region, site_id, ocs=ocs).rstrip('/jobs')}"
        f"/job/{req_id}"
        if req_id else
        _build_careers_url(slug, region, site_id, ocs=ocs)
    )

    return {
        "company":       company,
        "title":         job.get("Title", ""),
        "job_url":       job_url,
        "location":      location,
        "posted_at":     posted_at,
        "job_id":        str(req_id) if req_id else "",
        "description":   job.get("ShortDescriptionStr", ""),  # teaser; fetch_job_detail() replaces it
        "ats":           "oracle_hcm",
        "_country_code": country_code,
        "_detail_url":   (_build_detail_url(slug, region, site_id, req_id, ocs=ocs)
                          if req_id and site_id else ""),
    }


# Description-bearing fields of the detail record, in reading order.
_DESCRIPTION_FIELDS = (
    "CorporateDescriptionStr", "OrganizationDescriptionStr", "ExternalDescriptionStr",
    "ExternalResponsibilitiesStr", "ExternalQualificationsStr",
)


# An escaped, complete HTML tag ("&lt;p&gt;", "&lt;/li&gt;", "&lt;a href=x&gt;") with a real tag name, anywhere in
# the field (text can come before the first one). The "<" and ">" may be named ("&lt;") or numeric ("&#60;",
# "&#x3c;"). A literal like "&lt;String&gt;", "a&lt;b" or a double-escaped "&amp;lt;p&amp;gt;" is plain text.
_LT = r"(?:&lt;|&#0*60;|&#x0*3c;)"
_GT = r"(?:&gt;|&#0*62;|&#x0*3e;)"
_ESCAPED_MARKUP = re.compile(
    _LT + r"/?(?:p|br|div|span|ul|ol|li|b|i|u|em|strong|h[1-6]"
    r"|table|thead|tbody|tfoot|tr|td|th|caption|a|blockquote|pre|code|hr|section|article|font|small|sub|sup)"
    r"(?:\s[^<>]*?)?/?" + _GT,
    re.IGNORECASE)


def _field_text(value):
    """One description field as plain text. Three shapes arrive:
    real HTML: clean_html reads it, decoding entities in the text only (a literal "&lt;String&gt;" shows as <String>);
    markup sent escaped ("&lt;p&gt;...&lt;/p&gt;", no "<" and an escaped tag somewhere in it): decoded once, then read as HTML;
    plain text: its escaped literals are decoded for display (never read as HTML), then the whole text is
    normalized and stripped, and only then cut to the length limit, so the cut cannot leave half an entity."""
    if "<" in value:
        return clean_html(value)
    if _ESCAPED_MARKUP.search(value):
        return clean_html(html.unescape(value))
    decoded = re.sub(r"\n{3,}", "\n\n", html.unescape(value)).strip()   # a field that is only "&nbsp;" decodes to blank: left out
    return decoded[:CLEAN_HTML_MAX_LENGTH]


def fetch_job_detail(job):
    """
    Fill the full description from Oracle's job-detail record (the listing holds a teaser only).
    Called only for NEW jobs. Title, location and date are already set from the listing.

    job must hold _detail_url (set by _normalize). Returns the job unchanged when the request
    fails or the record holds no text, so the teaser stays.
    """
    url = job.get("_detail_url", "")
    if not url:
        return job

    try:
        data = fetch_json(url, platform="oracle_hcm")
    except requests.exceptions.RequestException as e:   # fetch_json handles only timeouts and connection errors
        logger.warning("oracle_hcm: job detail request failed (%s): %s", url, e)
        return job
    items = data.get("items") if isinstance(data, dict) else None
    record = items[0] if isinstance(items, list) and items else None
    if not isinstance(record, dict):
        return job   # malformed reply: keep the teaser

    parts = [_field_text(v) for v in (record.get(f) for f in _DESCRIPTION_FIELDS) if isinstance(v, str) and v]
    text  = "\n\n".join(p for p in parts if p)   # (fields with no text are left out)
    if not text:
        return job

    job = dict(job)
    job["description"] = text
    return job