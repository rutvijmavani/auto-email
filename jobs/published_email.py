"""
jobs/published_email.py - emails a company has PUBLISHED on its own website.

Nothing is guessed. An address is returned only when a page of the company's domain prints it
(a mailto link, plain text, or Cloudflare's hidden-address form). Each result says which page printed it
and whether the person's name sits next to it on that page.
"""
import re
from urllib import robotparser
from urllib.parse import urljoin, urlparse

from bs4 import BeautifulSoup

from config import (FIND_EMAIL_CONTEXT_CHARS, FIND_EMAIL_CONTEXT_LEVELS, FIND_EMAIL_MAX_PAGES,
                    FIND_EMAIL_PAGE_WORDS, FIND_EMAIL_TIMEOUT_S, FIND_EMAIL_USER_AGENT)
from jobs.http_safe import make_safe_session
from logger import get_logger

logger = get_logger(__name__)

_EMAIL = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)+")


def decode_cloudflare(hex_text: str) -> str:
    """Cloudflare hides addresses as hex: the first byte is the key every other byte is XORed with."""
    key = int(hex_text[:2], 16)
    return "".join(chr(int(hex_text[i:i + 2], 16) ^ key) for i in range(2, len(hex_text), 2))


def _on_domain(email: str, domain: str) -> bool:
    host = email.rsplit("@", 1)[-1].lower()
    return host == domain or host.endswith("." + domain)


def _name_words(name: str) -> list:
    return re.findall(r"[a-z]+", name.lower())


def _names_person(context: str, name: str) -> bool:
    """True when every word of the name is a whole word in the text around the address."""
    words = set(re.findall(r"[a-z]+", context.lower()))
    wanted = _name_words(name)
    return bool(wanted) and all(w in words for w in wanted)


def _addresses_in(tag) -> set:
    """Every address a block of the page prints (text and mailto links)."""
    found = {m.lower() for m in _EMAIL.findall(tag.get_text(" ", strip=True))}
    for link in tag.select('a[href^="mailto:" i]'):
        found.add(link["href"][7:].split("?", 1)[0].lower())
    return found


def _context(node) -> str:
    """The text around an address: the closest enclosing block that is still short and prints no other
    address (a block with two addresses cannot tell which of them a name belongs to)."""
    best = node.get_text(" ", strip=True)
    parent = node.parent
    for _ in range(FIND_EMAIL_CONTEXT_LEVELS):
        if parent is None or len(parent.get_text(" ", strip=True)) > FIND_EMAIL_CONTEXT_CHARS \
                or len(_addresses_in(parent)) > 1:
            break
        best, parent = parent.get_text(" ", strip=True), parent.parent
    return best


def _reveal_cloudflare(soup) -> None:
    """Replace Cloudflare's hidden addresses by their real text so the normal reading finds them."""
    for tag in soup.select("[data-cfemail]"):
        tag.string = decode_cloudflare(tag["data-cfemail"])
    for link in soup.select('a[href*="/cdn-cgi/l/email-protection#"]'):
        link["href"] = "mailto:" + decode_cloudflare(link["href"].split("#", 1)[1])


def emails_on_page(html: str, domain: str, name: str = "") -> list:
    """[{email, named}] for each address of the domain this page prints. named = the name is beside it."""
    soup = BeautifulSoup(html, "html.parser")
    _reveal_cloudflare(soup)
    found = {}

    def note(email, node):
        email = email.strip(".").lower()
        if _on_domain(email, domain):
            named = bool(name) and _names_person(_context(node), name)
            found[email] = found.get(email, False) or named

    for link in soup.select('a[href^="mailto:" i]'):
        note(link["href"][7:].split("?", 1)[0], link)
    for text in soup.find_all(string=_EMAIL):
        for match in _EMAIL.findall(text):
            note(match, text)
    return [{"email": e, "named": n} for e, n in found.items()]


def _links_worth_reading(html: str, page_url: str, host: str) -> list:
    """Same-site links whose address mentions a word such as contact, team or careers."""
    urls = []
    for a in BeautifulSoup(html, "html.parser").select("a[href]"):
        url = urljoin(page_url, a["href"]).split("#", 1)[0]
        parsed = urlparse(url)
        if parsed.scheme in ("http", "https") and parsed.hostname == host \
                and any(w in parsed.path.lower() for w in FIND_EMAIL_PAGE_WORDS):
            urls.append(url)
    return urls


class _Site:
    """One company site: its robots rules and a polite fetch."""

    def __init__(self, domain: str):
        self.session = make_safe_session()
        self.session.headers["User-Agent"] = FIND_EMAIL_USER_AGENT
        self.base = f"https://{domain}/"
        self.robots = robotparser.RobotFileParser()
        try:
            r = self.session.get(urljoin(self.base, "/robots.txt"), timeout=FIND_EMAIL_TIMEOUT_S)
            self.robots.parse(r.text.splitlines() if r.status_code == 200 else [])
        except Exception as exc:    # no readable robots.txt: nothing forbids reading
            logger.info("robots.txt not read for %s: %s", domain, exc)
            self.robots.parse([])

    def get(self, url: str):
        if not self.robots.can_fetch(FIND_EMAIL_USER_AGENT, url):
            logger.info("robots.txt forbids %s", url)
            return None
        try:
            r = self.session.get(url, timeout=FIND_EMAIL_TIMEOUT_S)
        except Exception as exc:
            logger.info("could not read %s: %s", url, exc)
            return None
        return r.text if r.status_code == 200 and "html" in r.headers.get("Content-Type", "") else None


def find_published_emails(domain: str, name: str = "") -> list:
    """Read the company's home page and the pages it links that look like contact/team/careers pages.
    Returns [{email, named, page}], people-named addresses first."""
    domain = domain.lower().strip().removeprefix("www.")
    site = _Site(domain)
    host = urlparse(site.base).hostname
    queue, seen, results = [site.base], set(), {}
    while queue and len(seen) < FIND_EMAIL_MAX_PAGES:
        url = queue.pop(0)
        if url in seen:
            continue
        seen.add(url)
        html = site.get(url)
        if html is None:
            continue
        for hit in emails_on_page(html, domain, name):
            known = results.get(hit["email"])
            if known is None or (hit["named"] and not known["named"]):
                results[hit["email"]] = {**hit, "page": url}
        if url == site.base:
            host = urlparse(url).hostname
        queue.extend(u for u in _links_worth_reading(html, url, host) if u not in seen)
    return sorted(results.values(), key=lambda r: (not r["named"], r["email"]))
