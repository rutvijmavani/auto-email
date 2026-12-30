"""
jobs/published_email.py - emails a company has PUBLISHED on its own website.

Nothing is guessed. An address is returned only when a page of the company's domain prints it
(a mailto link, plain text, or Cloudflare's hidden-address form). Each result says which page printed it
and whether the person's name sits next to it on that page.
"""
import re
from dataclasses import dataclass, field
from urllib import robotparser
from urllib.parse import unquote, urljoin, urlparse

from bs4 import BeautifulSoup
from bs4.element import Comment, Script, Stylesheet

from config import (FIND_EMAIL_CONTEXT_CHARS, FIND_EMAIL_CONTEXT_LEVELS, FIND_EMAIL_MAX_BYTES,
                    FIND_EMAIL_MAX_PAGES, FIND_EMAIL_MAX_REDIRECTS, FIND_EMAIL_PAGE_WORDS,
                    FIND_EMAIL_ROBOTS_TOKEN, FIND_EMAIL_TIMEOUT_S, FIND_EMAIL_USER_AGENT)
from jobs.http_safe import make_safe_session, read_bounded_text
from logger import get_logger

logger = get_logger(__name__)

# The lookbehind lets a match start only at the beginning of a run of address characters, and the local part is
# capped at 64 (the real maximum), so a long text with no "@" is read in linear time, not once per character.
_EMAIL = re.compile(r"(?<![A-Za-z0-9._%+'!-])[A-Za-z0-9._%+-]{1,64}@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)+")
_REDIRECTS = (301, 302, 303, 307, 308)
_GONE = (404, 410)   # a page that is not there is an answer, not a failure


def decode_cloudflare(hex_text: str) -> str:
    """Cloudflare hides addresses as hex: the first byte is the key every other byte is XORed with."""
    key = int(hex_text[:2], 16)
    return "".join(chr(int(hex_text[i:i + 2], 16) ^ key) for i in range(2, len(hex_text), 2))


def _host_on_domain(host: str, domain: str) -> bool:
    host = (host or "").lower()
    return host == domain or host.endswith("." + domain)


def _on_domain(email: str, domain: str) -> bool:
    return _host_on_domain(email.rsplit("@", 1)[-1], domain)


def _words(text: str) -> list:
    """Whole words of any alphabet (letters only, so 'Jane-Doe' is two words and '李 明' is two)."""
    return re.findall(r"[^\W\d_]+", text.lower())


def _names_person(context: str, name: str) -> bool:
    """True when every word of the name is a whole word in the text around the address."""
    # Words of the addresses themselves do not count: "jane.doe@acme.com" is not the name "Jane Doe" printed beside it.
    words = set(_words(_EMAIL.sub(" ", context)))
    wanted = _words(name)
    return bool(wanted) and all(w in words for w in wanted)


def _mailto_addresses(href: str) -> list:
    """Each recipient of a mailto link ('a@x.com,b@y.com' is two addresses, '%40' is '@'); the ?subject part is dropped."""
    recipients = unquote(href[7:].split("?", 1)[0])
    return [r.strip().lower() for r in re.split(r"[,;]", recipients) if _EMAIL.fullmatch(r.strip())]


def _addresses_in(tag) -> set:
    """Every address a block of the page prints (text and mailto links)."""
    found = {m.lower() for m in _EMAIL.findall(tag.get_text(" ", strip=True))}
    if hasattr(tag, "select"):    # a bare piece of text has no links inside it
        for link in tag.select('a[href^="mailto:" i]'):
            found.update(_mailto_addresses(link["href"]))
    return found


def _short_text(tag, limit: int):
    """The text get_text(" ", strip=True) would give, or None once it is longer than `limit`: it stops reading
    at that point, so a huge block (a whole page body) is not collected just to be refused."""
    parts, size = [], 0
    for piece in tag.stripped_strings:
        size += len(piece) + (1 if parts else 0)
        if size > limit:
            return None
        parts.append(piece)
    return " ".join(parts)


def _context(node) -> str:
    """The text around an address: the closest enclosing block that is still short and prints no other
    address (a block with two addresses cannot tell which of them a name belongs to)."""
    best = node.get_text(" ", strip=True)
    if len(best) > FIND_EMAIL_CONTEXT_CHARS or len(_addresses_in(node)) > 1:
        return ""
    parent = node.parent
    for _ in range(FIND_EMAIL_CONTEXT_LEVELS):
        text = _short_text(parent, FIND_EMAIL_CONTEXT_CHARS) if parent is not None else None
        if text is None or len(_addresses_in(parent)) > 1:
            break
        best, parent = text, parent.parent
    return best


def _reveal_cloudflare(soup) -> None:
    """Replace Cloudflare's hidden addresses by their real text so the normal reading finds them."""
    for tag in soup.select("[data-cfemail]"):
        try:
            tag.string = decode_cloudflare(tag["data-cfemail"])
        except ValueError:    # a damaged value hides one address; the rest of the page is still read
            logger.info("unreadable protected address skipped")
    for link in soup.select('a[href*="/cdn-cgi/l/email-protection#"]'):
        try:
            link["href"] = "mailto:" + decode_cloudflare(link["href"].split("#", 1)[1])
        except ValueError:
            logger.info("unreadable protected link skipped")


def _is_visible_text(text) -> bool:
    """False for HTML comments and script/style content: nothing a reader sees, so not 'published'."""
    return not isinstance(text, (Comment, Script, Stylesheet)) \
        and not (text.parent is not None and text.parent.name in ("script", "style"))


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
        for address in _mailto_addresses(link["href"]):
            note(address, link)
    for text in soup.find_all(string=_EMAIL):
        if not _is_visible_text(text):
            continue
        for match in _EMAIL.findall(text):
            note(match, text)
    return [{"email": e, "named": n} for e, n in found.items()]


def _links_worth_reading(html: str, page_url: str, host: str) -> list:
    """Same-site links whose address mentions a word such as contact, team or careers."""
    urls = []
    for a in BeautifulSoup(html, "html.parser").select("a[href]"):
        try:
            url = urljoin(page_url, a["href"]).split("#", 1)[0]
            parsed = urlparse(url)
            host_of_link = parsed.hostname
        except ValueError:    # a malformed link (e.g. an unclosed [ in the host) skips only itself
            continue
        if parsed.scheme in ("http", "https") and host_of_link == host \
                and any(w in parsed.path.lower() for w in FIND_EMAIL_PAGE_WORDS):
            urls.append(url)
    return urls


class _Blocked(Exception):
    """robots.txt forbids reading this address."""


@dataclass
class FindResult:
    """emails: [{email, named, page}], people-named first. failed: [(url, why)] pages that could not be read.
    blocked: addresses robots.txt forbids. An empty `emails` means 'the company prints none' only when
    both of the others are empty too."""
    emails: list = field(default_factory=list)
    failed: list = field(default_factory=list)
    blocked: list = field(default_factory=list)


class _Site:
    """One company site: its robots rules (kept per host) and a polite, size-limited fetch."""

    def __init__(self, domain: str):
        self.session = make_safe_session()
        self.session.headers["User-Agent"] = FIND_EMAIL_USER_AGENT
        self.base = f"https://{domain}/"
        self._robots = {}

    def _allowed(self, url: str) -> bool:
        parsed = urlparse(url)
        origin = f"{parsed.scheme}://{parsed.netloc}"
        rules = self._robots.get(origin)
        if rules is None:
            rules = self._robots[origin] = robotparser.RobotFileParser()
            try:
                _, status, _, text = self._fetch(origin + "/robots.txt", obey_robots=False)
                rules.parse(text.splitlines() if status == 200 else [])
            except Exception as exc:    # no readable robots.txt: nothing forbids reading
                logger.info("robots.txt not read for %s: %s", origin, exc)
                rules.parse([])
        return rules.can_fetch(FIND_EMAIL_ROBOTS_TOKEN, url)   # robots.txt groups match the product token, not the whole User-Agent

    def _fetch(self, url: str, obey_robots: bool = True):
        """(final url, status, content type, text). Each redirect is checked against the robots.txt of the
        host it leads to; the body is read in a byte-limited way, a redirect's body is not read at all."""
        for _ in range(FIND_EMAIL_MAX_REDIRECTS + 1):
            if obey_robots and not self._allowed(url):
                raise _Blocked(url)
            resp = self.session.get(url, timeout=FIND_EMAIL_TIMEOUT_S, stream=True, allow_redirects=False)
            where = resp.headers.get("Location")
            if resp.status_code in _REDIRECTS and where:
                resp.close()
                url = urljoin(url, where).split("#", 1)[0]
                if urlparse(url).scheme not in ("http", "https"):
                    raise ValueError(f"redirect to {url}")
                continue
            return url, resp.status_code, resp.headers.get("Content-Type", ""), \
                read_bounded_text(resp, FIND_EMAIL_MAX_BYTES)
        raise ValueError("too many redirects")

    def read(self, url: str, result: FindResult):
        """(final url, html) of a page, or None; why not is noted in result."""
        try:
            final, status, kind, text = self._fetch(url)
        except _Blocked:
            logger.info("robots.txt forbids %s", url)
            result.blocked.append(url)
            return None
        except Exception as exc:
            logger.info("could not read %s: %s", url, exc)
            result.failed.append((url, str(exc) or type(exc).__name__))
            return None
        if status >= 400 and status not in _GONE:
            result.failed.append((url, f"HTTP {status}"))
            return None
        return (final, text) if status == 200 and "html" in kind else None


def find_published_emails(domain: str, name: str = "") -> FindResult:
    """Read the company's home page and the pages it links that look like contact/team/careers pages."""
    domain = domain.lower().strip().removeprefix("www.")
    site = _Site(domain)
    result = FindResult()
    host = urlparse(site.base).hostname
    queue, seen, found = [site.base], set(), {}
    while queue and len(seen) < FIND_EMAIL_MAX_PAGES:
        url = queue.pop(0)
        if url in seen:
            continue
        seen.add(url)
        page = site.read(url, result)
        if page is None:
            continue
        final, html = page
        if not _host_on_domain(urlparse(final).hostname, domain):
            logger.info("%s redirected off the company site to %s: not read", url, final)
            result.failed.append((url, f"redirected off the company site to {final}"))
            continue    # a page of another site does not count as the company's own publication
        for hit in emails_on_page(html, domain, name):
            known = found.get(hit["email"])
            if known is None or (hit["named"] and not known["named"]):
                found[hit["email"]] = {**hit, "page": final}
        if url == site.base:
            host = urlparse(final).hostname    # the home page may sit on www. or another host of the company
        queue.extend(u for u in _links_worth_reading(html, final, host) if u not in seen)
    unread = {u for u in queue if u not in seen}
    if unread:   # the page limit stopped the search: "nothing found" would not be a confirmed answer
        result.failed.append((site.base, f"stopped at {FIND_EMAIL_MAX_PAGES} pages; {len(unread)} linked page(s) not read"))
    result.emails = sorted(found.values(), key=lambda r: (not r["named"], r["email"]))
    return result
