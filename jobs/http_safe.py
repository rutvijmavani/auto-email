"""
jobs/http_safe.py — SSRF-safe HTTP session for pipeline outbound requests.

Provides make_safe_session() which returns a requests.Session with SSRFAdapter
mounted on both http:// and https://, closing the DNS-rebinding TOCTOU gap.

Usage:
    from jobs.http_safe import make_safe_session, is_private_host

    _session = make_safe_session()      # module-level; reuse across calls
    resp = _session.get(url, ...)
"""

import ipaddress
import socket
import threading
from urllib.parse import urlparse, urlunparse

import requests
from requests.adapters import HTTPAdapter
from urllib3.exceptions import ConnectTimeoutError, NewConnectionError

# Chrome-impersonated fetching (docs/discovery-pipeline-hardening.md Part 2) —
# curl_cffi matches Chrome's TLS fingerprint (JA3) + HTTP/2, which plain urllib3
# does not, so WAF/bot-management vendors (Cloudflare, Akamai, PerimeterX) that
# fingerprint the TLS handshake stop distinguishing us from a real browser.
# curl_cffi has no clean CURLOPT_RESOLVE/resolve= kwarg for DNS pinning (checked
# against the installed 0.15.0: not present in Session.request's signature), so
# unlike SSRFAdapter above there is no resolve-then-pin adapter for it. Callers
# must pre-flight-validate each host/hop with is_private_host() before every
# request/redirect hop instead — same accepted TOCTOU-gap precedent already in
# use in jobs/ats/career_detector.py (all URLs originate from our own DB, no
# untrusted user input enters these fetches).
try:
    from curl_cffi.requests import Session as _CurlSession
    _CURL_AVAILABLE = True
except ImportError:
    _CURL_AVAILABLE = False

_PRIVATE_NETS = [
    ipaddress.ip_network(r) for r in (
        "10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16",
        "127.0.0.0/8", "169.254.0.0/16", "0.0.0.0/8",
        "100.64.0.0/10",   # CGNAT / shared address space (RFC 6598)
        "192.0.0.0/24",    # IETF protocol assignments (RFC 5736)
        "198.18.0.0/15",   # benchmarking (RFC 2544)
        "224.0.0.0/4",     # multicast
        "240.0.0.0/4",     # reserved
        "::/128",                              # unspecified address
        "::1/128", "fc00::/7", "fe80::/10",  # loopback, ULA, link-local
        "ff00::/8",        # IPv6 multicast
        "64:ff9b::/96",    # IPv4-mapped / NAT64
    )
]


def is_private_host(host: str) -> bool:
    """Return True when ANY address getaddrinfo returns is private/loopback (fail closed)."""
    try:
        results = socket.getaddrinfo(host, None)
        if not results:
            return True
        for _family, _type, _proto, _canon, sockaddr in results:
            addr = ipaddress.ip_address(sockaddr[0])
            if any(addr in net for net in _PRIVATE_NETS):
                return True
            mapped = getattr(addr, "ipv4_mapped", None)
            if mapped and any(mapped in net for net in _PRIVATE_NETS):
                return True
        return False
    except Exception:
        return True  # treat unresolvable as private (fail closed)


def is_public_http_url(url: str) -> bool:
    """True only for an http(s) URL whose host resolves to public addresses.

    For URLs a user typed in (e.g. /add-application) before the server fetches them.
    """
    try:
        parsed = urlparse(url)
        return parsed.scheme in ("http", "https") and bool(parsed.hostname) \
            and not is_private_host(parsed.hostname)
    except ValueError:
        return False


def _failed_before_connecting(exc) -> bool:
    """True when the error is a failure to open the connection (refused, unreachable, connect timeout),
    so no request bytes can have left; anything later (TLS, read, reset) is not safe to repeat."""
    if isinstance(exc, requests.exceptions.ConnectTimeout):
        return True
    reason = getattr(exc.args[0], "reason", None) if exc.args else None
    return isinstance(reason, (NewConnectionError, ConnectTimeoutError))


class SSRFAdapter(HTTPAdapter):
    """Closes the DNS-rebinding TOCTOU gap for outbound HTTP/HTTPS requests.

    The gap: a validation check calling getaddrinfo once, then requests/urllib3
    calling getaddrinfo again at connect time. A DNS server with TTL=0 can
    return different IPs on successive queries, slipping a private IP through.

    Fix — HTTP and HTTPS: resolve once, validate ALL returned IPs, rewrite the URL hostname
    to the resolved IP so urllib3 re-resolves IP→IP (no-op), eliminating the race. For HTTPS
    the original hostname is passed to TLS as server_hostname / assert_hostname, so SNI and
    the certificate check still use the real name while the connection goes to the checked IP.

    Raises requests.exceptions.ConnectionError on any SSRF risk.
    """

    def send(self, request, *args, **kwargs):
        parsed = urlparse(request.url)
        host   = parsed.hostname or ""
        try:
            explicit_port = parsed.port
        except ValueError as exc:
            raise requests.exceptions.ConnectionError(
                f"SSRF: invalid port in URL: {exc}"
            ) from exc
        port = explicit_port or (443 if parsed.scheme == "https" else 80)

        if not host:
            raise requests.exceptions.ConnectionError("SSRF: empty hostname")

        try:
            addrs = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
        except OSError as exc:
            raise requests.exceptions.ConnectionError(
                f"SSRF: DNS resolution failed for {host!r}: {exc}"
            ) from exc

        if not addrs:
            raise requests.exceptions.ConnectionError(f"SSRF: no DNS results for {host!r}")

        safe_ips = []
        for _fam, _typ, _prt, _can, sockaddr in addrs:
            ip = ipaddress.ip_address(sockaddr[0])
            if any(ip in net for net in _PRIVATE_NETS):
                raise requests.exceptions.ConnectionError(f"SSRF: {host!r} resolves to private {ip}")
            mapped = getattr(ip, "ipv4_mapped", None)
            if mapped and any(mapped in net for net in _PRIVATE_NETS):
                raise requests.exceptions.ConnectionError(
                    f"SSRF: {host!r} resolves to IPv4-mapped private {ip}"
                )
            if sockaddr[0] not in safe_ips:
                safe_ips.append(sockaddr[0])

        # Try each checked address in resolver order, as urllib3 would have (a dual-stack name whose first
        # address is unreachable still works). Only a failed CONNECT moves on: nothing was sent yet.
        for index, safe_ip in enumerate(safe_ips):
            try:
                return self._send_pinned(request, parsed, host, explicit_port, safe_ip, args, kwargs)
            except (requests.exceptions.ConnectTimeout, requests.exceptions.ConnectionError) as exc:
                if index == len(safe_ips) - 1 or not _failed_before_connecting(exc):
                    raise

    def _send_pinned(self, request, parsed, host, explicit_port, safe_ip, args, kwargs):
        """One attempt against one checked address; the request is put back as the caller built it afterwards.

        The URL is rewritten to the validated IP so urllib3 connects to exactly that address and never
        resolves the name again. The Host header keeps virtual hosting working; for HTTPS the original
        name is also handed to TLS (SNI and certificate check, see below)."""
        logical_url = request.url
        logical_host_header = request.headers.get("Host")
        ip_host = f"[{safe_ip}]" if ":" in safe_ip else safe_ip
        netloc  = f"{ip_host}:{explicit_port}" if explicit_port else ip_host
        request.url = urlunparse(parsed._replace(netloc=netloc))
        # Include port in Host header only when non-default (RFC 7230 §5.4).
        default_port = 443 if parsed.scheme == "https" else 80
        authority = f"[{host}]" if ":" in host else host   # an IPv6 literal keeps its brackets, with or without a port
        request.headers["Host"] = f"{authority}:{explicit_port}" if explicit_port and explicit_port != default_port else authority
        if parsed.scheme == "https":
            request._ssrf_tls_hostname = host
        try:
            response = super().send(request, *args, **kwargs)
        finally:
            # Put the request back as the caller built it (also on failure): requests files cookies and
            # builds redirects from this same object, so they must see the real host, not the pinned IP.
            request.url = logical_url
            if logical_host_header is None:
                request.headers.pop("Host", None)
            else:
                request.headers["Host"] = logical_host_header
        # Response.url comes from the IP-rewritten request.url: restore the logical hostname so
        # downstream consumers (e.g. career_page._fetch_and_scan's final_url) persist/compare domains,
        # not connection IPs.
        response.url = logical_url
        return response

    def build_connection_pool_key_attributes(self, request, verify, cert=None):
        """HTTPS to a pinned IP: TLS still sends the real name (SNI) and checks the certificate against it."""
        host_params, pool_kwargs = super().build_connection_pool_key_attributes(request, verify, cert)
        tls_host = (getattr(request, "_ssrf_tls_hostname", None) or "").rstrip(".")   # "example.com." checks as "example.com"
        if tls_host:
            pool_kwargs = {**pool_kwargs, "server_hostname": tls_host, "assert_hostname": tls_host}
        return host_params, pool_kwargs


def make_safe_session() -> requests.Session:
    """Return a new requests.Session with SSRFAdapter mounted on http:// and https://."""
    session = requests.Session()
    session.mount("http://",  SSRFAdapter())
    session.mount("https://", SSRFAdapter())
    return session


def make_safe_curl_session():
    """Return a curl_cffi Session impersonating Chrome 124 (docs/discovery-pipeline-
    hardening.md Part 2), falling back to make_safe_session() when curl_cffi isn't
    installed.

    No SSRFAdapter-style DNS pinning here — see the note above on _CURL_AVAILABLE.
    Callers must call is_private_host() on every host/hop before connecting.
    """
    if _CURL_AVAILABLE:
        return _CurlSession(impersonate="chrome124")
    return make_safe_session()


def make_relay_curl_session(proxy_host: str, proxy_port: int):
    """Return a curl_cffi Session identical to make_safe_curl_session() but routed
    through a local SOCKS5 proxy (docs/discovery-pipeline-hardening.md Part 3 —
    the WireGuard-tunneled home-PC relay, scripts/mobile_relay_socks5.py).

    Requires curl_cffi — the mobile relay drain worker is the only caller and
    curl_cffi is already a hard dependency of the rest of the discovery pipeline
    it shares a process with, so no requests-based fallback is provided here.
    socks5h (not socks5) so DNS resolution also happens at the proxy end, on the
    home PC's network — not on the OCI VM, which is the whole point of the relay.
    """
    if not _CURL_AVAILABLE:
        raise RuntimeError("make_relay_curl_session requires curl_cffi, which is not installed")
    proxy_url = f"socks5h://{proxy_host}:{proxy_port}"
    return _CurlSession(impersonate="chrome124", proxies={"http": proxy_url, "https": proxy_url})


_BODYLESS_STATUSES = frozenset({204, 304})   # with 1xx and a reply to HEAD: no body, whatever Content-Length says


class ResponseTooLarge(Exception):
    """Raised by read_bounded_text when a response body exceeds the byte limit."""


def read_bounded_bytes(resp, max_bytes=None, cancel=None, bodyless=False) -> bytes:
    """
    Read a streamed response (requests or curl_cffi, fetched with stream=True) and
    return its body bytes (content-encoding already undone), raising ResponseTooLarge
    as soon as the body exceeds max_bytes (declared Content-Length is checked first).
    cancel (a threading.Event): once set, reading stops at the next chunk with TimeoutError.
    bodyless: the response carries no body whatever its Content-Length says (to a HEAD request, or 1xx/204/304),
    so the declared size is not checked; the limit still applies to the bytes actually read.
    Always closes resp.
    """
    limit = max_bytes if max_bytes is not None else _default_max_bytes()
    try:
        declared = None if bodyless else resp.headers.get("Content-Length")
        if declared and declared.isdigit() and int(declared) > limit:
            raise ResponseTooLarge(f"Content-Length {declared} > {limit}")
        buf = bytearray()
        for chunk in resp.iter_content(chunk_size=65536):
            if cancel is not None and cancel.is_set():
                raise TimeoutError("read cancelled")
            buf.extend(chunk)
            if len(buf) > limit:
                raise ResponseTooLarge(f"body exceeds {limit} bytes")
    finally:
        resp.close()
    return bytes(buf)


def fetch_bytes_within(session, deadline_s: float, method: str, url: str, **kwargs):
    """
    Send one request and read its whole body, all within deadline_s of wall-clock time, however slowly
    the server sends (the socket timeout only limits each single wait, so a server dripping a byte per
    wait would never trip it). Returns (status_code, headers, body bytes); raises TimeoutError at the
    deadline, ResponseTooLarge over the byte limit, or what the request raised.
    The work runs in its own thread so the caller is released exactly at the deadline even while a read is
    blocked; the thread is told to stop (it ends at its next chunk, or at the socket timeout at the latest)
    and its response is closed.
    """
    cancel = threading.Event()
    box: dict = {}

    def work():
        try:
            resp = session.request(method, url, stream=True, **kwargs)
            if cancel.is_set():
                resp.close()
                return
            box["status"], box["headers"] = resp.status_code, dict(resp.headers)
            bodyless = method.upper() == "HEAD" or resp.status_code in _BODYLESS_STATUSES or resp.status_code < 200
            box["body"] = read_bounded_bytes(resp, cancel=cancel, bodyless=bodyless)
        except BaseException as exc:   # handed to the caller below
            box["error"] = exc

    worker = threading.Thread(target=work, name="bounded-fetch", daemon=True)
    worker.start()
    worker.join(deadline_s)
    if worker.is_alive():
        cancel.set()
        raise TimeoutError(f"no complete response from {url} within {deadline_s}s")
    if "error" in box:
        raise box["error"]
    return box["status"], box["headers"], box["body"]


def read_bounded_text(resp, max_bytes=None) -> str:
    """read_bounded_bytes, decoded to text with the response's own encoding (UTF-8 when unknown)."""
    body = read_bounded_bytes(resp, max_bytes)
    try:
        return body.decode(getattr(resp, "encoding", None) or "utf-8", errors="replace")
    except LookupError:
        return body.decode("utf-8", errors="replace")


def _default_max_bytes() -> int:
    try:
        from config import HTTP_FETCH_MAX_BYTES
        return HTTP_FETCH_MAX_BYTES
    except Exception:
        return 10 * 1024 * 1024

