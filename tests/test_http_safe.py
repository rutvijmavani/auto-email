"""
tests/test_http_safe.py — SSRFAdapter unit tests.

SSRFAdapter.send() — HTTP path:
  · rewrites URL hostname to resolved IP (eliminates DNS-rebinding race)
  · sets Host header with virtual-hosting name
  · Host header omits port for default port 80
  · Host header includes port for non-default port

SSRFAdapter.send() — HTTPS path:
  · does NOT rewrite URL (keeps TLS SNI / cert validation intact)
  · strips any stale Host header (regression: HTTP→HTTPS redirect hop
    must not carry over the Host set for the HTTP leg — Pass 64 fix)
  · blocks private-IP targets

SSRFAdapter.send() — SSRF blocking:
  · rejects loopback addresses (127.0.0.1)
  · rejects RFC-1918 addresses (10.x, 172.16.x, 192.168.x)
  · rejects empty hostname
  · rejects invalid port in URL
  · rejects IPv4-mapped IPv6 private addresses (::ffff:127.0.0.1)
  · raises requests.exceptions.ConnectionError on DNS failure

make_safe_session():
  · mounts SSRFAdapter on both http:// and https://
"""
import socket
import unittest
from unittest.mock import MagicMock, patch

import requests
from requests import PreparedRequest

from jobs.http_safe import SSRFAdapter, is_private_host, make_safe_session


def _fake_getaddrinfo(ip_str, family=socket.AF_INET):
    """Return a getaddrinfo-shaped list for the given IP."""
    return [(family, socket.SOCK_STREAM, 0, "", (ip_str, 0))]


def _capture_send(seen):
    """Stand-in for the transport call: records the URL and Host the connection would use."""
    def fake(self, request, *args, **kwargs):
        seen.append((request.url, request.headers.get("Host"), getattr(request, "_ssrf_tls_hostname", None)))
        return MagicMock()
    return fake


def _make_request(url, extra_headers=None):
    req = PreparedRequest()
    req.prepare_url(url, {})
    req.prepare_headers(extra_headers or {})
    req.prepare_body(None, None)
    req.prepare_method("GET")
    return req


class TestSSRFAdapterHTTP(unittest.TestCase):
    def _send(self, url, ip="1.2.3.4", extra_headers=None):
        """Returns (request, what the transport call saw as (url, Host, tls name))."""
        adapter = SSRFAdapter()
        req = _make_request(url, extra_headers)
        seen = []
        with patch("jobs.http_safe.socket.getaddrinfo", return_value=_fake_getaddrinfo(ip)):
            with patch.object(type(adapter).__mro__[1], "send", _capture_send(seen)):
                adapter.send(req)
        return req, seen[0]

    def test_http_url_rewritten_to_ip(self):
        _, (url, _, _) = self._send("http://example.com/path")
        self.assertIn("1.2.3.4", url)
        self.assertNotIn("example.com", url)

    def test_http_host_header_set(self):
        _, (_, host, _) = self._send("http://example.com/path")
        self.assertEqual(host, "example.com")

    def test_http_host_header_includes_nondefault_port(self):
        _, (_, host, _) = self._send("http://example.com:8080/path")
        self.assertEqual(host, "example.com:8080")

    def test_http_host_header_omits_default_port_80(self):
        _, (_, host, _) = self._send("http://example.com:80/path")
        self.assertEqual(host, "example.com")

    def test_request_is_restored_after_the_call(self):
        req, _ = self._send("http://example.com/path")
        self.assertEqual(req.url, "http://example.com/path")
        self.assertNotIn("Host", req.headers)

    def test_request_is_restored_when_the_call_fails(self):
        adapter = SSRFAdapter()
        req = _make_request("http://example.com/path", {"Host": "orig.example"})
        with patch("jobs.http_safe.socket.getaddrinfo", return_value=_fake_getaddrinfo("1.2.3.4")):
            with patch.object(type(adapter).__mro__[1], "send", side_effect=requests.exceptions.ConnectTimeout):
                with self.assertRaises(requests.exceptions.ConnectTimeout):
                    adapter.send(req)
        self.assertEqual(req.url, "http://example.com/path")
        self.assertEqual(req.headers["Host"], "orig.example")


class TestSSRFAdapterHTTPS(unittest.TestCase):
    def _send(self, url, ip="1.2.3.4", extra_headers=None):
        adapter = SSRFAdapter()
        req = _make_request(url, extra_headers)
        seen = []
        with patch("jobs.http_safe.socket.getaddrinfo", return_value=_fake_getaddrinfo(ip)):
            with patch.object(type(adapter).__mro__[1], "send", _capture_send(seen)):
                adapter.send(req)
        return seen[0]

    def test_https_url_rewritten_to_the_checked_ip(self):
        url, _, _ = self._send("https://example.com/path")
        self.assertIn("1.2.3.4", url)
        self.assertNotIn("example.com", url)

    def test_https_host_header_is_the_real_name(self):
        # Also replaces a stale Host header carried over from an HTTP hop (Pass 64).
        _, host, _ = self._send("https://example.com/path", extra_headers={"Host": "192.168.1.1"})
        self.assertEqual(host, "example.com")

    def test_https_tls_checks_the_real_name(self):
        _, _, tls_name = self._send("https://example.com/path")
        self.assertEqual(tls_name, "example.com")
        req = _make_request("https://1.2.3.4/path")
        req._ssrf_tls_hostname = tls_name
        _, kwargs = SSRFAdapter().build_connection_pool_key_attributes(req, True)
        self.assertEqual(kwargs["server_hostname"], "example.com")
        self.assertEqual(kwargs["assert_hostname"], "example.com")

    def test_http_has_no_tls_name(self):
        _, kwargs = SSRFAdapter().build_connection_pool_key_attributes(_make_request("http://example.com/"), True)
        self.assertNotIn("server_hostname", kwargs)


class TestAddressFallback(unittest.TestCase):
    """A name with several checked addresses: a failed connect moves on to the next, nothing else does."""

    def _send(self, transport):
        adapter = SSRFAdapter()
        req = _make_request("https://example.com/p")
        two = [(socket.AF_INET, socket.SOCK_STREAM, 0, "", ("1.1.1.1", 0)),
               (socket.AF_INET, socket.SOCK_STREAM, 0, "", ("2.2.2.2", 0))]
        with patch("jobs.http_safe.socket.getaddrinfo", return_value=two):
            with patch.object(type(adapter).__mro__[1], "send", transport):
                return adapter.send(req)

    def test_a_refused_connection_tries_the_next_checked_address(self):
        from urllib3.exceptions import NewConnectionError
        urls = []

        def transport(self, request, *a, **k):
            urls.append(request.url)
            if len(urls) == 1:
                raise requests.exceptions.ConnectionError(
                    MagicMock(reason=NewConnectionError(None, "refused")))
            return MagicMock()
        self._send(transport)
        self.assertEqual(urls, ["https://1.1.1.1/p", "https://2.2.2.2/p"])

    def test_a_failure_after_connecting_is_not_repeated(self):
        calls = []

        def transport(self, request, *a, **k):
            calls.append(request.url)
            raise requests.exceptions.ConnectionError("connection reset while sending")
        with self.assertRaises(requests.exceptions.ConnectionError):
            self._send(transport)
        self.assertEqual(len(calls), 1)

    def test_a_trailing_dot_name_is_checked_without_the_dot(self):
        request = _make_request("https://example.com./p")
        request._ssrf_tls_hostname = "example.com."
        _, kwargs = SSRFAdapter().build_connection_pool_key_attributes(request, True)
        self.assertEqual(kwargs["server_hostname"], "example.com")
        self.assertEqual(kwargs["assert_hostname"], "example.com")


class TestRedirectCookies(unittest.TestCase):
    """Whole path: session -> SSRFAdapter -> redirect to another public host. A cookie one host sets
    must not be sent to the other (it would be if cookies were filed under the pinned IP)."""

    def test_a_cookie_set_by_the_first_host_is_not_sent_to_the_redirect_target(self):
        import http.client

        sent = []   # (url the connection used, Cookie header sent)

        def transport(adapter, request, *args, **kwargs):
            sent.append((request.url, request.headers.get("Cookie")))
            resp = requests.Response()
            resp.request = request
            resp._content, resp._content_consumed = b"", True
            if len(sent) == 1:
                resp.status_code = 302
                resp.headers["Location"] = "http://two.example/next"
                msg = http.client.HTTPMessage()
                msg.add_header("Set-Cookie", "disposable=1; Path=/")
                resp.raw = MagicMock(_original_response=MagicMock(msg=msg))
            else:
                resp.status_code = 200
                resp.raw = MagicMock(_original_response=None)
            return resp

        ips = {"one.example": "1.1.1.1", "two.example": "2.2.2.2"}
        session = make_safe_session()
        with patch("jobs.http_safe.socket.getaddrinfo",
                   side_effect=lambda host, *a, **k: _fake_getaddrinfo(ips[host])):
            with patch.object(SSRFAdapter.__mro__[1], "send", transport):
                final = session.get("http://one.example/start")

        self.assertEqual(final.status_code, 200)
        self.assertIn("1.1.1.1", sent[0][0])
        self.assertIn("2.2.2.2", sent[1][0])
        self.assertFalse(sent[1][1], "the first host's cookie reached the redirect target")
        self.assertEqual([c.domain for c in session.cookies], ["one.example"])


class TestSSRFAdapterBlocking(unittest.TestCase):
    def _assert_blocked(self, url, ip):
        adapter = SSRFAdapter()
        req = _make_request(url)
        with patch(
            "jobs.http_safe.socket.getaddrinfo",
            return_value=_fake_getaddrinfo(ip),
        ):
            with self.assertRaises(requests.exceptions.ConnectionError):
                adapter.send(req)

    def test_blocks_loopback(self):
        self._assert_blocked("http://internal.example.com/", "127.0.0.1")

    def test_blocks_rfc1918_10(self):
        self._assert_blocked("http://internal.example.com/", "10.0.0.1")

    def test_blocks_rfc1918_172(self):
        self._assert_blocked("http://internal.example.com/", "172.16.0.1")

    def test_blocks_rfc1918_192(self):
        self._assert_blocked("http://internal.example.com/", "192.168.1.1")

    def test_blocks_ipv4_mapped_ipv6_loopback(self):
        adapter = SSRFAdapter()
        req = _make_request("http://internal.example.com/")
        mapped = [(socket.AF_INET6, socket.SOCK_STREAM, 0, "", ("::ffff:127.0.0.1", 0))]
        with patch("jobs.http_safe.socket.getaddrinfo", return_value=mapped):
            with self.assertRaises(requests.exceptions.ConnectionError):
                adapter.send(req)

    def test_blocks_empty_hostname(self):
        adapter = SSRFAdapter()
        req = PreparedRequest()
        req.url = "http://"
        req.headers = {}
        req.body = None
        req.method = "GET"
        with self.assertRaises(requests.exceptions.ConnectionError):
            adapter.send(req)

    def test_blocks_dns_failure(self):
        adapter = SSRFAdapter()
        req = _make_request("http://no-such-host.invalid/")
        with patch("jobs.http_safe.socket.getaddrinfo", side_effect=OSError("NXDOMAIN")):
            with self.assertRaises(requests.exceptions.ConnectionError):
                adapter.send(req)

    def test_blocks_invalid_port(self):
        adapter = SSRFAdapter()
        req = PreparedRequest()
        req.url = "http://example.com:notaport/"
        req.headers = {}
        req.body = None
        req.method = "GET"
        with self.assertRaises(requests.exceptions.ConnectionError):
            adapter.send(req)


class TestIsPrivateHost(unittest.TestCase):
    def test_loopback_is_private(self):
        with patch("jobs.http_safe.socket.getaddrinfo", return_value=_fake_getaddrinfo("127.0.0.1")):
            self.assertTrue(is_private_host("localhost"))

    def test_public_ip_is_not_private(self):
        with patch("jobs.http_safe.socket.getaddrinfo", return_value=_fake_getaddrinfo("8.8.8.8")):
            self.assertFalse(is_private_host("dns.google"))

    def test_unresolvable_treated_as_private(self):
        with patch("jobs.http_safe.socket.getaddrinfo", side_effect=OSError):
            self.assertTrue(is_private_host("no-such-host.invalid"))


class TestMakeSafeSession(unittest.TestCase):
    def test_adapters_mounted(self):
        session = make_safe_session()
        self.assertIsInstance(session.get_adapter("http://x"), SSRFAdapter)
        self.assertIsInstance(session.get_adapter("https://x"), SSRFAdapter)


if __name__ == "__main__":
    unittest.main()
