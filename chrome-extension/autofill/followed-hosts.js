// Which sites the extension follows: the hosts of the application-site content script in manifest.json
// (the one place that list lives), minus the sites the scan skips. Used by the background worker only.
// A pattern "*://*.example.com/*" follows example.com and its subdomains; "*://example.com/*" only that host.

const _followed = chrome.runtime.getManifest().content_scripts
  .filter((s) => s.js?.includes('field_scan.js'))
  .flatMap((s) => s.matches)
  .map((pattern) => /^[^:]+:\/\/([^/]+)\//.exec(pattern)?.[1])
  .filter((host) => host && !AUTOFILL_SCAN_SKIP_HOSTS.includes(host));

function autofillFollowsHost(host) {
  return _followed.some((h) => (h.startsWith('*.') ? host === h.slice(2) || host.endsWith(h.slice(1)) : host === h));
}
