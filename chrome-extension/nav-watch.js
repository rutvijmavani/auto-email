// chrome-extension/nav-watch.js
// Runs in the page's own world (manifest: world MAIN) so it can wrap the page's history.pushState/replaceState
// and tell content.js (isolated world) about single-page address changes. A file, not an injected inline
// script, because sites with a strict Content-Security-Policy block inline scripts.
(() => {
  if (window.__jcpNavWatch) return;
  window.__jcpNavWatch = true;
  ['pushState', 'replaceState'].forEach((method) => {
    const original = history[method].bind(history);
    history[method] = function () {
      original.apply(history, arguments);
      window.postMessage({ type: '__jcp_nav' }, '*');
    };
  });
})();
