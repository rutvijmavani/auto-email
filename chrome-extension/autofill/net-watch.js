// Runs inside the page itself (manifest "world": "MAIN"), because only there can the page's own
// requests be seen. It reports every request that sends data (not a plain GET): when it starts,
// and when it ends with its status and the text it carried. autofill/step-net.js listens.
// Nothing here changes a request.
(() => {
  if (window.__jcoNetWatch) return;
  window.__jcoNetWatch = true;
  const TAG = 'jco-net';   // the same word is in step-net.js: the two files run in different worlds
  const tell = (what) => window.postMessage({ tag: TAG, ...what }, '*');

  // Text parts only: a file's bytes say nothing about the answers.
  const textOf = (body) => {
    try {
      if (typeof body === 'string') return body;
      if (body instanceof URLSearchParams) return body.toString();
      if (body instanceof FormData) return [...body.values()].filter((v) => typeof v === 'string').join('\n');
    } catch (_) { /* unreadable body: counts as no text */ }
    return '';
  };
  // Files in a request (never their names or bytes): how many, and their kinds, e.g. "application/pdf".
  const filesOf = (body) => {
    try {
      const isFile = (v) => typeof v !== 'string';
      const parts = body instanceof FormData ? [...body.values()].filter(isFile)
        : (body instanceof Blob || body instanceof ArrayBuffer || ArrayBuffer.isView(body)) ? [body] : [];
      return parts.map((f) => f.type || 'unknown');
    } catch (_) { return []; }
  };
  // Where a request went, without the query: it may carry ids and tokens.
  const placeOf = (input) => {
    try { const u = new URL(input instanceof Request ? input.url : String(input), location.href); return u.origin + u.pathname; } catch (_) { return ''; }
  };
  // The site's reply is read only to find ids in it (autofill/step-ids.js); step-net.js never stores it.
  const REPLY_MAX = 100000;    // characters looked at
  const REPLY_WAIT_MS = 3000;  // a reply that streams on forever is not waited for
  const replyOf = async (response) => {
    try {
      const text = response.clone().text();
      const late = new Promise((resolve) => setTimeout(() => resolve(''), REPLY_WAIT_MS));
      return String(await Promise.race([text, late])).slice(0, REPLY_MAX);
    } catch (_) { return ''; }
  };
  const isWrite = (method) => !/^(GET|HEAD|OPTIONS)$/i.test(method || 'GET');

  const realFetch = window.fetch;
  window.fetch = function watchedFetch(input, init) {
    const method = init?.method || (input instanceof Request ? input.method : 'GET');
    if (!isWrite(method)) return realFetch.apply(this, arguments);
    const body = textOf(init?.body);
    const where = { method: method.toUpperCase(), url: placeOf(input), files: filesOf(init?.body) };
    tell({ kind: 'start' });
    const done = realFetch.apply(this, arguments);
    done.then(async (r) => tell({ kind: 'end', status: r.status, body, reply: await replyOf(r), ...where }),
      () => tell({ kind: 'end', status: 0, body, reply: '', ...where }));
    return done;
  };

  const realOpen = XMLHttpRequest.prototype.open;
  const realSend = XMLHttpRequest.prototype.send;
  XMLHttpRequest.prototype.open = function watchedOpen(method, url) {
    this.__jcoMethod = method;
    this.__jcoUrl = placeOf(url);
    return realOpen.apply(this, arguments);
  };
  XMLHttpRequest.prototype.send = function watchedSend(body) {
    if (isWrite(this.__jcoMethod)) {
      const text = textOf(body);
      tell({ kind: 'start' });
      const where = { method: String(this.__jcoMethod).toUpperCase(), url: this.__jcoUrl, files: filesOf(body) };
      this.addEventListener('loadend', () => {
        const textual = this.responseType === '' || this.responseType === 'text';
        tell({ kind: 'end', status: this.status, body: text, reply: textual ? String(this.responseText || '').slice(0, REPLY_MAX) : '', ...where });
      });
    }
    return realSend.apply(this, arguments);
  };
})();
