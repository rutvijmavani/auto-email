// What the page sent after a click: listens to net-watch.js (which runs in the page's own world).
// F.net.begin() starts a new count at a click; F.net.sent(values) says whether, since then, a
// request that succeeded carried your answers; F.net.busy() whether one is still on its way;
// F.net.log(values) lists the requests for the click log (where they went, how many answers and which kinds of file they carried, never the contents).
((F) => {
  const TAG = 'jco-net';   // the same word is in net-watch.js
  let running = 0;
  let ended = [];          // each request that finished since begin(): { method, url, status, text, files, ids }

  window.addEventListener('message', (event) => {
    const m = event.data;
    if (event.source !== window || m?.tag !== TAG) return;
    if (m.kind === 'start') running += 1;
    else if (m.kind === 'end') {
      running = Math.max(0, running - 1);
      const request = { method: m.method || '', url: m.url || '', status: m.status, text: String(m.body || ''),
        files: Array.isArray(m.files) ? m.files : [] };
      request.ids = F.stepIds.track({ ...request, reply: String(m.reply || '') });   // the reply itself is not kept
      ended.push(request);
    }
  });

  // A form sends "John+Smith" or "John%20Smith" for "John Smith".
  const readable = (text) => {
    try { return decodeURIComponent(text.replace(/\+/g, ' ')); } catch (_) { return text; }
  };

  const succeeded = (request) => request.status >= 200 && request.status < 300;

  // The answers worth looking for in a request: short ones ("No", "NJ") say nothing.
  const wantedOf = (values) => [...new Set(values.map((v) => F.norm(v)).filter((v) => v.length >= AUTOFILL_STEP_MIN_VALUE_LEN))];
  const carried = (request, wanted) => {
    const body = F.norm(readable(request.text));
    return wanted.filter((v) => body.includes(v)).length;
  };

  // requests: F.net.log() rows. call: { method, url (a pattern) }. True when such a request succeeded.
  F.madeCall = (requests, call) => requests.some((r) => r.method.toUpperCase() === call.method
    && r.status >= 200 && r.status < 300 && call.url.test(r.url));

  F.net = {
    begin: () => { ended = []; },
    busy: () => running > 0,
    // Any request that succeeded since begin(). Without answers to compare it can only say "something was sent".
    anySent: () => ended.some(succeeded),
    // values: what the page held before the click. A request counts when it carries enough of them.
    sent: (values) => {
      const wanted = wantedOf(values);
      const need = Math.min(AUTOFILL_STEP_MATCH_VALUES, wanted.length);
      if (!need) return false;
      return ended.some((request) => succeeded(request) && carried(request, wanted) >= need);
    },
    log: (values) => {
      const wanted = wantedOf(values);
      return ended.map((r) => ({ method: r.method, url: r.url, status: r.status, carriedAnswers: carried(r, wanted), files: r.files, ids: F.stepIds.forLog(r.ids, wanted) }));
    },
  };
})(window.JcoFill);
