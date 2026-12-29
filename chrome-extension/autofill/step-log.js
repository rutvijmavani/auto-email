// What each click the detector judged (step-watch.js) looked like: what was clicked, what the page did, and
// the verdict. It is how the per-site Next / Submit rules get built from real applications. It goes to the
// application log (app-log.js), inside the click's own step, and stays in this browser until "Copy all reports"
// in the scan panel copies it.
// Never kept: your answers, query strings, page text beyond new message blocks. Your own answers
// are blanked out of those blocks.
((F) => {
  const cut = (text) => F.clean(text || '').slice(0, AUTOFILL_LOG_TEXT_MAX);

  // What the clicked thing is, so a rule can later be written for it (words are logged, never decided on).
  F.describeClick = (el) => {
    if (!el?.tagName) return {};
    const data = [...el.attributes].filter((a) => a.name.startsWith('data-')).slice(0, AUTOFILL_LOG_ATTRS_MAX)
      .map((a) => `${a.name}=${cut(a.value)}`);
    let href = '';
    try { href = el.href ? new URL(el.href, location.href).pathname : ''; } catch (_) { /* odd link */ }
    return {
      tag: el.tagName.toLowerCase(),
      type: el.getAttribute('type') || '',
      id: cut(el.id),
      role: el.getAttribute('role') || '',
      text: cut(el.innerText || el.value),
      label: cut(el.getAttribute('aria-label')),
      class: cut(typeof el.className === 'string' ? el.className : ''),
      data,
      href,
    };
  };

  const hide = (text, values) => values.reduce((out, v) => out.split(v).join('<answer>'), text);

  // begin: a click has started; returns its id, which end() needs.
  // end: entry { via, click, verdict, signals, requests, formSent, sent, waitedMs, afterReload }, values: what the page held.
  F.stepLog = {
    begin: (via, click) => F.appLog.clickBegin({
      at: new Date().toISOString(), host: location.hostname, page: location.origin + location.pathname, via, click,
    }),
    end: (id, entry, values) => {
      const answers = [...new Set(values.map(F.clean).filter((v) => v.length >= AUTOFILL_STEP_MIN_VALUE_LEN))];
      const row = {
        ...entry,
        signals: { ...entry.signals, newNotes: entry.signals.newNotes.map((n) => hide(n, answers)) },
      };
      // The server's log says it too, so "why was nothing saved" can be read there. No answers go.
      F.ask('/step', { host: location.hostname, verdict: entry.verdict, via: entry.via, sent: !!entry.sent,
        formSent: !!entry.formSent, afterReload: !!entry.afterReload,
        click: { text: entry.click?.text || '', id: entry.click?.id || '' } }).catch(() => {});
      return F.appLog.clickEnd(id, row);
    },
  };
})(window.JcoFill);
