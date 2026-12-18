// What the extension tells the server's log, beyond single steps: its own errors, and a way to
// describe a result without ever writing an answer. (F.log itself is in base.js.)
((F) => {
  // Text for the log: anything in quotes is a value (an answer, a choice) and stays out of the log.
  F.safeText = (text) => String(text ?? '').replace(/"[^"]*"/g, '"…"').replace(/\s+/g, ' ').trim();

  // The extension's own errors, which otherwise only show in the page's console.
  let written = 0;
  const mine = (stack) => String(stack || '').includes('chrome-extension://');
  const report = (kind, error, where) => {
    if (written >= AUTOFILL_LOG_ERRORS_MAX) return;
    written += 1;
    F.log(`error (${kind})`, `${F.safeText(error?.message || error)} at ${where || F.safeText(error?.stack).slice(0, 200)}`, 'error');
  };
  window.addEventListener('error', (event) => {
    if (String(event.filename || '').startsWith('chrome-extension://')) report('script', event.error || event.message, `${event.filename.split('/').slice(3).join('/')}:${event.lineno}`);
  });
  window.addEventListener('unhandledrejection', (event) => {
    if (mine(event.reason?.stack)) report('promise', event.reason);
  });

  // One line per box of a fill or a history step: what it was, and how it ended. Never the answer.
  F.describeResults = (results) => results.slice(0, AUTOFILL_LOG_RESULT_MAX).map((r) => {
    const el = r.el && F.live?.(r.el);
    const kind = el ? `${el.tagName.toLowerCase()}${el.type ? `:${el.type}` : ''}` : 'block';
    const why = r.evidence ? ` {${F.safeText(F.evidence.text(r.evidence))}}` : '';
    const end = r.problem ? `LEFT (${F.safeText(r.problem)})${why}` : `done${r.how ? ` [${F.safeText(r.how)}]` : ''}`;
    return `${F.safeText(r.label).slice(0, 60)} <${kind}> ${end}`;
  });
})(window.JcoFill);
