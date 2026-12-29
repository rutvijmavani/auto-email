// Watches every click that could move the application on, and says what it did: next page,
// submit, or neither. No words are read: the page is read before the click and again once it has
// gone quiet (step-snapshot.js), and step-outcome.js decides. A click that leaves the page is
// judged on the next page, from what was kept in the tab's own storage.
((F) => {
  const PENDING_KEY = 'jco-step';
  const CLICKABLE = 'button, a, input[type="submit"], input[type="button"], input[type="image"], [role="button"], [onclick]';

  // Map and Set do not go into storage as they are.
  const pack = (s) => JSON.stringify({ ...s, filled: [...s.filled], empty: [...s.empty], notes: [...s.notes], pageText: '' });
  const unpack = (text) => {
    const s = JSON.parse(text);
    return { ...s, filled: new Map(s.filled), empty: new Set(s.empty), notes: new Set(s.notes) };
  };

  const signature = (s) => [s.filled.size, s.empty.size, s.errors, s.lockedCount, [...s.notes].join('|'), s.pageText.length].join('/');

  // Waits until the page has stopped changing and nothing is on its way, then gives the reading.
  const settled = async () => {
    const started = Date.now();
    let seen = signature(F.stepSnapshot());
    let since = started;
    for (;;) {
      await F.sleep(AUTOFILL_STEP_POLL_MS);
      const now = F.stepSnapshot();
      const sig = signature(now);
      if (sig !== seen || F.net.busy()) { seen = sig; since = Date.now(); }
      if (Date.now() - since >= AUTOFILL_STEP_QUIET_MS || Date.now() - started >= AUTOFILL_STEP_MAX_MS) return now;
    }
  };

  // watching(): is this page part of an application we follow. inPanel(el): a click on our own panel.
  // flush(): bring the draft up to date at the click. onSubmit / onNext / onOther: what to do about the verdict.
  F.watchSteps = ({ watching, inPanel, flush, onSubmit, onNext, onOther }) => {
    let run = null;   // the click being judged: { before, formSent }
    let waiting = null;   // an unsure click that may still leave the page: { leave, timer }

    const stopWaiting = () => {
      if (!waiting) return;
      window.removeEventListener('pagehide', waiting.leave);
      clearTimeout(waiting.timer);
      waiting = null;
    };

    const finish = (verdict) => ({ submit: onSubmit, next: onNext }[verdict] || onOther)();

    const sentBy = (state) => state.formSent
      || (state.before.filled.size ? F.net.sent([...state.before.filled.values()]) : F.net.anySent());

    // The click's end in the application log: what changed, what was decided.
    const logIt = (id, info, before, after, verdict, sent, requests) => F.stepLog.end(id, {
      ...info, verdict, sent, requests, signals: F.stepSignals(before, after),
    }, [...before.filled.values()]);

    const begin = async (via, target) => {
      flush();
      run = { before: F.stepSnapshot(), formSent: false };
      F.net.begin();
      const state = run;
      const click = F.describeClick(target);
      const id = F.stepLog.begin(via, click);   // the click's place in the log is taken now, the verdict comes later
      const started = Date.now();
      // leaving the page: whoever reads the next page needs to know what we saw
      const leave = () => {
        try {
          sessionStorage.setItem(PENDING_KEY, JSON.stringify({
            at: Date.now(), id, sent: sentBy(state), before: pack(state.before), via, click,
            requests: F.net.log([...state.before.filled.values()]),
          }));
        } catch (_) { /* locked frame */ }
      };
      stopWaiting();   // the newest click is the one the next page is judged against
      window.addEventListener('pagehide', leave);
      try {
        const after = await settled();
        const sent = sentBy(state);
        const requests = F.net.log([...state.before.filled.values()]);
        const verdict = F.judgeStep(state.before, after, sent, requests);
        logIt(id, { via, click, formSent: state.formSent, waitedMs: Date.now() - started, afterReload: false },
          state.before, after, verdict, sent, requests);
        // An unsure click may still be on its way out: a plain form post waits on the server, longer than
        // the quiet time, and the page leaves afterwards. Keep listening, so the next page can judge it.
        // Lever's Submit only opens a human check; the form is sent after you solve it, minutes later.
        if (verdict === 'unsure') waiting = { leave, timer: setTimeout(stopWaiting, AUTOFILL_STEP_UNSURE_WAIT_MS) };
        else window.removeEventListener('pagehide', leave);
        finish(verdict);
      } catch (e) {
        window.removeEventListener('pagehide', leave);
        throw e;
      } finally {
        run = null;
      }
    };

    const trigger = (event, formSend, via) => {
      if (!event.isTrusted || !watching() || inPanel(event.target)) return;
      if (run) { run.formSent = run.formSent || formSend; return; }   // one click, one judgement
      begin(via, event.target.closest?.(CLICKABLE) || event.target).catch(() => {});
      if (formSend) run.formSent = true;
    };

    document.addEventListener('click', (event) => {
      if (event.target.closest?.(CLICKABLE)) trigger(event, false, 'click');
    }, true);
    // The browser says so itself when a form is sent, whatever the button says or whether Enter was pressed.
    document.addEventListener('submit', (event) => trigger(event, true, 'form-submit'), true);
    document.addEventListener('keydown', (event) => {
      if (event.key === 'Enter' && event.target.matches?.('input')) trigger(event, false, 'enter');
    }, true);

    // The page this click led to: judge it against what the last page looked like.
    (async () => {
      let pending;
      try {
        pending = JSON.parse(sessionStorage.getItem(PENDING_KEY) || 'null');
        sessionStorage.removeItem(PENDING_KEY);
      } catch (_) { return; }
      if (!pending) return;
      // a click that left the page and was not judged: say why, so a missing submit is never a mystery
      const age = Date.now() - pending.at;
      if (age > AUTOFILL_STEP_PENDING_MS || !watching()) {
        F.log('step', `a click on the page before this one was not judged: ${age > AUTOFILL_STEP_PENDING_MS ? `${Math.round(age / 1000)} s passed` : 'this page is not followed'}`, 'warn');
        return;
      }
      const before = unpack(pending.before);
      const after = await settled();
      const requests = pending.requests || [];
      const verdict = F.judgeStep(before, after, pending.sent, requests);
      logIt(pending.id, { via: pending.via, click: pending.click, formSent: false, waitedMs: Date.now() - pending.at, afterReload: true },
        before, after, verdict, pending.sent, requests);
      finish(verdict);
    })().catch((e) => F.log('step', `judging the click on the page before this one failed: ${F.safeText(e.message)}`, 'error'));

    return { busy: () => run !== null };
  };
})(window.JcoFill);
