// The application log, page side (design 11.8): times one Fill click and tells the background worker
// what it did. After that it reports what the boxes hold, so "changed" can be counted. Numbers about the
// fill leave the browser only after Submit (fill-store.js, fill-send.js); this file never talks to the VM.
((F) => {
  let open = true;   // false once the background worker has no open fill for this application

  const itemOf = (result) => {
    const el = result.el && F.live(result.el);
    const key = el ? F.keyOf(el) : '';
    return { left: !!result.problem, required: !!el && F.isRequired(el), key, shown: F.filledAs.get(key)?.shown || '' };
  };

  // Called when the Fill button is clicked.
  F.fillLog = {
    begin() {
      const run = { at: Date.now(), started: performance.now(), clock: { ms: 0 } };
      F.askClock = run.clock;
      return run;
    },

    // Called when the fill is done. Never fails the fill.
    end(run, results) {
      if (F.askClock === run.clock) F.askClock = null;
      open = true;
      try {
        const fill = FillCount.summarize({
          id: crypto.randomUUID(), at: run.at, fillMs: performance.now() - run.started,
          serverMs: run.clock.ms, items: results.map(itemOf),
        });
        return F.send({ type: 'AUTOFILL_FILL_LOG', key: F.draftKey(), fill }).catch(() => {});
      } catch (_) {
        return Promise.resolve();
      }
    },

    // What the boxes hold now (answers: save.js's onForm), and whether the application was sent.
    async report(key, answers, sent) {
      if (!open && !sent) return;
      try {
        const values = Object.fromEntries(answers.map((a) => [a.field, a.value]));
        open = (await F.send({ type: 'AUTOFILL_FILL_LOG', key, values, sent })).open > 0;
      } catch (_) { /* the log must never get in the way of saving */ }
    },
  };
})(window.JcoFill);
