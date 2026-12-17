// Oracle Cloud's own rules ("Candidate Experience" pages). Its boxes are drawn by the widgets in
// widgets/cx-*.js and widgets/pill-group.js; what is left here is judging a click (settings.js,
// AUTOFILL_ORACLE_CALLS):
//   submit  Oracle's own "send application" call succeeded
//   next    the step number in the page address went up (Next sends no call)
// Work and school entries (the pop-ups) are in oracle-history.js.
// Both are told before the error check (step-outcome.js finalStep): the page keeps showing error
// text from the step just left, and a send that succeeded was accepted whatever the page says.
((F) => {
  const stepOf = (url) => Number((AUTOFILL_ORACLE_CALLS.step.exec(url || '') || [])[1]) || 0;

  const finalStep = (requests, pages) => {
    if (F.madeCall(requests, AUTOFILL_ORACLE_CALLS.submit)) return 'submit';
    const from = stepOf(pages?.from);
    return from && stepOf(pages.to) > from ? 'next' : '';
  };

  // The site's own texts, got by asking again for what the page itself asked for (no sign-in).
  // A page that has asked for none gives nothing, and the name is decided from the other clues.
  const fetchCalls = async () => {
    if (!/\/hcmUI\/CandidateExperience\//.test(location.pathname)) return null;
    // The page is drawn by script, so its calls come a little after this file loads: wait for them.
    const calls = () => new Set(performance.getEntriesByType('resource').map((e) => e.name).filter((u) => AUTOFILL_ORACLE_SITE_TEXT_CALLS.test(u)));
    for (let tries = 0; !calls().size && tries < AUTOFILL_ORACLE_CALL_WAIT_TRIES; tries++) {
      await new Promise((done) => setTimeout(done, AUTOFILL_ORACLE_CALL_WAIT_MS));
    }
    const urls = calls();
    const replies = await Promise.all([...urls].map(async (url) => {
      const reply = await fetch(url, { credentials: 'omit' });
      return reply.ok ? F.clues.textOf(await reply.json()).join('\n') : '';
    }));
    return { text: replies.join('\n') };
  };

  F.platforms.push({ name: 'oracle', afterFill: () => {}, finalStep, fetchCalls, ...F.oracleHistory });
})(window.JcoFill);
