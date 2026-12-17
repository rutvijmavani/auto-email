// Greenhouse's own rules: the "Employment" and "Education" blocks. Their boxes are numbered
// ("company-name-0", "school--0") and sit in one box per entry. They are filled from your saved jobs
// and schools (autofill/history.js), never from single saved answers, and not saved as answers.
((F) => {
  const BOXES = 'input:not([type="hidden"]):not([type="file"]), select, textarea';
  const blockOf = (el) => el.closest(AUTOFILL_GREENHOUSE_BLOCKS);

  // Numbered too, so a box of another site that only sits in a similar class is left alone.
  const skips = (el) => Boolean(blockOf(el)) && AUTOFILL_GREENHOUSE_NUMBERED.test(el.id);

  // A date is two boxes, "Start date month" and "Start date year", under one name.
  const boxOf = (el) => {
    const label = F.labelOf(el);
    const [, group, part] = label.match(/^((?:start|end) date)\s+(month|year)$/i) || [];
    return group ? { el, label: group, part: part.toLowerCase() } : { el, label, part: '' };
  };

  const blocks = () => {
    const found = new Map();
    for (const el of document.querySelectorAll(BOXES)) {
      // the page may hide a tick box behind its own drawing of it
      if (!skips(el) || !(el.type === 'checkbox' || F.visible(el))) continue;
      const block = blockOf(el);
      if (!found.has(block)) found.set(block, []);
      found.get(block).push(boxOf(el));
    }
    return [...found.values()];
  };

  // Each section ends with its own "Add another".
  const addFor = (kind) => [...document.querySelector(AUTOFILL_GREENHOUSE_SECTIONS[kind])
    ?.querySelectorAll(AUTOFILL_ADD_CONTROLS) || []]
    .find((el) => AUTOFILL_ADD_WORDS.test(F.clean(el.innerText || el.textContent)));

  const fillMore = () => F.fillHistory(blocks, addFor);

  // One page, so there is no "Next": the application is sent, or it is not. Proven by Greenhouse's own
  // call, or by the page moving to its confirmation address.
  const finalStep = (requests, pages) => {
    const { submit, done } = AUTOFILL_GREENHOUSE_CALLS;
    if (F.madeCall(requests, submit)) return 'submit';
    return done.test(pages.to || '') && !done.test(pages.from || '') ? 'submit' : '';
  };

  F.platforms.push({ name: 'greenhouse', skips, afterFill: () => {}, fillMore, finalStep });
})(window.JcoFill);
