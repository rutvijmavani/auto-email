// SuccessFactors's own rules. Its forms are tables: a work or school entry is one table.axial holding that
// entry's boxes, repeated with the same labels each time. Only the boxes a saved job or school answers
// (employer, title, dates, institution, degree...) are filled from your saved history; every other box
// of the same table ("Type of Company", "Status") is an ordinary question. Labels end with a colon.
((F) => {
  const columnsOf = (label) => Object.values(AUTOFILL_HISTORY).filter((kind) => Object.values(kind.boxes).some((re) => re.test(label)));
  const isHistoryBox = (el) => columnsOf(F.labelOf(el)).length > 0;

  // A table is an entry only if it holds an employer or an institution box.
  const isEntry = (table) => [...table.querySelectorAll('input')].some((el) => {
    const label = F.labelOf(el);
    return Object.values(AUTOFILL_HISTORY).some((kind) => kind.boxes[kind.key[0]].test(label));
  });

  const entryOf = (el) => {
    const table = el.closest(AUTOFILL_SF_ENTRY);
    return table && isEntry(table) ? table : null;
  };
  const skips = (el) => Boolean(entryOf(el)) && isHistoryBox(el);

  // A date is one box that takes the whole date: the saved year, month and day are written into it.
  // The date boxes sit inside shadow roots, so the page's own table holds the picker element, not the input.
  const boxOf = (el) => {
    const label = F.labelOf(el);
    return { el, label, part: F.widgetOf(el).dateText ? 'date' : '' };
  };

  const blocks = () => {
    const found = new Map();
    for (const el of F.allFields()) {
      const table = entryOf(el);
      if (!table || !isHistoryBox(el)) continue;
      if (!found.has(table)) found.set(table, []);
      found.get(table).push(boxOf(el));
    }
    return [...found.values()];
  };

  // "+ Add Another" is a link whose span says which section it adds to ("Add Another What is your educational background?").
  const addFor = (kind) => [...document.querySelectorAll(AUTOFILL_SF_ADD)]
    .find((el) => AUTOFILL_ADD_WORDS.test(F.clean(el.textContent)) && AUTOFILL_SF_SECTIONS[kind].test(el.getAttribute('aria-label') || '')
      && F.visible(el));

  // The page after a submit says so in words, whatever the request looked like. Only the click that
  // made the boxes go away counts: a later click on that thank-you page ("Return to Job search") is not a second submit.
  const finalStep = (requests, pages, s) => (s.filledBefore > 0 && s.gone === s.filledBefore
    && AUTOFILL_SF_SENT.test(document.body?.innerText || '') ? 'submit' : null);

  const label = (el, text) => text.replace(/\s*:\s*$/, '');

  F.platforms.push({ name: 'successfactors', skips, label, afterFill: () => {}, fillMore: () => F.fillHistory(blocks, addFor), finalStep });
})(window.JcoFill);
