// Avature's own rules. Its forms are lists of titled boxes; a work or school entry is one div
// ("multipleDatasetEntry_<field>_<n>") holding that entry's boxes, repeated with the same titles each
// time. Only the boxes a saved job or school answers (employer, title, current, dates, university,
// degree, area of study) are filled from your saved history; every other box is an ordinary question.
// Titles end with a colon. Dates are typed boxes (widgets/typed-date.js).
((F) => {
  const entryOf = (el) => {
    const entry = el.closest(AUTOFILL_AVATURE_ENTRY);
    return entry && F.historyBox.isEntry(entry) ? entry : null;
  };
  const skips = (el) => Boolean(entryOf(el)) && F.historyBox.isBox(el);

  const boxOf = (el) => ({ el, label: F.labelOf(el), part: F.widgetOf(el).dateText ? 'date' : '' });

  const blocks = () => {
    const found = new Map();
    for (const el of F.allFields()) {
      const entry = entryOf(el);
      if (!entry || !F.historyBox.isBox(el)) continue;
      if (!found.has(entry)) found.set(entry, []);
      found.get(entry).push(boxOf(el));
    }
    return [...found.values()];
  };

  const label = (el, text) => text.replace(/\s*:\s*$/, '');

  F.platforms.push({ name: 'avature', skips, label, afterFill: () => {}, fillMore: () => F.fillHistory(blocks) });
})(window.JcoFill);
