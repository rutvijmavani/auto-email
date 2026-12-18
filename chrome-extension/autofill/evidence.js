// What the page showed when a box could not be filled. One job: collect it for every widget in one
// place, so a "left blank" line says why and the cause is clear from the log or the email alone.
// Widgets do nothing special: the three shared helpers in base.js (setText, matchOption, pickOption)
// tell this file what they typed and which choices they looked at, and the engine opens and closes
// the note around each box.
// It holds lengths and how the box compares with each choice, never your typed answer; the choices
// are the page's own text. (Quotes are still stripped on the way out by F.safeText / unknown.js.)
((F) => {
  let note = null;

  const clip = (text) => F.clean(text).slice(0, AUTOFILL_EVIDENCE_TEXT_MAX);

  // How the box's text compares with one choice: the same, the start of it, or its first part
  // ("Boston" for "Boston, Suffolk, MA"). This is what shows a pick that was kept but not recognised.
  const relation = (box, choice) => {
    if (!box) return '';
    const text = F.norm(choice);
    if (box === text) return 'same';
    if (text.startsWith(box)) return 'start';
    return F.leadOf(choice) === box ? 'first part' : '';
  };

  const stateOf = (el) => ({
    box: `${el.tagName.toLowerCase()}${el.type ? `:${el.type}` : ''}${el.getAttribute('role') ? `/${el.getAttribute('role')}` : ''}`,
    open: el.getAttribute('aria-expanded') || '',
    busy: (document.getElementById(el.getAttribute('aria-controls') || '') || el).getAttribute('aria-busy') || '',
  });

  F.evidence = {
    // A new box starts: the note of the one before is dropped.
    begin(el) { note = { el, lookups: 0, empty: 0, typed: 0, last: null }; },

    // setText: only how many characters were typed.
    typed(el, value) { if (note?.el === el) note.typed = String(value).length; },

    // matchOption / pickOption: the choices looked at, and the box at that moment.
    looked(options) {
      if (!note) return;
      note.lookups += 1;
      if (!options.length) { note.empty += 1; return; }
      const box = F.norm(note.el.value ?? '');
      note.last = {
        total: options.length,
        boxChars: box.length,
        choices: options.slice(0, AUTOFILL_EVIDENCE_CHOICES_MAX).map((o) => ({ text: clip(o.textContent), is: relation(box, o.textContent) })),
        ...stateOf(note.el),
      };
    },

    // The note for the box that just failed, as plain data (it goes to the log, the email and unknowns.jsonl).
    end(el) {
      const taken = note?.el === el ? note : null;
      note = null;
      return {
        ...stateOf(el),
        boxCharsNow: F.norm(el.value ?? '').length,
        typedChars: taken?.typed || 0,
        lookups: taken?.lookups || 0,
        emptyLookups: taken?.empty || 0,
        seen: taken?.last || null,
      };
    },

    // One line for a person: the same data as a sentence.
    text(e) {
      if (!e) return '';
      const parts = [`box ${e.box}, ${e.boxCharsNow} chars now`, `typed ${e.typedChars} chars`,
        `${e.lookups} looks at the list (${e.emptyLookups} empty)`];
      if (e.open || e.busy) parts.push(`list open=${e.open || '?'} busy=${e.busy || '?'}`);
      if (e.seen) {
        const list = e.seen.choices.map((c, i) => `${i + 1}. ${c.text}${c.is ? ` [box = ${c.is}]` : ''}`).join(' ; ');
        parts.push(`last choices seen (${e.seen.total}, box ${e.seen.boxChars} chars then): ${list}`);
      } else parts.push('no choices were ever seen');
      return parts.join(' | ');
    },
  };
})(window.JcoFill);
