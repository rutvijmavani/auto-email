// Ashby: a box the page does not tie to its title (Location) is asked by that title; a box is required
// when its question's title says so (a lone "I Acknowledge" tick box has no required mark of its own); and the
// application ends on the same page: its calls do not carry your answers (they were saved box by box
// while you filled), so the end is read from the page - every box you filled is gone and a message
// appeared in its place.
((F) => {
  const label = (el, text) => text
    || F.clean(F.shownText(el.closest(AUTOFILL_ASHBY_ENTRY)?.querySelector(AUTOFILL_ASHBY_TITLE)));

  const required = (el) => !!el.closest(`${AUTOFILL_ASHBY_ENTRY}, ${AUTOFILL_ASHBY_GROUP}`)
    ?.querySelector(AUTOFILL_ASHBY_TITLE)?.matches(AUTOFILL_ASHBY_REQUIRED);

  const finalStep = (requests, pages, s) => (s.filledBefore > 0 && s.gone === s.filledBefore
    && !s.filledAfter && s.newNotes.length && s.errorsAfter <= s.errorsBefore ? 'submit' : '');

  F.platforms.push({ name: 'ashby', label, required, afterFill: () => {}, finalStep });
})(window.JcoFill);
