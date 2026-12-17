// A reading of the application page: what you filled, what is still empty, error text, message
// blocks and whether the filled boxes are locked. Read before a click and again after it;
// step-outcome.js compares the two. This file only reads, it decides nothing.
((F) => {
  const shown = (el) => !el.closest(F.OUR_PANELS) && F.visible(el);
  const textOf = (el) => F.clean(el.innerText).slice(0, AUTOFILL_NOTE_MAX);

  const errorsNow = () => [...document.querySelectorAll(AUTOFILL_ERROR_SELECTOR)]
    .filter((el) => shown(el) && (el.getAttribute('aria-invalid') === 'true' || textOf(el))).length;

  // Message blocks that are not errors: a "thank you" box, a status line.
  const notesNow = () => new Set([...document.querySelectorAll(AUTOFILL_MESSAGE_SELECTOR)]
    .filter((el) => shown(el) && !el.matches(AUTOFILL_ERROR_SELECTOR) && !el.querySelector(AUTOFILL_ERROR_SELECTOR))
    .map(textOf).filter(Boolean));

  const locked = (el) => el.disabled || el.readOnly || el.getAttribute('aria-disabled') === 'true'
    || el.getAttribute('aria-readonly') === 'true';

  F.stepSnapshot = () => {
    const filled = new Map();   // box -> what it holds
    const empty = new Set();
    let lockedCount = 0;
    for (const el of F.fields()) {
      const key = F.keyOf(el);
      const value = F.held(el);
      if (value) {
        filled.set(key, value);
        if (locked(el)) lockedCount += 1;
      } else empty.add(key);
    }
    return {
      filled, empty, lockedCount, errors: errorsNow(), notes: notesNow(),
      url: location.href,   // some sites show the step number in the page address
      pageText: F.norm(document.body?.innerText || ''),   // to see whether the page shows your answers back
    };
  };
})(window.JcoFill);
