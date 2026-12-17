// Lever's own rules: a question's title sits in the question's wrapper (its <label> also holds the
// location pop-up, and a Yes/No list has no label at all), and the application ends on a "thanks"
// address instead of a call we could watch.
((F) => {
  const label = (el, text) => {
    const title = el.closest(AUTOFILL_LEVER_QUESTION)?.querySelector(AUTOFILL_LEVER_TITLE);
    return title ? F.clean(F.shownText(title).replace(/✱/g, '')) || text : text;
  };

  // One page, so there is no "Next": the page has moved to the thanks address, or it has not.
  const finalStep = (requests, pages) => {
    const { done } = AUTOFILL_LEVER_CALLS;
    return done.test(pages.to || '') && !done.test(pages.from || '') ? 'submit' : '';
  };

  F.platforms.push({ name: 'lever', label, afterFill: () => {}, finalStep });
})(window.JcoFill);
