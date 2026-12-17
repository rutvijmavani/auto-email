// One part of a Workday date (the month, day or year box). The page draws the number it really
// holds beside the box, so that is what says whether the box took it.
((F) => {
  const isDatePart = (el) => el.tagName === 'INPUT'
    && /^dateSection(Month|Day|Year)-input$/.test(el.getAttribute('data-automation-id') || '');

  const read = (el) => {
    const now = el.getAttribute('aria-valuenow') || el.value;
    return /^\d+$/.test(now) ? String(Number(now)) : '';
  };

  const drawn = (el) => document.getElementById(el.id.replace(/-input$/, '-display'));

  F.widgets.push({
    name: 'date-part',
    list: false,
    selector: 'input[data-automation-id^="dateSection"]',
    matches: isDatePart,
    read,
    async fill(el, { value }) {
      el.focus();
      F.setText(el, value);
      el.blur();
      const kept = await F.waitFor(() => Number((drawn(el) || el).textContent || el.value) === Number(value));
      return kept ? '' : F.why.notKept;
    },
  });
})(window.JcoFill);
