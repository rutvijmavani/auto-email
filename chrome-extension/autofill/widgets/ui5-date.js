// A date box drawn by SAP's UI5 (SuccessFactors). What the scan of a real form shows: the page holds a
// custom element whose shadow root has <input class="ui5-input-inner" placeholder="MM/DD/YYYY"
// aria-roledescription="Date Input">, and that input holds the date as text ("02/01/2025"). The
// element's own tag name is not in the scan, so the box is found by that input, not by a tag.
// The box we fill is the outermost element that holds it (the one in the page itself).
((F) => {
  const INNER = 'input[aria-roledescription="Date Input"]';
  // The input inside an element's shadow roots, however deep the roots are nested (null if none).
  const innerOf = (host) => {
    const roots = [host.shadowRoot].filter(Boolean);
    for (const root of roots) {
      const found = root.querySelector(INNER);
      if (found) return found;
      root.querySelectorAll('*').forEach((el) => el.shadowRoot && roots.push(el.shadowRoot));
    }
    return null;
  };

  const hosts = () => [...document.querySelectorAll('*')].filter((el) => el.shadowRoot && innerOf(el));
  const isMine = (el) => Boolean(el.shadowRoot) && Boolean(innerOf(el));

  // The saved parts written in this box's own pattern (autofill/date-pattern.js).
  const dateText = (el, parts, isEnd) => F.datePattern.text(innerOf(el).getAttribute('placeholder') || AUTOFILL_UI5_DATE_PATTERN, parts, isEnd);

  const read = (el) => F.clean(innerOf(el)?.value);

  const fill = async (el, { value }) => {
    if (!value) return F.noOptionLike(null);
    const box = innerOf(el);
    box.focus();
    F.setText(box, value);
    F.press(box, 'Enter', 13);
    box.blur();
    return await F.waitFor(() => F.norm(read(el)) === F.norm(value)) ? '' : F.why.notKept;
  };

  F.widgets.push({
    name: 'ui5-date',
    find: hosts,
    matches: isMine,
    anyType: true,
    // the row's own label cell; the box inside the shadow root says only "Date picker"
    label: (el) => F.shownText(el.closest('tr')?.querySelector('th label')) || F.ariaLabel(el),
    read,
    fill,
    dateText,
  });
})(window.JcoFill);
