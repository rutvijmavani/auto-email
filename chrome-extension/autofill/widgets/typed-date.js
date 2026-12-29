// A date box that is a plain text input showing its pattern as the placeholder ("mm/dd/yy"), the way
// Avature draws them. Its label is the field's title above it, not the placeholder. Listed before the
// plain text box in manifest.json.
((F) => {
  const isMine = (el) => el.tagName === 'INPUT' && Boolean(el.closest(AUTOFILL_TYPED_DATE_FIELD))
    && AUTOFILL_TYPED_DATE_PATTERN.test(el.getAttribute('placeholder') || '');

  const label = (el) => F.shownText(el.closest(AUTOFILL_TYPED_DATE_TITLE));

  const dateText = (el, parts, isEnd) => F.datePattern.text(el.getAttribute('placeholder'), parts, isEnd);

  F.widgets.push({
    name: 'typed-date',
    list: false,
    selector: `${AUTOFILL_TYPED_DATE_FIELD} input`,
    matches: isMine,
    label,
    read: (el) => el.value,
    async fill(el, { value }) {
      if (!value) return F.noOptionLike(null);
      F.setText(el, value);
      el.dispatchEvent(new Event('blur', { bubbles: true }));
      return F.same(el, el.value, value) ? '' : F.why.notKept;
    },
    dateText,
  });
})(window.JcoFill);
