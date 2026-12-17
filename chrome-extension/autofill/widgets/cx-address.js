// Oracle Cloud's street address box ("Address Line 1"): it suggests addresses as you type but
// accepts what you typed. Only the typed text is used: a suggestion would also rewrite city, state
// and ZIP code, which have their own saved answers.
((F) => {
  const isAddress = (el) => el.tagName === 'INPUT' && el.classList.contains('cx-select-input--auto-suggest');

  F.widgets.push({
    name: 'cx-address',
    list: false,
    selector: 'input.cx-select-input--auto-suggest',
    matches: isAddress,
    read: (el) => el.value,
    async fill(el, { value }) {
      el.focus();
      F.setText(el, value);
      // closes the suggestions without choosing one
      if (el.getAttribute('aria-expanded') === 'true') F.press(el, 'Escape', 27);
      el.blur();
      await F.sleep(AUTOFILL_OPTION_POLL_MS);
      return F.norm(el.value) === F.norm(value) ? '' : F.why.notKept;
    },
  });
})(window.JcoFill);
