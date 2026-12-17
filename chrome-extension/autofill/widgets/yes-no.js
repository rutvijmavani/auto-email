// A Yes/No question drawn as two buttons (Ashby): the box around them stands for the field.
((F) => {
  const isYesNo = (el) => {
    if (el.tagName !== 'DIV') return false;
    const buttons = el.querySelectorAll(':scope > button[aria-pressed]');
    // inside a form such a button could submit it, so those are never clicked
    return buttons.length === 2 && [...buttons].every((b) => !b.form || b.type === 'button')
      && [...buttons].map((b) => F.norm(b.textContent)).sort().join() === 'no,yes';
  };
  const read = (el) => F.clean(el.querySelector(':scope > button[aria-pressed="true"]')?.textContent);

  F.widgets.push({
    name: 'yes-no',
    list: false,
    matches: isYesNo,
    find: () => [...new Set([...document.querySelectorAll('button[aria-pressed]')]
      .map((b) => b.parentElement))].filter(isYesNo),
    label: (el) => F.shownText(el.parentElement?.querySelector(':scope > label, :scope > legend'))
      || F.ariaLabel(el),
    read,
    // only the exact word: an answer that is neither Yes nor No is left for you
    async fill(el, { value }) {
      const button = [...el.querySelectorAll(':scope > button')].find((b) => F.norm(b.textContent) === F.norm(value));
      button?.click();
      if (!button) return F.noOptionLike([value]);
      return await F.waitFor(() => read(el) === F.clean(button.textContent)) ? '' : F.why.notKept;
    },
  });
})(window.JcoFill);
