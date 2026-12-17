// A question answered with round-edged buttons that act as radio buttons (Oracle Cloud's
// "Yes" / "No"): role="radio" on a button, the chosen one has aria-checked="true". The box around
// the buttons stands for the question.
((F) => {
  const PILL = 'button[role="radio"]';
  const HOLDER = '[role="radiogroup"], [role="group"], fieldset';

  const pillsIn = (el) => [...el.querySelectorAll(PILL)];
  const holderOf = (pill) => pill.closest(HOLDER) || pill.parentElement;
  const isPillGroup = (el) => pillsIn(el).length > 0 && holderOf(el.querySelector(PILL)) === el
    && pillsIn(el).every((pill) => holderOf(pill) === el);

  const read = (el) => F.clean(pillsIn(el).find((pill) => pill.getAttribute('aria-checked') === 'true')?.textContent);

  // The nearest text that comes before this box: its earlier neighbours, then (going outwards a few
  // levels) its parent's earlier neighbours. Works whatever tags the page wraps the question in.
  const LEVELS_UP = 4;
  const textBefore = (el) => {
    for (let node = el, level = 0; node && level < LEVELS_UP; node = node.parentElement, level += 1) {
      for (let before = node.previousSibling; before; before = before.previousSibling) {
        const text = F.clean(before.nodeType === Node.TEXT_NODE ? before.textContent : F.shownText(before));
        if (text) return text;
      }
    }
    return '';
  };

  // The question: the group's own name, else the text just before it.
  const label = (el) => F.ariaLabel(el) || F.clean(el.getAttribute('aria-label'))
    || F.shownText(el.querySelector(':scope > legend')) || textBefore(el);

  F.widgets.push({
    name: 'pill-group',
    list: true,
    matches: isPillGroup,
    find: () => [...new Set([...document.querySelectorAll(PILL)].map(holderOf))].filter(isPillGroup),
    label,
    read,
    async fill(el, { names, choose }) {
      const pills = pillsIn(el).filter((pill) => F.clean(pill.textContent));
      const pill = await F.pickOption(pills, names, choose);
      if (!pill) return F.noOptionLike(names);
      if (pill.getAttribute('aria-checked') !== 'true') pill.click();
      return await F.waitFor(() => pill.getAttribute('aria-checked') === 'true') ? '' : F.why.notKept;
    },
  });
})(window.JcoFill);
