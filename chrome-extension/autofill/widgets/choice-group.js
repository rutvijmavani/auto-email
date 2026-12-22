// One question answered with radio buttons or tick boxes ("Less than 2 / 2-5 / 5-8 / 8+"). The box
// that holds them stands for the question; an answer takes the one option that says it.
// A tick-box group may allow several: only the saved answer is ticked, nothing else.
((F) => {
  const BOXES = 'input[type="radio"], input[type="checkbox"]';
  const SEPARATOR = '; ';

  const boxesIn = (el) => [...el.querySelectorAll(BOXES)];
  // The innermost holder of two or more such boxes that has no other kind of box inside.
  const isGroup = (el) => {
    if (!el.matches?.(AUTOFILL_CHOICE_GROUPS) || el.querySelector(AUTOFILL_CHOICE_GROUPS)) return false;
    const boxes = boxesIn(el);
    const radioNames = new Set(boxes.filter((b) => b.type === 'radio').map((b) => b.name));
    // a text box next to an option's own box ("Custom: ____") belongs to that option, not to another question
    const ownItem = (o) => { const item = o.closest('label, li'); return item && el.contains(item) && item.querySelector(BOXES); };
    const others = [...el.querySelectorAll('select, textarea, input:not([type="hidden"])')]
      .filter((o) => !boxes.includes(o) && !ownItem(o));
    return boxes.length >= 2 && radioNames.size <= 1 && !others.length;
  };
  F.inChoiceGroup = (box) => {
    const holder = box.closest(AUTOFILL_CHOICE_GROUPS);
    return !!holder && isGroup(holder);
  };

  const wordsOf = (box) => F.clean(F.shownText(box.labels?.[0]) || box.getAttribute('aria-label'));
  // what fill() and pickOption() work on: the words of each option, and its box
  const optionsOf = (el) => boxesIn(el).map((input) => ({ textContent: wordsOf(input), input }))
    .filter((o) => o.textContent);

  F.widgets.push({
    name: 'choice-group',
    list: true,
    matches: isGroup,
    find: () => [...document.querySelectorAll(AUTOFILL_CHOICE_GROUPS)].filter(isGroup),
    label: (el) => F.shownText(el.querySelector(':scope > legend, :scope > label')) || F.ariaLabel(el),
    read: (el) => boxesIn(el).filter((b) => b.checked).map(wordsOf).join(SEPARATOR),
    async fill(el, { names, choose }) {
      const options = optionsOf(el);
      // tick boxes may hold several answers, saved as "Asian; Woman": each is one option
      const several = options.some((o) => o.input.type === 'checkbox') && names?.[0]?.includes(SEPARATOR);
      const wanted = several ? names[0].split(SEPARATOR).map((part) => [F.norm(part)]) : [names];
      const problems = [];
      for (const part of wanted) {
        const option = await F.pickOption(options, part, several ? null : choose);
        if (!option) problems.push(F.noOptionLike(part));
        else if (!option.input.checked) option.input.click();
        if (option && !await F.waitFor(() => option.input.checked)) problems.push(F.why.notKept);
      }
      return problems[0] || '';
    },
  });
})(window.JcoFill);
