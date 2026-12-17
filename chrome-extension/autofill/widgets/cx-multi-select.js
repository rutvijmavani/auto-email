// Oracle Cloud's multiple-choice list (class "cx-multi-select-input": Preferred Location ...). The
// items are options of a listbox that stays open after a pick; a picked item says aria-selected="true".
// Each fill adds one choice. The opening, tapping and checking are shared with the single list.
((F) => {
  const isOurs = (el) => el.tagName === 'INPUT' && el.classList.contains('cx-multi-select-input');

  const picked = (el, wanted, items) => items.some((item) => F.norm(item.textContent) === wanted
    && item.getAttribute('aria-selected') === 'true');

  // The tags of the choices made are drawn by the page in a shape not known here, so what this widget
  // picked itself is remembered (per box) and read back; a redrawn box starts empty, which is safe:
  // an item already ticked is never tapped again (cx-list.js).
  const chosen = new WeakMap();
  const pick = F.cxPicker({ items: AUTOFILL_CX_ITEMS, picked, pickShowsInBox: false, toggles: true });
  const fill = async (el, wanted) => {
    const problem = await pick(el, wanted);
    if (!problem) chosen.set(el, wanted.value || '');
    return problem;
  };

  F.widgets.push({
    name: 'cx-multi-select',
    list: true,
    selector: 'input.cx-multi-select-input',
    matches: isOurs,
    read: (el) => chosen.get(el) || '',
    fill,
  });
})(window.JcoFill);
