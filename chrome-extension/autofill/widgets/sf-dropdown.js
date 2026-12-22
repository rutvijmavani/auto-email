// SuccessFactors's dropdown: a text box with a button beside it that opens a list (role="listbox").
// The box shows the choice; the list is found by the box's "aria-controls". Its first choice, "No
// Selection", is the empty state, never an answer.
((F) => {
  const isMine = (el) => el.tagName === 'INPUT' && el.classList.contains(AUTOFILL_SF_PICKLIST_CLASS);
  const isOpen = (el) => el.getAttribute('aria-expanded') === 'true';
  const buttonOf = (el) => document.getElementById(el.id.replace(/_input$/, '_selectButton')) || el;

  const read = (el) => {
    const text = F.clean(el.value);
    return AUTOFILL_SF_NO_SELECTION.test(text) ? '' : text;
  };

  // Only the list this box names counts; "No Selection" and rows the search has hidden do not.
  const optionsNow = (el) => [...(document.getElementById(el.getAttribute('aria-controls') || '')
    ?.querySelectorAll('[role="option"]') || [])]
    .filter((o) => !AUTOFILL_SF_NO_SELECTION.test(F.clean(o.textContent)) && o.getClientRects().length);

  const toggle = (el) => F.tap(buttonOf(el));

  const type = (el, text) => {
    F.setText(el, text);
    el.dispatchEvent(new KeyboardEvent('keyup', { bubbles: true }));
  };

  // names: what the option may be called (null: take it only if it is the one choice).
  // typed: type into the box when the open list lacks it.
  const fill = async (el, { names, typed, choose }) => {
    const found = () => {
      const options = optionsNow(el);
      return options.length ? options : null;
    };
    const match = (options, wanted) => F.pickOption(options || [], wanted, null);
    if (!isOpen(el)) toggle(el);
    const first = await F.waitFor(found);
    let option = first && await match(first, names);
    for (const name of typed && names ? names : []) {
      if (option) break;
      type(el, name);
      await F.sleep(AUTOFILL_OPTION_WAIT_MS);   // the full wait: early rows may be of the old text
      option = await match(found(), [name]);
    }
    if (!option && names && choose) {
      if (el.value) {
        type(el, '');
        await F.sleep(AUTOFILL_OPTION_WAIT_MS);
      }
      const list = found();
      option = list && await F.pickOption(list, names, choose);
    }
    let done = false;
    if (option) {
      const wanted = F.norm(option.textContent);
      F.tap(option);
      done = !!await F.waitFor(() => F.norm(read(el)) === wanted);
    }
    if (isOpen(el)) toggle(el);
    if (!done && el.value && !read(el)) type(el, '');
    if (done) return '';
    return option ? F.why.notKept : F.noOptionLike(names);
  };

  F.widgets.push({
    name: 'sf-dropdown',
    list: true,
    selector: `input.${AUTOFILL_SF_PICKLIST_CLASS}`,
    matches: isMine,
    // the row's own label cell, when the box has no label of its own
    label: (el) => F.ariaLabel(el) || F.shownText(el.closest('tr')?.querySelector('th label')),
    read,
    fill,
  });
})(window.JcoFill);
