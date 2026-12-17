// iCIMS's dropdown: a link that opens a list, standing in for a hidden <select>.
((F) => {
  const SUFFIX = '_icimsDropdown';
  const isMine = (el) => el.tagName === 'A' && el.id.endsWith(SUFFIX) && el.getAttribute('role') === 'combobox';
  const panelOf = (el) => document.getElementById(`${el.id}_ctnr`);
  const isOpen = (el) => el.getAttribute('aria-expanded') === 'true';
  const press = (node) => ['mousedown', 'mouseup', 'click'].forEach((type) => node.dispatchEvent(
    new MouseEvent(type, { bubbles: true, cancelable: true }),
  ));

  const read = (el) => {
    const text = F.clean(el.querySelector('.dropdown-text')?.textContent);
    return AUTOFILL_PLACEHOLDER_WORDS.test(text) ? '' : text;
  };

  // index -1 is "Make a Selection"; options the search has filtered away take no space
  const optionsNow = (el) => [...(panelOf(el)?.querySelectorAll('[role="option"]') || [])]
    .filter((o) => o.getAttribute('dropdown-index') !== '-1' && o.getClientRects().length);

  const type = (box, text) => {
    F.setText(box, text);
    box.dispatchEvent(new KeyboardEvent('keyup', { bubbles: true }));
  };

  // names: what the option may be called (null: take it only if it is the one choice).
  // typed: use the list's search box when the open list lacks it.
  const fill = async (el, { names, typed, choose }) => {
    const found = () => {
      const options = optionsNow(el);
      return options.length ? options : null;
    };
    const match = (options, wanted) => F.pickOption(options || [], wanted, null);
    if (!isOpen(el)) press(el);
    const first = await F.waitFor(found);
    let option = first && await match(first, names);
    const search = panelOf(el)?.querySelector('input.dropdown-search:not(.dropdown-invisible)');
    for (const name of typed && names && search ? names : []) {
      if (option) break;
      type(search, name);
      await F.sleep(AUTOFILL_OPTION_WAIT_MS);   // the full wait: early results may be of the old text
      option = await match(found(), [name]);
    }
    if (!option && names && choose) {
      if (search?.value) {
        type(search, '');
        await F.sleep(AUTOFILL_OPTION_WAIT_MS);
      }
      const list = found();
      option = list && await F.pickOption(list, names, choose);
    }
    let done = false;
    if (option) {
      const wanted = F.norm(option.textContent);
      press(option);
      done = !!await F.waitFor(() => F.norm(read(el)) === wanted);
    }
    if (isOpen(el)) press(el);
    if (done) return '';
    return option ? F.why.notKept : F.noOptionLike(names);
  };

  // The list does not have your school: its "Other" or "Not listed" choice. Only when the list has
  // answered and nothing in it holds the school's name.
  const pickNotListed = async (el, names) => {
    if (!isOpen(el)) press(el);
    await F.waitFor(() => optionsNow(el).length);
    const search = panelOf(el)?.querySelector('input.dropdown-search:not(.dropdown-invisible)');
    if (search) {
      type(search, names[0]);
      await F.sleep(AUTOFILL_OPTION_WAIT_MS);
    }
    const answered = optionsNow(el).length || AUTOFILL_NO_RESULT_WORDS.test(panelOf(el)?.textContent || '');
    const option = answered
      ? await F.findNotListed(names, () => optionsNow(el), search && ((word) => type(search, word))) : null;
    if (option) press(option);
    const done = option && await F.waitFor(() => AUTOFILL_NOT_LISTED_WORDS.test(read(el)));
    if (isOpen(el)) press(el);
    return !!done;
  };

  F.widgets.push({
    name: 'icims-dropdown',
    list: true,
    selector: 'a.dropdown-select[role="combobox"]',
    matches: isMine,
    label: (el) => F.shownText(document.getElementById(`label_${el.id.slice(0, -SUFFIX.length)}`))
      || F.ariaLabel(el),
    read,
    fill,
    pickNotListed,
    // the hidden list it stands in for, and its search box
    companion: (el) => (el.tagName === 'SELECT' ? !!document.getElementById(`${el.id}${SUFFIX}`)
      : el.matches('input.dropdown-search')),
  });
})(window.JcoFill);
