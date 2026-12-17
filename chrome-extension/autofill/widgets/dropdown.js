// A dropdown you can type in (role="combobox", as on Greenhouse).
((F) => {
  const picked = (el) => [...(el.parentElement?.parentElement?.querySelectorAll(
    '[class*="single-value"], [class*="singleValue"], [class*="multi-value__label"]') || [])]
    .map((n) => F.clean(n.textContent)).join('; ');

  // Only the list this box names counts; another field's late results must not.
  const listNow = (el) => document.getElementById(el.getAttribute('aria-controls') || '');
  const optionsNow = (el) => [...(listNow(el)?.querySelectorAll('[role="option"]') || [])];

  const open = (el) => {
    el.focus();
    F.press(el, 'ArrowDown', 40);
  };

  // Click the option and check it was taken: typed text left in an open box is not a choice.
  const finish = async (el, option, boxShows) => {
    if (option) option.click();
    const done = option && await F.waitFor(() => picked(el)
      || (el.getAttribute('aria-expanded') !== 'true' && boxShows()));
    if (!done) {
      F.setText(el, '');
      if (el.getAttribute('aria-expanded') === 'true') F.press(el, 'Escape', 27);
    }
    el.blur();
    return !!done;
  };

  // names: what the option may be called (null: take it only if it is the one choice).
  // typed: type into the box when the open list lacks it.
  const fill = async (el, { names, typed, choose }) => {
    const match = (options) => (names ? names.map((name) => F.matchOption(options, name)).find(Boolean)
      : (options.length === 1 ? options[0] : null));
    const found = () => {
      const options = optionsNow(el);
      return options.length ? options : null;
    };
    open(el);
    const first = await F.waitFor(found);   // the whole list, where it opens with one
    let option = first && match(first);
    // Long or search lists (country, location) show the match only after typing.
    for (const name of typed && names ? names : []) {
      if (option) break;
      F.setText(el, name);
      option = await F.waitFor(() => F.matchOption(found() || [], name));
    }
    if (!option && names && choose) {
      // a list that opened empty only has the results of what was typed
      if (first) F.setText(el, '');
      const list = first ? await F.waitFor(found) : found();
      const text = list && await choose(list.map((o) => F.clean(o.textContent)));
      option = text && (found() || []).find((o) => F.norm(o.textContent) === F.norm(text));
    }
    const wanted = option && F.norm(option.textContent);
    if (await finish(el, option, () => F.norm(el.value) === wanted)) return '';
    return option ? F.why.notKept : F.noOptionLike(names);
  };

  // The list does not have your school: its "Other" or "Not listed" choice. Only when the list has
  // answered and nothing in it holds the school's name; a list still loading is left alone.
  const pickNotListed = async (el, names) => {
    open(el);
    F.setText(el, names[0]);
    await F.sleep(AUTOFILL_OPTION_WAIT_MS);   // the full wait: early results may be of the old text
    const answered = optionsNow(el).length || AUTOFILL_NO_RESULT_WORDS.test(listNow(el)?.textContent || '');
    const option = answered
      ? await F.findNotListed(names, () => optionsNow(el), (word) => F.setText(el, word)) : null;
    return finish(el, option, () => AUTOFILL_NOT_LISTED_WORDS.test(F.clean(el.value)));
  };

  F.widgets.push({
    name: 'dropdown',
    list: true,
    matches: (el) => el.getAttribute('role') === 'combobox',
    // some dropdowns keep the choice in the box itself, others beside it
    read: (el) => picked(el) || el.value,
    fill,
    pickNotListed,
  });
})(window.JcoFill);
