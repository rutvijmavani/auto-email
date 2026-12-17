// What Oracle Cloud's lists (single choice and multiple choice) have in common: a text box that
// owns a list (aria-controls), opens on a click or on its arrow button, shows items that are picked
// with a tap, and may need the wanted text typed first. They differ only in what the items are and
// in how a pick shows (the single list puts it in the box, the multiple list ticks the item).
// F.cxPicker(kind) -> the fill function of a widget of that kind.
((F) => {
  const listOf = (el) => document.getElementById(el.getAttribute('aria-controls') || '');
  const isOpen = (el) => el.getAttribute('aria-expanded') === 'true';
  // open, and not still loading: its items (possibly none) are what it has to offer
  const answered = (el) => isOpen(el) && listOf(el) && listOf(el).getAttribute('aria-busy') !== 'true';

  // The page may act on a press rather than a click: send the whole tap.
  const tap = (node) => ['mousedown', 'mouseup', 'click'].forEach((type) => node.dispatchEvent(
    new MouseEvent(type, { bubbles: true, cancelable: true }),
  ));

  // kind: { items: css selector of one item, picked(el, wanted, items): does the page now show the pick?,
  //         pickShowsInBox: the pick is the box's own text (single list) or shows elsewhere (multiple list),
//         toggles: a tap on a picked item undoes it (multiple list) }
  F.cxPicker = (kind) => {
    const itemsOf = (el) => [...(listOf(el)?.querySelectorAll(kind.items) || [])];

    // One way of opening at a time, stopping as soon as the list has answered.
    const OPENERS = [
      (el) => { el.focus(); el.click(); },
      (el) => { if (!isOpen(el)) document.getElementById(`${el.id}-toggle-button`)?.click(); },
      (el) => { if (!isOpen(el)) F.press(el, 'ArrowDown', 40); },
    ];
    const open = async (el) => {
      for (const opener of OPENERS) {
        opener(el);
        const found = await F.waitFor(() => (itemsOf(el).length || answered(el) ? itemsOf(el) : null));
        if (found) return found;
      }
      return null;
    };

    const close = (el) => {
      if (isOpen(el)) F.press(el, 'Escape', 27);
      el.blur();
    };

    // Tap the item and check the page shows the pick: typed text left in the box is not a choice.
    const finish = async (el, item) => {
      const wanted = item && F.norm(item.textContent);
      // tapping a ticked item of a multiple list would untick it
      if (item && !(kind.toggles && kind.picked(el, wanted, itemsOf(el)))) tap(item);
      const done = item && await F.waitFor(() => kind.picked(el, wanted, itemsOf(el)));
      // a failed pick, or (when the pick shows elsewhere) the words typed to find it, are not wanted in the box
      if (!done || !kind.pickShowsInBox) F.setText(el, '');
      close(el);
      return !!done;
    };

    return async (el, { names, typed, choose }) => {
      const match = (items) => (names ? names.map((name) => F.matchOption(items, name)).find(Boolean)
        : (items.length === 1 ? items[0] : null));
      let first = await open(el);
      if (!first) return F.why.listShut;
      // A list that fills in after it opens (Gender, Country) is empty at first: give it time before
      // judging its choices; a list that is searched stays empty until text is typed.
      if (!first.length) first = await F.waitFor(() => (itemsOf(el).length ? itemsOf(el) : null)) || first;
      let item = match(first);
      // A list that is searched (ZIP code, city) shows the match only after typing.
      for (const name of typed && names ? names : []) {
        if (item) break;
        F.setText(el, name);
        item = await F.waitFor(() => F.matchOption(itemsOf(el), name));
      }
      if (!item && names && choose) {
        // typed text narrows the list: put the whole list back before asking
        if (first.length) F.setText(el, '');
        const list = first.length ? await F.waitFor(() => itemsOf(el)) : itemsOf(el);
        const text = list?.length && await choose(list.map((c) => F.clean(c.textContent)));
        item = text && itemsOf(el).find((c) => F.norm(c.textContent) === F.norm(text));
      }
      if (await finish(el, item)) return '';
      return item ? F.why.notKept : F.noOptionLike(names);
    };
  };
})(window.JcoFill);
