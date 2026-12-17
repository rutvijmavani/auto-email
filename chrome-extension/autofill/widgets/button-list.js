// A dropdown drawn as a button (Workday). Inside a form a button without type="button" would
// submit it, so those are never clicked.
((F) => {
  const isButtonList = (el) => el.tagName === 'BUTTON' && el.getAttribute('aria-haspopup') === 'listbox'
    && (!el.form || el.type === 'button');

  const read = (el) => {
    const shown = F.clean(el.textContent);
    return AUTOFILL_BUTTON_EMPTY_WORDS.test(shown) ? '' : shown;
  };

  const listShown = (list) => list.isConnected && list.getClientRects().length > 0
    && getComputedStyle(list).visibility !== 'hidden';
  const shownLists = () => [...document.querySelectorAll('[role="listbox"]')].filter(listShown);

  // Open it, click one option, and check the button now shows it. The list is the one the button
  // names, else one that appeared on opening.
  const fill = async (el, { names, choose }) => {
    const before = new Set(shownLists());
    el.click();
    const list = await F.waitFor(() => shownLists()
      .find((l) => l.id && el.getAttribute('aria-controls') === l.id)
      || shownLists().find((l) => !before.has(l)));
    if (!list) return F.why.listShut;
    const rows = await F.waitFor(() => {
      const found = [...list.querySelectorAll('[role="option"]')];
      return found.length ? found : null;
    }) || [];
    // A long list may hold only the rows on screen: then only the exact text is safe.
    const partial = rows.some((o) => Number(o.getAttribute('aria-setsize')) > rows.length);
    const options = rows.filter((o) => o.getAttribute('aria-disabled') !== 'true'
      && !AUTOFILL_BUTTON_EMPTY_WORDS.test(F.clean(o.textContent)));
    let option = null;
    if (partial) {
      option = options.find((o) => (names || []).includes(F.norm(o.textContent))) || null;
    } else option = await F.pickOption(options, names, choose);
    const wanted = option && F.clean(option.textContent);
    option?.click();
    const done = option && await F.waitFor(() => read(el) === wanted);
    await closeOpened(el, before);
    return done ? '' : (option ? F.why.notKept : F.noOptionLike(names));
  };

  // Lists this fill opened that are still showing. The page may have swapped the list for a new
  // element after the choice, so every list not open before is checked, not only the first one.
  const leftOpen = (before) => shownLists().filter((l) => !before.has(l));

  // Close the way a person would, one step at a time, stopping as soon as nothing is left open:
  // Escape in the list, Escape on the button, a click on empty page, then the button itself.
  const closeOpened = async (el, before) => {
    const steps = [
      () => F.press(leftOpen(before)[0].contains(document.activeElement) ? document.activeElement
        : leftOpen(before)[0], 'Escape', 27),
      () => F.press(el, 'Escape', 27),
      () => F.clickAway(),
      () => el.click(),
    ];
    for (const step of steps) {
      if (!leftOpen(before).length) return;
      step();
      await F.sleep(AUTOFILL_OPTION_POLL_MS);
    }
  };

  F.widgets.push({
    name: 'button-list',
    list: true,
    anyType: true,
    selector: 'button[aria-haspopup="listbox"]',
    matches: isButtonList,
    // The button's own aria text also holds the choice, so its question is only taken from a label.
    label: (el) => F.shownText(el.closest('fieldset')?.querySelector('legend'))
      || F.shownText(el.closest('[data-automation-id^="formField"]')?.querySelector('legend, label')),
    // the empty text box a button dropdown keeps beside it is not a second question
    companion: (el) => el.tagName === 'INPUT' && !!el.closest('[data-automation-id^="formField"]')
      ?.querySelector('button[aria-haspopup="listbox"]'),
    read,
    fill,
  });
})(window.JcoFill);
