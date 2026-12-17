// The field scan's one action on a page: open a dropdown, read its choices, close it. It never
// picks one.
((S, F) => {
  // The form can sit in a frame of the same site: look in the opener's own document.
  const openLists = (doc = document) => [...doc.querySelectorAll('[role="listbox"]')]
    .filter((el) => !el.closest(S.SKIP_AREAS) && S.isSeen(el));

  const idRefs = (el) => `${el.getAttribute('aria-controls') || ''} ${el.getAttribute('aria-owns') || ''}`
    .split(/\s+/).filter(Boolean);

  // The list belonging to this dropdown. A text box must name its list: search results can
  // arrive late and would otherwise be taken for the next field's choices. A button that names
  // none gets a newly shown list that no other control claims.
  const listFor = (opener, before) => {
    const ids = idRefs(opener);
    const doc = opener.ownerDocument;
    const own = openLists(doc).find((l) => ids.includes(l.id));
    if (own || opener.tagName === 'INPUT') return own;
    const claimed = (l) => l.id && [...doc.querySelectorAll('[aria-controls],[aria-owns]')]
      .some((el) => el !== opener && idRefs(el).includes(l.id));
    return openLists(doc).find((l) => !before.has(l) && !claimed(l));
  };

  // Close without picking: Escape, then the dropdown's own button, then a click outside.
  // Options are never clicked.
  const closeList = async (list, opener) => {
    const closed = () => !list.isConnected || !S.isSeen(list);
    const escape = { key: 'Escape', code: 'Escape', keyCode: 27, which: 27, bubbles: true };
    const doc = opener.ownerDocument;
    const outside = () => ['mousedown', 'mouseup', 'click'].forEach((type) => doc.body
      .dispatchEvent(new MouseEvent(type, { bubbles: true })));
    // A combobox listens on its text box, not on the list. Escape is only sent while the list
    // is open: on a closed one some widgets clear the chosen answer.
    const attempts = opener.tagName === 'INPUT' ? [
      () => F.press(opener, 'Escape', 27),
      () => opener.blur(),
      outside,
    ] : [
      () => (list.contains(doc.activeElement) ? doc.activeElement : list)
        .dispatchEvent(new KeyboardEvent('keydown', escape)),
      () => opener.isConnected && opener.click(),
      outside,
    ];
    for (const attempt of attempts) {
      if (closed()) return true;
      attempt();
      for (let i = 0; i < 4 && !closed(); i += 1) await F.sleep(AUTOFILL_OPTION_POLL_MS);
    }
    return closed();
  };

  // A button inside a form submits it unless its type is "button": never click those.
  // A combobox text box is opened with a key press, which cannot submit anything.
  // A dropdown drawn from plain page parts (iCIMS) is opened with a click. A link that goes
  // somewhere, and anything that could submit a form, is not one of these.
  const clickable = (el) => !['INPUT', 'SELECT', 'TEXTAREA', 'BUTTON'].includes(el.tagName) && !el.closest('button')
    && (el.tagName !== 'A' || /^(#|javascript:|$)/i.test(el.getAttribute('href') || ''));

  // The dropdowns of a scan whose choices are still unknown and can be opened safely.
  const unread = (found) => found.report.fields.filter((field, i) => !field.options.length
    && ((field.type === 'combobox' && (found.elements[i].tagName === 'INPUT'
        || (field.visibility === 'visible' && clickable(found.elements[i]))))
      || (field.type === 'dropdown'
        && (found.elements[i].type === 'button' || !found.elements[i].form))));

  // Arrow Down opens a combobox without picking; Enter and Tab would pick, so are never sent.
  const openList = (opener) => {
    if (opener.tagName !== 'INPUT') {
      // some open on the button going down, not on the click
      if (clickable(opener)) {
        ['mousedown', 'mouseup'].forEach((type) => opener.dispatchEvent(new MouseEvent(type, { bubbles: true })));
      }
      opener.click();
      return;
    }
    opener.focus({ preventScroll: true });
    F.press(opener, 'ArrowDown', 40);
  };

  const readOne = async (key, step) => {
    // Look the button up again each time: the page may redraw it after the previous list closes.
    const found = S.extractFields();
    const index = found.report.fields.findIndex((f) => f.key === key);
    if (index < 0 || found.report.step !== step) return { note: 'field no longer on the page' };
    const opener = found.elements[index];
    const doc = opener.ownerDocument;
    const field = found.report.fields[index];
    const shape = S.shapeOf(step, opener, field.type);
    const custom = clickable(opener);
    // One plain-parts dropdown of a kind that shows no list is enough: the rest are the same.
    if (custom && shape?.noList) return { note: 'no list appeared' };
    const before = new Set(openLists(doc));
    const seenBefore = custom ? new Set([...doc.body.querySelectorAll('*')].filter(S.isSeen)) : null;
    const held = field.value;
    openList(opener);
    const list = await F.waitFor(() => listFor(opener, before));
    // What opening it brought on screen: how this dropdown's list is built.
    const appeared = custom ? [...doc.body.querySelectorAll('*')].filter((el) => !seenBefore.has(el)
      && S.isSeen(el) && !el.closest(`#${S.PANEL_ID}`))
      .filter((el, i, all) => !all.includes(el.parentElement)) : [];
    if (shape && !shape.open) {
      const answers = S.answersOf(found.report.fields);
      shape.open = S.codeOf(opener, answers, AUTOFILL_SHAPE_LEVELS);
      shape.appeared = (appeared.length ? appeared : [list].filter(Boolean)).slice(0, 3)
        .map((el) => S.codeOf(el, answers, 0));
    }
    if (!list && custom) {
      if (shape) shape.noList = true;
      const closed = !appeared.length || await closeList(appeared[0], opener);
      return { note: 'no list appeared', stuck: !closed };
    }
    if (!list) {
      // A search box may still be waiting for results: leave it so they do not open later.
      if (opener.tagName === 'INPUT') {
        if (opener.getAttribute('aria-expanded') === 'true') F.press(opener, 'Escape', 27);
        opener.blur();
      }
      return { note: 'no list appeared' };
    }
    const options = await F.waitFor(() => {
      const texts = [...list.querySelectorAll('[role="option"]')].map((o) => S.short(S.clean(o.textContent)));
      return texts.length ? texts : null;
    });
    const closed = await closeList(list, opener);
    const now = S.extractFields().report.fields.find((f) => f.key === key);
    return {
      options,
      note: options ? '' : 'list had no choices',
      stuck: !closed,
      altered: Boolean(now) && now.value !== held,
    };
  };

  Object.assign(S, { openLists, unread, readOne });
})(window.JcoScan = window.JcoScan || {}, window.JcoFill);
