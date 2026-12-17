// A search box that keeps picked items beside it (Workday: School, Field of Study, "How did you
// hear about us?"). Typed text is only a search: the answer is the item picked from the results.
((F) => {
  const BOX = '[data-automation-id="multiSelectContainer"]';
  const PICKED = '[data-automation-id="selectedItem"]';
  const OPTION = '[data-automation-id="promptOption"]';

  const isSearchSelect = (el) => el.getAttribute('data-uxi-widget-type') === 'selectinput';
  const pills = (el) => [...(el.closest(BOX)?.querySelectorAll(PICKED) || [])];
  const read = (el) => pills(el).map((pill) => F.clean(pill.textContent)).join('; ');
  const results = () => [...document.querySelectorAll(OPTION)]
    .filter((o) => !o.closest(`${PICKED}, [data-automation-id="selectedItemList"]`) && F.visible(o));

  // The page picks a search's single result on its own: take it back when it is not the answer.
  const unpick = async (el) => {
    pills(el).forEach((pill) => F.press(pill, 'Delete', 46));
    await F.waitFor(() => !pills(el).length);
  };

  const query = (el, text) => {
    el.focus();
    el.click();
    F.setText(el, text);
    F.press(el, 'Enter', 13);
  };

  const close = (el) => {
    F.setText(el, '');
    F.press(el, 'Escape', 27);
    el.blur();
  };

  // choose: asked when no result has the wanted text. Without it only the exact text is taken.
  const search = async (el, name, choose) => {
    query(el, name);
    const exact = () => results().find((o) => F.norm(o.textContent) === name);
    const found = await F.waitFor(() => read(el) || exact());
    if (typeof found === 'string') return { picked: found, byPage: true };
    const option = found || (choose && results().length ? await F.pickOption(results(), [name], choose) : null);
    option?.click();
    return { picked: option ? await F.waitFor(() => read(el)) : '', byPage: false };
  };

  const fill = async (el, { names, choose }) => {
    if (!names || read(el)) return F.noOptionLike(names);
    let problem = F.noOptionLike(names);
    for (const name of names) {
      const { picked, byPage } = await search(el, name, choose);
      if (!picked) continue;
      // our own click is already judged; the page's pick must be the answer, not a look-alike
      if (!byPage || names.includes(F.norm(picked))) {
        problem = '';
        break;
      }
      await unpick(el);
      if (read(el)) {
        problem = F.why.pickedOther(read(el));
        break;
      }
    }
    close(el);
    return problem;
  };

  // The list does not have your school: its "Other" or "Not listed" choice. Only when the search
  // has answered and nothing found holds the school's name; a search still loading is left alone.
  const pickNotListed = async (el, names) => {
    if (read(el)) return false;
    const saidNone = () => (document.body.innerText.match(new RegExp(AUTOFILL_NO_RESULT_WORDS, 'gi')) || []).length;
    const before = saidNone();
    query(el, names[0]);
    await F.sleep(AUTOFILL_OPTION_WAIT_MS);
    // a single result is already picked by the page
    const shown = read(el) ? [read(el)] : results().map((o) => o.textContent);
    const answered = shown.length || saidNone() > before;
    const listed = F.holdsName(shown, names);
    if (read(el)) await unpick(el);
    // the page may have picked it already
    const notListed = () => AUTOFILL_NOT_LISTED_WORDS.test(read(el)) || F.onlyNotListed(results());
    let done = false;
    for (const word of answered && !listed && !read(el) ? AUTOFILL_NOT_LISTED_NAMES : []) {
      query(el, word);
      const found = await F.waitFor(notListed);
      if (found && found !== true) found.click();
      done = !!found && !!await F.waitFor(() => AUTOFILL_NOT_LISTED_WORDS.test(read(el)));
      if (read(el) && !done) await unpick(el);
      if (done || read(el)) break;
    }
    close(el);
    return done;
  };

  F.widgets.push({
    name: 'search-select',
    list: true,
    selector: 'input[data-uxi-widget-type="selectinput"]',
    matches: isSearchSelect,
    read,
    fill,
    pickNotListed,
  });
})(window.JcoFill);
