// Oracle Cloud's work and school entries: each one is made in a pop-up, or a form opened
// inside the page, that opens when the section's "Add" is pressed and closes when its own "Save" is. They are filled from your saved jobs
// and schools (autofill/history.js), the same as on other sites; this file only says where Oracle
// keeps the parts: the pop-up's boxes, the section's "Add", the pop-up's "Save", and what the page
// already lists. F.oracleHistory = { skips, fillMore }
((F) => {
  const BOXES = 'input, textarea';
  const CLICKABLE = 'button, [role="button"]';

  const textOf = (el) => F.clean(el.innerText || el.value || el.getAttribute('aria-label'));

  const isSave = (b) => AUTOFILL_DIALOG_SAVE.test(textOf(b));
  const saveIn = (d) => [...d.querySelectorAll(CLICKABLE)].find((b) => isSave(b) && F.visible(b));

  // The open entry form: found by what appeared when "Add" was pressed (autofill/entry-form.js),
  // whether the page made a pop-up or a form inside itself. It is kept while it is on the page.
  let before = null;   // the page's boxes just before "Add" was pressed
  let opened = null;   // the form that appeared
  const dialog = () => {
    // Still open only while a box that came with it is still showing: a form drawn inside the page
    // keeps its "Add" button after it saves, so that button alone does not say it is open.
    if (opened?.isConnected && F.visible(opened) && saveIn(opened) && before && F.entryForm.hasNewBox(opened, before)) return opened;
    const found = before ? F.entryForm.since(before, isSave) : null;
    if (found) { opened = found; return found; }
    // Nothing yet is not "closed": the page draws the form a moment after "Add" is pressed, and the
    // snapshot must wait for it. Only a form that was open and is gone ends the wait.
    if (opened) { opened = null; before = null; }
    return null;
  };

  const skips = (el) => Boolean(dialog()?.contains(el));

  // A date box is asked as "Start Date" + month/year. The label says "Start Date Month", or only
  // "Month" and the box's own name (startDate, endDate) says which date.
  const boxOf = (el) => {
    const label = F.labelOf(el);
    const [, base, part] = AUTOFILL_DATE_PART.exec(label) || [];
    if (!part) return { el, label, part: '' };
    const named = Object.keys(AUTOFILL_DATE_NAMES).find((key) => AUTOFILL_DATE_NAMES[key].test(`${el.name} ${el.id}`));
    return { el, label: base || { start: 'Start Date', end: 'End Date' }[named] || label, part: part.toLowerCase() };
  };

  // The open pop-up is the one block there is.
  const blocks = () => {
    const open = dialog();
    if (!open) return [];
    const boxes = [...open.querySelectorAll(BOXES)].filter((el) => el.type === 'checkbox' || F.visible(el))
      .filter((el) => el.type !== 'hidden' && F.labelOf(el));
    return boxes.length ? [boxes.map(boxOf)] : [];
  };

  // The section's "Add" is found by the words on it; never while a pop-up is open on top of it.
  const addFor = (kind) => (dialog() ? null : [...document.querySelectorAll(CLICKABLE)]
    .find((b) => AUTOFILL_ADD_WORDS.test(textOf(b)) && AUTOFILL_ORACLE_SECTIONS[kind].test(textOf(b))
      && F.visible(b) && !b.closest(F.OUR_PANELS)));

  // Press the pop-up's Save and wait for it to close. A pop-up that stays open was refused.
  const finishBlock = async () => {
    const open = dialog();
    const save = open && saveIn(open);
    if (!save) return F.why.saveRefused;
    save.click();
    return await F.waitFor(() => !dialog()) ? '' : F.why.saveRefused;
  };

  // What the page already lists (the saved tiles, e.g. from an imported resume), read before any
  // pop-up opens. 'listed': every key detail is there; 'similar': only the first (school, employer).
  const listed = (kind, entry) => {
    if (dialog()) return '';
    const page = F.norm(document.body.innerText);
    const [first, ...others] = AUTOFILL_HISTORY[kind].key;
    if (!entry[first] || !page.includes(F.norm(entry[first]))) return '';
    return others.every((column) => !entry[column] || page.includes(F.norm(entry[column]))) ? 'listed' : 'similar';
  };

  F.oracleHistory = {
    skips,
    fillMore: () => F.fillHistory(blocks, addFor, {
      listed,
      finishBlock,
      beforeAdd: () => { before = F.entryForm.snapshot(); opened = null; },
    }),
  };
})(window.JcoFill);
