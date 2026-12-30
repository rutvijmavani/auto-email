// Autofill field probe (read-only). Paste into the DevTools console on a job application page.
// Lists every form control with the label found for it, to judge how far a general
// extraction gets (docs/autofill-design.md, section 5 step 1).
// It never fills, clicks, submits or sends anything, and it never reads what you typed or picked.
(() => {
  const SELECTOR = [
    'input', 'select', 'textarea', '[contenteditable]:not([contenteditable="false"])',
    '[role="combobox"]', '[role="listbox"]', '[role="textbox"]', '[role="spinbutton"]',
    '[role="radio"]', '[role="checkbox"]', '[role="switch"]', '[role="slider"]', 'button[aria-haspopup]', '[role="button"][aria-haspopup]',
  ].join(',');
  const SKIP_TYPES = new Set(['hidden', 'submit', 'button', 'reset', 'image', 'password']);
  // ARIA roles of form controls: on anything but a native <input> the role says what the control is, even
  // when the element also carries a plain type (<button type="button" role="checkbox">).
  const CONTROL_ROLES = new Set(['combobox', 'listbox', 'textbox', 'spinbutton', 'radio', 'checkbox', 'switch', 'slider']);

  const GROUP_SELECTOR = 'fieldset,[role="group"],[role="radiogroup"],[data-automation-id^="formField"]';
  const BUTTON_INPUT_TYPES = new Set(['button', 'submit', 'reset', 'image']);
  const CHOICE_ROLES = new Set(['checkbox', 'radio', 'switch']);
  // Native <input> types that are plain text entry: an ARIA role on one of them (role="combobox") says what it is.
  const TEXT_INPUT_TYPES = new Set(['', 'text', 'search', 'tel', 'url', 'email', 'number']);

  const clean = (s) => (s || '').replace(/\s+/g, ' ').trim().slice(0, 200);

  // Text of an element without the controls inside it (their text can be the chosen answer).
  const textOf = (el) => {
    if (!el) return '';
    const copy = el.cloneNode(true);
    // Also custom dropdowns: their selected answer is shown in a button/textbox/popup trigger.
    copy.querySelectorAll('input,select,textarea,button,[contenteditable],[role="listbox"],[role="combobox"],'
      + '[role="button"],[role="textbox"],[aria-haspopup]')
      .forEach((n) => n.remove());
    return clean(copy.textContent);
  };

  const byIds = (root, ids) => clean((ids || '').split(/\s+/)
    .map((id) => textOf(id && root.getElementById && root.getElementById(id))).join(' '));

  const labelFor = (el, root) => {
    const tries = [
      ['label', el.labels ? clean([...el.labels].map(textOf).join(' ')) : ''],
      ['aria-labelledby', byIds(root, el.getAttribute('aria-labelledby'))],
      // A dropdown button's aria-label can carry the chosen value, so it is not a label; a button that is a
      // checkbox or radio has a fixed one.
      ['aria-label', el.tagName === 'BUTTON' && !['radio', 'checkbox', 'switch'].includes(el.getAttribute('role'))
        ? '' : clean(el.getAttribute('aria-label'))],
      // Fixed text inside a custom radio/checkbox is its own label (before legend/wrapper, which name the
      // whole group); never for editable controls, whose text is the answer.
      ['content', ['radio', 'checkbox', 'switch'].includes(el.getAttribute('role')) && el.tagName !== 'INPUT' ? textOf(el) : ''],
      ['legend', textOf(el.closest('fieldset') && el.closest('fieldset').querySelector('legend'))],
      ['wrapper', textOf(el.closest('[data-automation-id^="formField"]')?.querySelector('label,legend'))],
      ['placeholder', clean(el.getAttribute('placeholder'))],
    ];
    const hit = tries.find(([, text]) => text);
    return hit ? { label: hit[1], from: hit[0] } : { label: '', from: 'none' };
  };

  // Opacity does not inherit in the computed style, but a fully transparent ancestor hides the control too.
  const fadedOut = (el) => {
    for (let node = el; node && node.nodeType === 1; node = node.parentElement) {
      if (Number(getComputedStyle(node).opacity) === 0) return true;
    }
    return false;
  };

  const visibility = (el) => {
    const style = getComputedStyle(el);
    const box = el.getBoundingClientRect();
    if (style.display === 'none' || style.visibility === 'hidden' || el.closest('[aria-hidden="true"]')) return 'hidden';
    if (fadedOut(el) || box.width < 2 || box.height < 2) return 'invisible';
    return 'visible';
  };

  // A native radio group is the radios of one name in one form (or none) within one tree; it is required
  // when any member is, and every member then reports it.
  const radioGroupRequired = (el) => Boolean(el.name) && [...el.getRootNode().querySelectorAll('input[type="radio"]')]
    .some((m) => m.name === el.name && m.form === el.form && m.required);

  const fields = [];
  const blockedFrames = [];

  const scan = (root, where) => {
    root.querySelectorAll(SELECTOR).forEach((el) => {
      // Our own extension's capture panel is not part of the application form.
      if (el.closest('#job-capture-overlay, #job-capture-toggle')) return;
      // An input with no type attribute is a text input; its resolved type says so (el.type).
      const role = (el.getAttribute('role') || '').toLowerCase();
      // An <input type="button" role="checkbox"> is a custom choice, not a plain button.
      const buttonLike = el.tagName === 'INPUT' && BUTTON_INPUT_TYPES.has((el.getAttribute('type') || '').toLowerCase());
      const roleNamesIt = el.tagName !== 'INPUT' || (buttonLike && CHOICE_ROLES.has(role))
        || TEXT_INPUT_TYPES.has((el.getAttribute('type') || '').toLowerCase());
      const type = (roleNamesIt && CONTROL_ROLES.has(role) ? role
        : el.getAttribute('type') || role || (el.tagName === 'INPUT' ? el.type : el.tagName)).toLowerCase();
      if (SKIP_TYPES.has(type) && !el.getAttribute('aria-haspopup')) return;
      const { label, from } = labelFor(el, el.getRootNode());
      const isChoice = type === 'radio' || type === 'checkbox';
      // A group's own name first (aria-label / aria-labelledby), then the native legend / label.
      const nameOf = (box) => clean(box.getAttribute('aria-label')) || byIds(el.getRootNode(), box.getAttribute('aria-labelledby'))
        || textOf(box.querySelector('legend,label'));
      // The nearest wrapper whose name is not just the option's own label (an option wrapper holding only
      // that label names nothing): keep climbing to the outer group, e.g. the fieldset with the question.
      let group = '';
      if (isChoice) {
        for (let box = el.closest(GROUP_SELECTOR); box; box = box.parentElement && box.parentElement.closest(GROUP_SELECTOR)) {
          const name = nameOf(box);
          if (name && name !== label) { group = name; break; }
        }
      }
      fields.push({
        where,
        type,
        label,
        label_from: from,
        group,
        required: el.required || el.getAttribute('aria-required') === 'true'
          || (type === 'radio' && (el.closest('[role="radiogroup"]')?.getAttribute('aria-required') === 'true'
            || radioGroupRequired(el))),
        visibility: visibility(el),
        automation_id: el.getAttribute('data-automation-id')
          || el.closest('[data-automation-id]')?.getAttribute('data-automation-id') || '',
        autocomplete: el.getAttribute('autocomplete') || '',
        name: el.getAttribute('name') || '',
        // Native selects list their options; custom dropdowns only show them once opened.
        options: el.tagName === 'SELECT' ? [...el.options].map((o) => clean(o.label)).slice(0, 50) : [],
      });
    });
    root.querySelectorAll('*').forEach((el) => {
      if (el.shadowRoot) scan(el.shadowRoot, `${where} > shadow`);
      if (el.tagName !== 'IFRAME') return;
      try {
        if (el.contentDocument) scan(el.contentDocument, `${where} > iframe`);
        else blockedFrames.push(el.src.split('?')[0]);
      } catch (e) {
        blockedFrames.push(el.src.split('?')[0]);
      }
    });
  };

  scan(document, 'page');

  const shown = fields.filter((f) => f.visibility === 'visible');
  const report = {
    host: location.host,
    step: clean(document.querySelector('h2, h1')?.textContent),
    totals: {
      fields: fields.length,
      visible: shown.length,
      visible_without_label: shown.filter((f) => !f.label && !f.group).length,
    },
    blocked_frames: blockedFrames,
    fields,
  };

  console.table(fields.map(({ type, label, group, required, visibility: v, automation_id }) =>
    ({ type, label, group, required, visibility: v, automation_id })));
  console.log(report.totals, 'blocked frames:', blockedFrames);
  if (typeof copy === 'function') {
    copy(JSON.stringify(report, null, 2));
    console.log('Report copied to the clipboard. Read it before sharing.');
  }
  return report.totals;
})();
