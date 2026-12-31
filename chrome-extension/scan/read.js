// The field scan, reading: which boxes a page has, what each asks and what it holds.
// Files in scan/ share window.JcoScan; field_scan.js is the one that runs.
((S, F) => {
  S.PANEL_ID = 'jco-scan-panel';
  S.SKIP_AREAS = `#${S.PANEL_ID}, #${F.PANEL_ID}, #job-capture-overlay, #job-capture-toggle, header, nav, `
    + '[role="banner"], [role="navigation"], [data-automation-id="selectedItemList"], '
    + '[data-automation-id="utilityMenuButton"], [data-automation-id="hammyMenuIcon"]';
  const SELECTOR = [
    'input', 'select', 'textarea', '[contenteditable="true"]', '[role="combobox"]',
    '[role="textbox"]', '[role="spinbutton"]', '[role="radio"]', '[role="checkbox"]',
    'button[aria-haspopup="listbox"]',
  ].join(',');
  const SKIP_TYPES = new Set(['hidden', 'submit', 'reset', 'image', 'password']);
  const WRAPPER = '[data-automation-id^="formField"]';
  // Controls that sites commonly hide behind a styled stand-in.
  const PROXIED = new Set(['checkbox', 'radio', 'file', 'spinbutton', 'combobox']);
  // The chosen answer of a custom combobox is shown beside its text box, not inside it.
  const PICKED = '[class*="single-value"], [class*="singleValue"], [class*="multi-value__label"]';
  const UPLOAD_GROUP = '[role="group"][aria-labelledby]';

  S.choices = new Map();   // step|field key -> options read from an opened dropdown
  S.notes = new Map();     // step|field key -> why its choices could not be read
  const uploads = new Map();   // upload title id -> the file field last seen under that title
  const baseline = new Map();  // step|field key -> value before the user touched the page
  let stepStartedAt = Date.now();
  let baselineStep = null;
  let lastEdit = 0;            // last click or key press by the user (scrolling does not count)
  S.noteEdit = () => { lastEdit = Date.now(); };

  // Not shortened here: the "required" star often sits at the very end of a long question.
  const clean = (s) => (s || '').replace(/\s+/g, ' ').trim();
  const short = (s) => s.slice(0, AUTOFILL_MAX_TEXT);

  // Text of an element without the controls inside it (their text can be the chosen answer).
  const textOf = (el) => {
    if (!el) return '';
    const copy = el.cloneNode(true);
    copy.querySelectorAll('input,select,textarea,button,[contenteditable],[role="listbox"],[role="combobox"]')
      .forEach((n) => n.remove());
    return clean(copy.textContent);
  };

  const byIds = (root, ids) => clean((ids || '').split(/\s+/)
    .map((id) => textOf(id && root.getElementById && root.getElementById(id))).join(' '));

  const wrapperLabel = (el) => textOf(el.closest(WRAPPER)?.querySelector('legend,label'));

  // Last resort: the nearest ancestor that holds only this control and some text.
  const nearbyText = (el) => {
    for (let node = el.parentElement, depth = 0; node && depth < 3; node = node.parentElement, depth += 1) {
      if (node.querySelectorAll('input,select,textarea').length > 1) break;
      const text = textOf(node);
      if (text) return text;
    }
    return '';
  };

  const labelFor = (el) => {
    const root = el.getRootNode();
    return textOf(el.labels && el.labels[0])
      || byIds(root, el.getAttribute('aria-labelledby'))
      || (el.tagName === 'BUTTON' ? '' : clean(el.getAttribute('aria-label')))
      || textOf(el.closest('fieldset')?.querySelector('legend'))
      || wrapperLabel(el)
      || clean(el.getAttribute('placeholder'))
      || (el.tagName === 'BUTTON' ? '' : nearbyText(el));
  };

  // Repeated blocks are titled "Work Experience 2", "Education 1": read the section and number.
  const blockOf = (el) => {
    const root = el.getRootNode();
    for (let node = el.parentElement; node && node !== document.body; node = node.parentElement) {
      const titles = [
        byIds(root, node.getAttribute('aria-labelledby')),
        ...[...node.querySelectorAll(':scope > h2, :scope > h3, :scope > h4, :scope > h5, :scope > legend')]
          .map(textOf),
      ];
      for (const title of titles) {
        const match = title.match(/^(.*[^\d\s])\s+(\d{1,2})$/);
        if (match) return { section: match[1], number: Number(match[2]) };
      }
    }
    return null;
  };

  // An upload box's own text is "Drop file here": use the nearest title above it instead.
  const DROP_TEXT = /drop files? here|select files?/i;
  const uploadTitle = (el) => {
    for (let node = el.parentElement; node && node !== document.body; node = node.parentElement) {
      const title = [...node.querySelectorAll('h2, h3, h4, h5, legend, label')]
        .map(textOf).find((text) => text && !DROP_TEXT.test(text));
      if (title) return title;
    }
    return '';
  };

  const isSeen = (el) => {
    if (!el) return false;
    const style = getComputedStyle(el);
    const box = el.getBoundingClientRect();
    return style.display !== 'none' && style.visibility !== 'hidden' && Number(style.opacity) !== 0
      && box.width >= 2 && box.height >= 2 && box.right + window.scrollX > 0
      && box.bottom + window.scrollY > 0 && !el.closest('[aria-hidden="true"]');
  };

  // 'visible', 'proxy' (hidden control behind a visible label or wrapper) or '' (skip: possible trap).
  const visibilityOf = (el, type) => {
    if (isSeen(el)) return 'visible';
    if (!PROXIED.has(type)) return '';
    const stand = [el.labels && el.labels[0], el.closest(WRAPPER), el.closest('label'), el.parentElement];
    // A filled combobox makes its text box invisible: judge it by the box around it.
    if (type === 'combobox') stand.push(el.parentElement?.parentElement);
    return stand.some(isSeen) ? 'proxy' : '';
  };

  const PLACEHOLDER = /^(select one|mm|dd|yyyy)?$/i;

  const checked = (el) => el.checked === true || el.getAttribute('aria-checked') === 'true';

  // What the field holds right now; '' means not filled.
  const valueOf = (el, type, label) => {
    const text = (node) => clean(node?.textContent);
    const all = (root, selector) => [...(root?.querySelectorAll(selector) || [])].map(text).filter(Boolean);
    let value;
    if (type === 'radio' || type === 'checkbox') {
      value = checked(el) ? label || 'checked' : '';
    } else if (type === 'dropdown') {
      value = text(el);
    } else if (el.tagName === 'SELECT') {
      // an option with no value attribute has its text as its value: the extension's own placeholder words decide
      value = [...el.selectedOptions].filter((o) => o.value && !AUTOFILL_PLACEHOLDER_WORDS.test(text(o))).map(text).join('; ');
    } else if (type === 'search-select') {
      // The picked items sit beside the search box; the box itself only holds the search text.
      const box = el.closest(WRAPPER)
        || el.closest('[data-automation-id="multiselectInputContainer"]')?.parentElement;
      let picked = all(box, '[data-automation-id="selectedItem"]');
      if (!picked.length) picked = all(box, '[data-automation-id="selectedItemList"] li');
      value = picked.join('; ');
    } else if (type === 'combobox') {
      value = all(el.parentElement?.parentElement, PICKED).join('; ');
      // In a styled select, typed text is only a search, not an answer.
      if (!value && !el.closest('[class*="__control"]')) value = el.value;
    } else if (type === 'file') {
      value = [...(el.files || [])].map((f) => f.name).join('; ');
      // Sites often empty the file box after uploading and list the file name nearby.
      for (let node = el.parentElement, depth = 0; !value && node && depth < 5; node = node.parentElement, depth += 1) {
        value = all(node, '[data-automation-id="file-upload-item-name"]').join('; ');
      }
    } else if (type === 'spinbutton') {
      value = el.value || el.getAttribute('aria-valuetext') || el.getAttribute('aria-valuenow') || '';
    } else {
      value = el.value ?? el.textContent;
    }
    value = clean(String(value || ''));
    return PLACEHOLDER.test(value) ? '' : value;
  };

  const extractFields = () => {
    const fields = [];
    const elements = [];
    const adders = [];
    const seenKeys = new Map();
    const blockedFrames = [];
    let skipped = 0;
    const heading = document.querySelector('[data-automation-id="progressBarActiveStep"]')
      || document.querySelector('main h2, h2, h1');
    const step = short(clean(heading?.textContent));

    const scan = (root) => {
      adders.push(...[...root.querySelectorAll(AUTOFILL_ADD_CONTROLS)].filter((el) => !el.closest(S.SKIP_AREAS)
        && isSeen(el) && AUTOFILL_ADD_WORDS.test(clean(el.textContent || el.value))));
      root.querySelectorAll(SELECTOR).forEach((el) => {
        if (el.closest(S.SKIP_AREAS)) return;
        // Rows of an open choice list are that list's choices, not questions of their own.
        if (el.closest('[role="listbox"], [role="option"], [data-automation-id="radioBtn"]')) return;
        const isDropdown = el.getAttribute('aria-haspopup') === 'listbox' && el.tagName === 'BUTTON';
        let type = (el.getAttribute('type') || el.getAttribute('role') || el.tagName).toLowerCase();
        if (isDropdown) type = 'dropdown';
        else if (SKIP_TYPES.has(type) || type === 'button') return;
        // A custom dropdown keeps a hidden text box beside its button: one field, not two.
        const wrapper = el.closest(WRAPPER);
        if (!isDropdown && el.tagName === 'INPUT' && wrapper?.querySelector('button[aria-haspopup="listbox"]')) return;
        if (el.closest('[data-automation-id="multiselectInputContainer"]')) type = 'search-select';
        else if (el.tagName === 'INPUT' && el.getAttribute('role') === 'combobox') type = 'combobox';

        const visibility = visibilityOf(el, type);
        if (!visibility) { skipped += 1; return; }

        let label = labelFor(el);
        let group = '';
        // An upload's own label is its button ("Attach"): the question is the group's title.
        const upload = type === 'file' ? el.closest(UPLOAD_GROUP) : null;
        const titleId = upload?.getAttribute('aria-labelledby') || '';
        const title = upload ? byIds(el.getRootNode(), titleId) : '';
        if (title) label = title;
        else if (type === 'file' && (!label || DROP_TEXT.test(label))) label = uploadTitle(el) || label;
        if (type === 'radio' || type === 'checkbox' || type === 'spinbutton') {
          // Date parts and choices need the question above them ("From", "To").
          group = textOf(el.closest('fieldset,[role="radiogroup"]')?.querySelector('legend'))
            || wrapperLabel(el);
          if (group === label) group = '';
        }
        const required = el.required || el.getAttribute('aria-required') === 'true'
          || upload?.getAttribute('aria-required') === 'true'
          || label.includes('*') || group.includes('*');
        label = short(clean(label.replace(/\*/g, '')));
        group = short(clean(group.replace(/\*/g, '')));

        // "Job Title" repeats per work entry: number the occurrences.
        const block = blockOf(el);
        const section = block ? short(block.section) : '';
        const base = `${type}|${section}|${group}|${label}`;
        // A titled block gives the number, so a field one block lacks does not shift the others.
        const count = (seenKeys.get(`${base}|${block?.number}`) || 0) + 1;
        seenKeys.set(`${base}|${block?.number}`, count);
        const entry = block ? block.number : count;
        const key = `${base}|${entry}|${count}`;

        const options = el.tagName === 'SELECT'
          ? [...el.options].map((o) => short(clean(o.textContent))).slice(0, AUTOFILL_MAX_OPTIONS)
          : S.choices.get(`${step}|${key}`) || [];
        // never read, even though these are ordinary text boxes: the same list the fill step skips
        const secret = AUTOFILL_SECRET_WORDS.test(
          `${label} ${group} ${el.getAttribute('name') || ''} ${el.getAttribute('autocomplete') || ''}`);
        const raw = valueOf(el, type, label);
        fields.push({
          key, type, label, group, section, entry, required, visibility,
          filled: Boolean(raw),
          value: secret ? (raw && '(not read)') : short(raw),
          changed: false,
          automation_id: el.closest('[data-automation-id]')?.getAttribute('data-automation-id') || '',
          autocomplete: el.getAttribute('autocomplete') || '',
          name: el.getAttribute('name') || '',
          options,
          choices_note: S.notes.get(`${step}|${key}`) || '',
        });
        elements.push(el);
        if (title) uploads.set(titleId, fields[fields.length - 1]);
      });
      root.querySelectorAll('*').forEach((el) => {
        if (el.id === S.PANEL_ID) return;
        if (el.shadowRoot) scan(el.shadowRoot);
        if (el.tagName !== 'IFRAME') return;
        let inner = null;
        try { inner = el.contentDocument; } catch (e) { /* other origin */ }
        if (inner) scan(inner);
        else if (el.src) blockedFrames.push(el.src.split('?')[0]);
      });
    };
    scan(document);

    // After a file is attached some sites remove the file box and only show the file name.
    uploads.forEach((seen, titleId) => {
      const heading = document.getElementById(titleId);
      const group = heading?.closest(UPLOAD_GROUP);
      if (!group || group.querySelector('input:not([type="hidden"]), textarea')) return;
      const rest = group.cloneNode(true);
      [...rest.querySelectorAll('[id]')].find((n) => n.id === titleId)?.remove();
      const value = textOf(rest);
      fields.push({ ...seen, filled: Boolean(value), value: short(value) });
      elements.push(group);
    });

    // One ticked choice answers the whole question.
    const question = (f) => `${f.section}|${f.group || f.automation_id}|${f.name}`;
    const answered = new Set(fields.filter((f) => f.type === 'radio' && f.filled).map(question));
    fields.forEach((f) => { if (f.type === 'radio' && answered.has(question(f))) f.filled = true; });

    // "changed" compares with the value before the user's first click or key press on this step.
    if (step !== baselineStep) { baselineStep = step; stepStartedAt = Date.now(); }
    fields.forEach((f) => {
      const id = `${step}|${f.key}`;
      if (!baseline.has(id) || lastEdit < stepStartedAt) baseline.set(id, f.value);
      f.changed = baseline.get(id) !== f.value;
      if (f.changed) f.value_before = baseline.get(id);
    });

    const built = S.describe(step, fields, elements);
    return {
      report: {
        host: location.host,
        step,
        scanned_at: new Date().toISOString(),
        totals: {
          fields: fields.length,
          filled: fields.filter((f) => f.filled).length,
          required_empty: fields.filter((f) => f.required && !f.filled).length,
          changed: fields.filter((f) => f.changed).length,
          unlabelled: fields.filter((f) => !f.label && !f.group).length,
          skipped_hidden: skipped,
        },
        blocked_frames: blockedFrames,
        fields,
        shapes: built,
        adders: S.describeAdders(adders, fields),
      },
      elements,
    };
  };

  Object.assign(S, { clean, short, textOf, isSeen, extractFields });
})(window.JcoScan = window.JcoScan || {}, window.JcoFill);
