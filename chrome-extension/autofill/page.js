// What is on the page: the company, the application form, its questions and what each one holds.
((F) => {
  // The name the page's own clues agree on. A question page holds few clues, so a name found on
  // the job page is kept for this tab (same job address) and used when the page itself says nothing.
  const KEPT = 'jco-company';
  const kept = () => {
    try { return JSON.parse(sessionStorage.getItem(KEPT) || '{}'); } catch (e) { return {}; }
  };
  F.company = () => {
    const key = F.draftKey();
    const record = F.clues.collect();
    const candidates = F.clues.candidates(record);
    const decided = F.clueModel.name(record, candidates);
    if (decided) {
      F.decision.company(decided, candidates);
      sessionStorage.setItem(KEPT, JSON.stringify({ ...kept(), [key]: decided }));
      return decided;
    }
    // No clue is said in the text: the job's own page is read (once) and the next call has it.
    // Until then, and if it says nothing either, nothing is masked.
    if (!kept()[key]) F.clues.fetchJobPage();
    return kept()[key] || '';
  };
  // The name once everything it needs has finished: a model read that is running and, when the page
  // itself says nothing, the job page and the model read of it. A fill waits on this.
  F.companyReady = async () => {
    F.company();
    await F.clueModel.idle();
    if (F.company()) return;
    await F.clues.fetchJobPage();
    F.company();
    await F.clueModel.idle();
  };
  // Not in the hidden frame that reads the job page (it would open another one).
  if (window.name !== AUTOFILL_CLUE_FRAME_NAME) F.clues.fetchCalls().then(() => F.draftKey && F.company());   // else the first real call starts stage 2

  const rawLabel = (el) => F.shownText(el.labels?.[0]) || (F.widgetOf(el).label || F.ariaLabel)(el);

  const plainLabel = (el) => F.clean(rawLabel(el).replace(/✱/g, '').replace(/\(\s*(required|optional)\s*\)/gi, ''));
  F.labelOf = (el) => F.platforms.reduce((text, p) => p.label?.(el, text) ?? text, plainLabel(el));
  F.keyOf = (el) => `${el.id}|${F.labelOf(el)}`;
  F.held = (el) => F.widgetOf(el).read(el);
  F.isList = (el) => F.widgetOf(el).list;

  // The page may redraw a box: find it again by its id.
  F.live = (el) => (el.isConnected ? el : (el.id && document.getElementById(el.id)) || null);

  // Hidden and off-screen boxes are not filled: you could not check them.
  F.visible = (el) => {
    if (!el.getClientRects().length || getComputedStyle(el).visibility === 'hidden') return false;
    const r = el.getBoundingClientRect();
    return r.right + window.scrollX > 0 && r.bottom + window.scrollY > 0;
  };

  // The upload box itself, or the small block around it, says it is for the resume.
  const ownWords = (el) => `${el.id} ${el.name} ${el.getAttribute('data-automation-id') || ''} ${F.labelOf(el)}`;
  const isResume = (el) => {
    const own = ownWords(el);
    if (AUTOFILL_COVER_WORDS.test(own)) return false;
    if (AUTOFILL_RESUME_WORDS.test(own)) return true;
    let node = el.parentElement;
    for (let level = 0; node && level < AUTOFILL_RESUME_LEVELS; level += 1, node = node.parentElement) {
      const text = node.innerText || '';
      if (text.length > AUTOFILL_RESUME_NEAR_TEXT || node.querySelectorAll('input[type="file"]').length > 1) break;
      if (AUTOFILL_COVER_WORDS.test(text)) return false;
      if (AUTOFILL_RESUME_WORDS.test(text)) return true;
    }
    return false;
  };

  // A box named for the resume wins over one that only sits near the word ("Autofill from resume").
  F.resumeBox = () => {
    const boxes = [...document.querySelectorAll('input[type="file"]')]
      .filter((el) => !el.closest(F.OUR_PANELS) && isResume(el));
    return boxes.find((el) => AUTOFILL_RESUME_WORDS.test(ownWords(el))) || boxes[0];
  };

  // Which boxes belong to the application: the form holding the resume upload; on pages without
  // one, everything except job alerts, sign-in, search and the site's header and footer.
  const inApplication = () => {
    const main = F.resumeBox()?.closest('form');
    if (main?.querySelector('input:not([type="file"]):not([type="hidden"]), select, textarea')) {
      return (el) => main.contains(el);
    }
    const other = (form) => form.matches('[role="search"]') || form.querySelector('input[type="password"]')
      || [...form.querySelectorAll('button:not([type="button"]), input[type="submit"]')]
        .some((b) => AUTOFILL_OTHER_FORM_WORDS.test(b.textContent || b.value));
    return (el) => !el.closest('nav, header, footer, [role="search"]')
      && !(el.closest('form') && other(el.closest('form')));
  };

  F.isRequired = (el) => el.required || el.getAttribute('aria-required') === 'true'
    || /[*✱]|\(\s*required\s*\)/i.test(rawLabel(el)) || F.platforms.some((p) => p.required?.(el));
  F.legendOf = (el) => F.clean(el.closest('fieldset')?.querySelector('legend')?.textContent);
  F.isConsent = (el) => F.isRequired(el) && AUTOFILL_CONSENT_WORDS.test(`${F.legendOf(el)} ${F.labelOf(el)}`);
  F.isSignature = (el) => el.tagName === 'INPUT' && el.type === 'text' && F.widgetOf(el).name === 'text'
    && F.isRequired(el) && AUTOFILL_SIGN_WORDS.test(F.labelOf(el));

  // 'search' is the box inside the phone country list, not a question
  const NOT_QUESTIONS = ['hidden', 'submit', 'button', 'reset', 'image', 'checkbox', 'radio',
    'password', 'file', 'search', 'select-multiple'];

  // Every box of the application, including those a platform keeps out of the saved answers.
  F.allFields = () => {
    const mine = inApplication();
    const selector = F.widgets.map((w) => w.selector).filter(Boolean).join(', ');
    return [...document.querySelectorAll(selector), ...F.widgets.flatMap((w) => w.find?.() || [])]
      .filter((el) => (F.widgetOf(el).anyType || !NOT_QUESTIONS.includes(el.type))
        && !F.widgets.some((w) => w.companion?.(el))
        && !el.closest(`[aria-hidden="true"], ${F.OUR_PANELS}`)
        && F.visible(el) && mine(el) && F.labelOf(el));
  };

  // The ones that take a saved answer.
  F.fields = () => F.allFields().filter((el) => !F.platforms.some((p) => p.skips?.(el)));

  // Questions answered with boxes that no widget fills: radio buttons, groups of checkboxes and
  // pick-several lists. Only unanswered ones, and a single checkbox only when it is required.
  F.unbuiltQuestions = () => {
    const mine = inApplication();
    const groups = new Map();
    for (const el of document.querySelectorAll('input[type="radio"], input[type="checkbox"], select[multiple]')) {
      // custom styling often hides the box itself and shows only its label
      if (el.closest(`[aria-hidden="true"], ${F.OUR_PANELS}`) || !mine(el)
        || !(F.visible(el) || (el.labels?.[0] && F.visible(el.labels[0])))
        || F.platforms.some((p) => p.skips?.(el)) || F.inChoiceGroup(el)) continue;
      const together = el.type === 'radio' ? el.name : (el.type === 'checkbox' && el.closest('fieldset')) || el.name;
      const key = together || el;
      if (!groups.has(key)) groups.set(key, []);
      groups.get(key).push(el);
    }
    return [...groups.values()].map((boxes) => {
      const [el] = boxes;
      if (el.multiple) return el.selectedOptions.length ? '' : F.labelOf(el);
      if (boxes.some((b) => b.checked)) return '';
      if (el.type === 'checkbox' && boxes.length === 1) {
        // consents are handled on their own
        return F.isRequired(el) && !F.isConsent(el) ? F.labelOf(el) || F.legendOf(el) : '';
      }
      const group = el.closest('[role="radiogroup"], [role="group"]');
      return F.legendOf(el) || F.clean(group && F.ariaLabel(group))
        || boxes.map((b) => F.clean(F.shownText(b.labels?.[0]))).filter(Boolean).join(' / ');
    }).filter(Boolean).map((label) => label.slice(0, 90));
  };

  F.consentBoxes = () => {
    const mine = inApplication();
    return [...document.querySelectorAll('input[type="checkbox"]')].filter((el) => !el.checked
      && !el.closest(F.OUR_PANELS) && mine(el) && F.isConsent(el)
      // several boxes under one heading is a multiple choice question, not a consent
      && (el.closest('fieldset')?.querySelectorAll('input[type="checkbox"]').length || 1) === 1);
  };
})(window.JcoFill);
