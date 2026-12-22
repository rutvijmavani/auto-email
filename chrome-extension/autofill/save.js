// Keeping your answers: a draft while you work, saved for good when the application was sent.
((F) => {
  const ARMED_KEY = 'jco-fill-on';
  const FORM_KEY = 'jco-form-key';   // the draft key of the last form seen in this tab
  const seenHeld = new Set();   // keys read with a value on this page: empty now means you cleared it

  // Kept in the tab's own storage for this site, so the panel follows you to its next page.
  F.armed = () => {
    try { return sessionStorage.getItem(ARMED_KEY) === 'yes'; } catch (_) { return false; }
  };
  F.arm = () => {
    try { sessionStorage.setItem(ARMED_KEY, 'yes'); } catch (_) { /* a locked frame: this page only */ }
  };

  // One draft per application: its pages share it.
  F.draftKey = () => {
    const params = new URLSearchParams(location.search);
    const ids = AUTOFILL_DRAFT_ID_PARAMS.filter((name) => params.has(name))
      .map((name) => `${name}=${params.get(name)}`);
    return `${location.origin}${location.pathname.replace(AUTOFILL_DRAFT_PAGE_PATH, '')}?${ids.join('&')}`;
  };

  // What is on the form now, and which boxes you emptied.
  const onForm = () => F.fields().flatMap((el) => {
    const key = F.keyOf(el);
    const label = F.labelOf(el);
    if (F.isSignature(el) || F.todayPart(el) !== null || F.onlyChoice.has(key) || F.noOption.has(key) || (F.isList(el) && F.isConsent(el))
      || AUTOFILL_SECRET_WORDS.test(label)) return [];
    const value = F.held(el);
    if (AUTOFILL_DIAL_CODE.test(value)) return [];   // a phone's country code is the page's, not an answer
    if (String(value).length > AUTOFILL_LONG_ANSWER_CHARS) return [];   // an essay is written for one job and one resume: not kept
    if (!value && !seenHeld.has(key)) return [];
    if (value) seenHeld.add(key);
    else seenHeld.delete(key);
    const as = F.filledAs.get(key);
    // filled/from/method: what we prefilled from the saved answers and how, for the wording monitor (4.3)
    const filled = !!(as?.prefilled && as.root);
    return [{ field: key, label, value, root: as?.root || '', kept: as?.shown === value,
      filled, from: filled ? as.shown : '', method: filled ? as.method : '' }];
  });

  // Starts watching the page for this panel. keep(false) updates the draft, save() saves for good.
  F.watchAnswers = (panel, report) => {
    const inPanel = (el) => el.closest?.(`#${F.PANEL_ID}`);

    // The draft of the application on screen. After a submit the page may move to another address
    // (a thank-you or profile page): the answers are still under the address the form had.
    // A thank-you page is a new page at another address: the form's key is kept in the tab's own
    // storage, so the page that follows a submit still finds the draft.
    const readFormKey = () => {
      try { return sessionStorage.getItem(FORM_KEY) || ''; } catch (_) { return ''; }
    };
    let formKey = F.fields().length ? F.draftKey() : readFormKey() || F.draftKey();
    const draftKeyNow = () => {
      if (F.fields().length) {
        formKey = F.draftKey();
        try { sessionStorage.setItem(FORM_KEY, formKey); } catch (_) { /* a locked frame: this page only */ }
      }
      return formKey;
    };

    // submitted: save them for good; otherwise they stay a draft in the browser.
    // sent: the application itself was sent (not only "Save my answers"): its fills go to the application log.
    const keep = async (submitted, sent = false) => {
      const answers = panel.isConnected ? onForm() : [];   // a review page has none
      if (answers.some((a) => a.value)) F.arm();
      if (panel.isConnected) F.job.remember();   // the job's company and title, while its form is on screen
      const logged = F.fillLog.report(draftKeyNow(), answers, sent);
      if (sent) await logged;   // the page may leave right after Submit
      if (!submitted && !answers.length) return null;
      F.log('save', `${submitted ? (sent ? 'application sent' : 'save pressed') : 'draft'}: ${answers.length} boxes (${answers.filter((a) => a.value).length} with an answer, `
        + `${answers.filter((a) => a.filled).length} prefilled by us) key ${draftKeyNow()}`);
      return F.send({ type: 'AUTOFILL_DRAFT', key: draftKeyNow(), company: F.company(), answers, submitted });
    };

    // The popup that adds the job to the pipeline, with what was remembered from the form.
    const offerJob = () => {
      const job = F.job.kept();
      F.log('popup (page)', `submit seen: asking the extension to open the popup (company ${job.company ? 'known' : 'unknown'}, title ${job.title ? 'known' : 'unknown'})`);
      return F.send({ type: 'JOB_SUBMITTED', job })
        .catch((e) => F.log('popup (page)', `the extension did not take the popup request: ${e.message}`, 'error'));
    };

    // A draft that could not be kept is a lost answer: say so in the log, once per failure.
    const keepDraft = () => keep(false).catch((e) => F.log('draft', `could not keep the draft: ${e.message}`, 'warn'));

    const saveAnswers = async (sent) => {
      offerJob();
      try {
        const { count, queued } = await keep(true, sent);
        if (!count) F.showStatus(panel, report, '', 'Nothing to save.');
        else if (queued) {
          F.showStatus(panel, report, 'bad',
            `${AUTOFILL_SERVER_DOWN}\n${count} answers are kept in Chrome and saved once it is on.`);
        } else F.showStatus(panel, report, 'ok', `${sent ? 'Application sent. ' : ''}Saved ${count} answers to your profile.`);
      } catch (e) {
        F.showStatus(panel, report, 'bad', `${F.problemText(e, 'Not saved')}. Refresh the page and try again.`);
      }
    };

    const save = () => saveAnswers(false);   // the panel's "Save my answers" button

    // What a click did (next page, submit or neither) is worked out by step-watch.js from the page
    // itself, not from the button's words. Only where the panel is, or was on an earlier page.
    const steps = F.watchSteps({
      watching: () => panel.isConnected || F.armed(),
      inPanel,
      flush: keepDraft,   // the draft is current when the click happens
      onSubmit: () => saveAnswers(true),
      onNext: keepDraft,
      onOther: keepDraft,
    });

    // The draft follows what you do, so a closed tab or a crash loses nothing.
    let draftTimer = 0;
    const draftSoon = (event) => {
      if (!event.isTrusted || inPanel(event.target)) return;
      clearTimeout(draftTimer);
      draftTimer = setTimeout(() => {
        // while a click is being judged the page is changing: what it shows is not yours to keep
        if (panel.isConnected && !window.__fillRunning && !steps.busy()) keepDraft();
      }, AUTOFILL_DRAFT_DELAY_MS);
    };
    ['input', 'change', 'focusout', 'click'].forEach((type) => document.addEventListener(type, draftSoon, true));

    return { keep, save };
  };
})(window.JcoFill);
