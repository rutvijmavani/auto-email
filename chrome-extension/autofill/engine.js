// The fill steps, the same for every box type: ask the server, hand each answer to the box's
// widget, report what happened.
((F) => {
  F.filledAs = new Map();   // field key -> { root, shown } of what this script filled
  F.onlyChoice = new Set();   // keys of lists that offered one choice: not the user's answer
  F.noOption = new Set();   // keys of lists without the saved answer: a pick there must not replace it
  F.resume = null;   // File picked in the panel; kept only while the page is open

  const fillFile = async (el) => {
    if (!F.resume) return F.why.noResume;
    const data = new DataTransfer();
    data.items.add(F.resume);
    el.files = data.files;
    el.dispatchEvent(new Event('change', { bubbles: true }));
    await F.sleep(AUTOFILL_OPTION_WAIT_MS);
    // a plain upload box shows the file name itself
    return document.body.textContent.includes(F.resume.name) || (el.files.length && F.visible(el))
      ? '' : F.why.resumeNotShown;
  };

  // A required list with one choice has one possible answer, whatever is saved ("I acknowledge ...").
  const takeOnlyChoice = async (el) => {
    if (!F.isList(el) || !F.isRequired(el)
      || await F.widgetOf(el).fill(el, { names: null, typed: false })) return null;
    F.onlyChoice.add(F.keyOf(el));
    return { label: F.labelOf(el), problem: '',
      how: AUTOFILL_CONSENT_WORDS.test(F.held(el)) ? 'consent' : 'only one choice in the list' };
  };

  const fillOne = async (el, answer) => {
    const widget = F.widgetOf(el);
    const label = F.labelOf(el);
    const value = (answer?.value || '').trim();   // spaces only is no answer: not a choice to look for
    const now = F.held(el);
    if (!value) {
      if (now) return null;
      const why = AUTOFILL_SECRET_WORDS.test(label) ? F.why.private : F.why.noAnswer;
      return await takeOnlyChoice(el) || { label, problem: why };
    }
    const names = widget.list ? F.optionNames(el, value) : [value];
    // A phone's country-code list is set by the page: the saved answer is the number, not the code.
    // (Whatever kind of box the page makes it: a code like "+1 (United States)" is never an answer to a question.)
    if (now && AUTOFILL_DIAL_CODE.test(now) && !AUTOFILL_DIAL_CODE.test(value)) return null;
    if (now) return names.some((name) => F.same(el, now, name)) ? null : { label, problem: F.why.otherAnswer(now) };
    let how = F.isSignature(el) ? 'consent' : (answer.how === 'stored' ? '' : answer.how);
    let method = '';   // how a choice that is not the stored text was picked
    const choose = async (options) => {
      try {
        const reply = await F.ask('/choose', { company: F.company(), label, value, root: answer.root, options });
        method = reply.option ? reply.method : '';
        return reply.option;
      } catch (e) {
        F.log('fill', `choosing from "${label.slice(0, 60)}" failed (${F.safeText(e.message)}): left blank`, 'warn');
        return null;   // blank, and the open list is closed as usual
      }
    };
    const wanted = { value, names, typed: true };
    F.evidence.begin(el);
    const { problem, notListed } = answer.root === 'school' ? await F.fillSchool(el, wanted)
      : { problem: await widget.fill(el, { ...wanted, choose }) };
    const evidence = problem ? F.evidence.end(el) : null;   // what the page showed, for the failure line
    if (!problem && method) {
      how = [how, `picked "${F.held(el)}" by ${AUTOFILL_METHOD_NAMES[method]}`].filter(Boolean).join('; ');
    }
    // The form may show it differently ("+1" for a country): remember what it looks like now.
    // prefilled: put here from the saved answers (not your own earlier edit), for the wording monitor
    if (!problem) F.filledAs.set(F.keyOf(el), { root: answer.root, shown: F.held(el), method, prefilled: !answer.draft });
    const noChoice = problem === F.noOptionLike(names);
    if (noChoice) {
      F.noOption.add(F.keyOf(el));   // so "Other" never replaces your saved school either
      if (notListed) return { label, how: notListed, problem: '' };
    }
    return (problem && await takeOnlyChoice(el))
      || { label, how, problem: noChoice ? F.why.notAChoice(value) : problem, evidence };
  };

  // Required consents are given without asking the server; an answer already there is left alone.
  const consentList = async (el) => {
    if (F.held(el)) return null;
    F.evidence.begin(el);
    const problem = await F.widgetOf(el).fill(el, { names: AUTOFILL_CONSENT_ANSWERS, typed: false });
    return { label: F.labelOf(el), how: 'consent', evidence: problem ? F.evidence.end(el) : null,
      problem: problem === F.noOptionLike(AUTOFILL_CONSENT_ANSWERS) ? F.why.noAgreeChoice : problem };
  };

  F.fillAll = async () => {
    await F.companyReady();   // normally already known: it is worked out when the page opens
    const results = [];
    const unanswered = new Set();   // ids of fields with no saved answer
    // The resume goes first: uploading it can redraw the form.
    const box = F.resumeBox();
    if (box && !box.files.length) results.push({ label: 'Resume', problem: await fillFile(box) });
    const done = new Set();
    const seen = (el) => el.id || el;
    // What you typed or changed on this application before submitting goes back into the same boxes.
    // What an earlier fill put there is asked again: the box may show it differently ("+1" for a
    // country), and your saved answer may have changed since.
    const draft = new Map((await F.send({ type: 'AUTOFILL_DRAFT_GET', key: F.draftKey() })).fields
      .filter(([, answer]) => !answer.kept));
    // An answer can add more questions, so look again until nothing new shows up.
    for (;;) {
      const fresh = F.fields().filter((el) => !done.has(seen(el)));
      if (!fresh.length) break;
      const consents = fresh.filter((el) => F.isList(el) && F.isConsent(el));
      for (const el of consents) {
        done.add(seen(el));
        const result = await consentList(el);
        if (result) results.push({ ...result, el });
      }
      const questions = fresh.filter((el) => !consents.includes(el));
      if (!questions.length) continue;
      F.mark.checking(questions);
      let answers = [];
      // a box that takes today's date is not asked of the server (ids stay the box's place in `questions`)
      const asked = questions.flatMap((el, i) => (F.todayPart(el) === null
        ? [{ id: String(i), label: F.labelOf(el), sign: F.isSignature(el) }] : []));
      try {
        if (asked.length) ({ answers } = await F.ask('/fill', { company: F.company(), questions: asked }));
      } catch (e) {
        F.log('fill', `the server did not answer ${questions.length} questions: ${F.safeText(e.message)}`, 'error');
        questions.forEach(F.mark.notFilled);   // nothing came: do not leave them looking as if still working
        throw e;
      }
      const byId = new Map(answers.map((a) => [a.id, a]));
      for (const [i, asked] of questions.entries()) {
        done.add(seen(asked));
        const el = F.live(asked);
        if (!el) continue;
        if (F.mark.typed(asked)) continue;   // you answered it while it was "checking": your answer stands
        if (el !== asked) F.mark.done(asked);   // the page redrew the box: the mark moves to the new one
        // only a box with its own id is surely the same one as before
        const left = el.id && draft.get(F.keyOf(el));
        const today = F.todayPart(el);
        const answer = today !== null ? { value: today, root: '', how: "today's date" } : left ? { value: left.value, root: left.root, draft: true, how: 'from your draft, not submitted yet' }
          : byId.get(String(i));
        if (!answer?.value) unanswered.add(el.id);
        try {
          const result = await fillOne(el, answer);
          if (result) results.push({ ...result, el });
          if (answer?.value && !result?.problem) F.mark.filled(el);
          else F.mark.notFilled(el);
        } catch (e) {
          F.log('fill', `a box crashed: "${F.labelOf(el).slice(0, 60)}" <${el.tagName.toLowerCase()}:${el.type}> ${F.safeText(e.message)} | ${F.safeText(e.stack).slice(0, 300)}`, 'error');
          F.mark.notFilled(el);
          results.push({ label: F.labelOf(el) || el.id, problem: e.message, crashed: true, evidence: F.evidence.end(el) });   // reported like a shape
        }
      }
    }
    for (const el of F.consentBoxes()) {
      el.click();
      results.push({ label: (F.legendOf(el) || F.labelOf(el)).slice(0, 90), how: 'consent',
        problem: el.checked ? '' : F.why.notTicked });
    }
    // What a site asks for beyond single questions (repeated work and school blocks).
    for (const platform of F.platforms) results.push(...await platform.fillMore?.() || []);
    F.platforms.forEach((platform) => platform.afterFill(results, unanswered));
    // Say so instead of staying quiet about boxes no widget handles.
    F.unbuiltQuestions().forEach((label) => results.push({ label, problem: F.why.notBuilt }));
    // The page can clear a box after it was filled: check each one again.
    await F.sleep(AUTOFILL_OPTION_WAIT_MS);
    results.forEach((r) => {
      const el = r.el && F.live(r.el);
      if (!r.problem && el && !F.held(el)) { r.problem = F.why.cleared; r.evidence = F.evidence.end(el); }
    });
    return results;
  };
})(window.JcoFill);
