// Workday's own rules: the work and school blocks of "My Experience". Their boxes are named
// "workExperience-36--jobTitle", "education-33--school": the part before "--" is one entry.
// They are filled from your saved jobs and schools (autofill/history.js), never from single saved
// answers, and not saved as answers.
((F) => {
  const BOXES = 'input, textarea, button[aria-haspopup="listbox"]';
  const ADD = 'button[data-automation-id="add-button"]';

  const entryOf = (el) => el.id.match(/^(workExperience|education)-\d+(?=--)/)?.[0];
  const skips = (el) => Boolean(entryOf(el));

  // A date part is asked under "From" or "To", not "Month".
  const boxOf = (el) => {
    const part = el.getAttribute('data-automation-id')?.match(/^dateSection(Month|Day|Year)-input$/)?.[1];
    return part ? { el, label: F.legendOf(el), part: part.toLowerCase() } : { el, label: F.labelOf(el), part: '' };
  };

  const blocks = () => {
    const found = new Map();
    for (const el of document.querySelectorAll(BOXES)) {
      const entry = entryOf(el);
      // the page hides a tick box behind its own drawing of it
      if (!entry || !(el.type === 'checkbox' || F.visible(el))) continue;
      if (!found.has(entry)) found.set(entry, []);
      found.get(entry).push(boxOf(el));
    }
    return [...found.values()];
  };

  // The section a button belongs to is the nearest box around it that has a title of its own,
  // given by "aria-labelledby" or a heading. A numbered title is one block's, not the section's.
  const titleOf = (node) => {
    const named = (node.getAttribute('aria-labelledby') || '').split(/\s+/)
      .map((id) => document.getElementById(id)?.textContent || '').join(' ');
    return F.clean(named) || F.clean(node.querySelector(':scope > h2, :scope > h3, :scope > h4, :scope > h5')?.textContent);
  };
  const sectionOf = (el) => {
    for (let node = el.parentElement; node; node = node.parentElement) {
      const title = titleOf(node);
      if (title && !/\s\d+$/.test(title)) return title;
    }
    return '';
  };

  // Found by the section's title, so it also works before the section has any block.
  const addFor = (kind) => [...document.querySelectorAll(ADD)]
    .find((button) => AUTOFILL_WORKDAY_SECTIONS[kind].test(sectionOf(button)));

  const fillMore = () => F.fillHistory(blocks, addFor);

  // The upload box has no label of its own: it is named by the title of the block around it
  // ("Autofill with Resume"), so that title is its label.
  const label = (el, text) => (el.type === 'file' && !text ? sectionOf(el) : text);

  // What a click did, from the calls Workday itself sent (step-outcome.js asks after the error check,
  // because Workday answers "validate" with success even when it shows errors).
  const judgeStep = (requests) => {
    const { submit, next } = AUTOFILL_WORKDAY_CALLS;
    if (F.madeCall(requests, submit)) return 'submit';
    return F.madeCall(requests, next) ? 'next' : '';
  };

  // Workday gives a job's data to anyone who asks, signed in or not: the hiring company's long name
  // and the whole description. The description is what the name is counted in (clues/decide.js).
  const fetchJobClues = async () => {
    const page = location.pathname.match(AUTOFILL_WORKDAY_JOB_PAGE);
    if (!page || !AUTOFILL_WORKDAY_HOST.test(location.hostname)) return null;
    const [, site, job] = page;
    const tenant = location.hostname.split('.')[0];
    const reply = await fetch(`/wday/cxs/${tenant}/${site}/${job}`, { credentials: 'omit' });
    if (!reply.ok) return null;
    const data = await reply.json();
    const info = data.jobPostingInfo || {};
    const description = new DOMParser().parseFromString(info.jobDescription || '', 'text/html').body.textContent;
    return { names: [F.clean(data.hiringOrganization?.name)], titles: [F.clean(info.title)], text: description };
  };

  // The site's messages. Where the call is refused nothing is returned, and the name is decided
  // from the other clues.
  const fetchInfoText = async () => {
    const page = location.pathname.match(AUTOFILL_WORKDAY_JOB_PAGE);
    if (!page || !AUTOFILL_WORKDAY_HOST.test(location.hostname)) return '';
    const reply = await fetch(AUTOFILL_WORKDAY_INFO_PATH(location.hostname.split('.')[0], page[1]), { credentials: 'omit' });
    return reply.ok ? F.clues.textOf(await reply.json()).join('\n') : '';
  };

  // Stage 1 counts in the site's messages; stage 2 (no name found) reads the job's own data.
  F.platforms.push({ name: 'workday', skips, label, afterFill: () => {}, fillMore, judgeStep, fetchJobClues,
    fetchCalls: async () => ({ text: await fetchInfoText() }) });
})(window.JcoFill);
