// Every clue about the job and the company, gathered into one record. This file only runs the
// stages and keeps what they got: reading a page is clues/read.js, getting the job page is
// clues/job-page.js, deciding is clues/decide.js. It knows no site.
//
// Two stages (page.js asks for the second only when the first gave no name):
//   1. This page, the page around it when it is a frame, and the words a site gives through its
//      own calls (a platform's "fetchCalls": Workday's /info, Oracle's site texts).
//   2. The job's own page, read exactly as this page is read (clues of its own and its words).
//      A platform may name that page ("jobPageUrl") or give its job data ("fetchJobClues").
((F) => {
  const { documents, readDocument, merge, addressNames } = F.clueRead;

  // What was got in the background, once per page.
  const fetched = { names: [], titles: [], text: '', records: [] };
  let jobStage = null;
  let jobStageDone = false;

  // The words in a reply from a site's own calls: every text in it with its tags removed. Web
  // addresses are left out, because they name the vendor's host and say nothing in words.
  const textOf = (node) => {
    if (typeof node === 'string') return /^https?:\/\//i.test(node) ? [] : [new DOMParser().parseFromString(node, 'text/html').body.textContent];
    return node && typeof node === 'object' ? Object.values(node).flatMap(textOf) : [];
  };

  const add = (more) => {
    fetched.names.push(...(more.names || []));
    fetched.titles.push(...(more.titles || []));
    fetched.text += `\n${more.text || ''}`;
  };

  F.clues = {
    fetched,
    textOf,

    // Stage 1: what a site gives only through its own calls.
    async fetchCalls() {
      for (const platform of F.platforms) {
        const more = await platform.fetchCalls?.().catch(() => null);
        if (more) add(more);
      }
    },

    // Stage 2, once per page: the job's own page. A platform that has the job's data without
    // a page (Workday) gives it; any other site's page is read the same way as this one.
    fetchJobPage() {
      jobStage ||= (async () => {
        for (const platform of F.platforms) {
          const more = await platform.fetchJobClues?.().catch(() => null);
          if (more) return add(more);
        }
        const record = await F.clueJobPage.record().catch(() => null);
        if (record) fetched.records.push(record);
      })().finally(() => { jobStageDone = true; });
      return jobStage;
    },

    // True once stage 2 has finished, whatever it found.
    jobPageRead: () => jobStageDone,

    // names: where a company's name may stand. titles: where the job's name may stand.
    collect() {
      return merge([
        ...documents().map(readDocument),
        ...fetched.records,
        { names: { address: addressNames(), fetched: fetched.names }, titles: fetched.titles, text: fetched.text },
      ].map((r) => ({ ...r, text: r.text.slice(0, AUTOFILL_CLUE_TEXT_LIMIT) })));
    },
  };
})(window.JcoFill);
