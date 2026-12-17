// The job being applied for: its company, title and address, remembered for this tab while you are
// on the form, so the page that follows a Submit (a thank-you page that names no job) can still say
// which job it was. Reading the clues is clues/*.js; this file only asks them and remembers.
((F) => {
  const KEPT = 'jco-job';
  const read = () => {
    try { return JSON.parse(sessionStorage.getItem(KEPT) || 'null') || { company: '', title: '', url: '' }; } catch (e) { return { company: '', title: '', url: '' }; }
  };

  // The job's own page: this application's address without its application part and empty "?".
  const jobUrl = () => F.draftKey().replace(/\?$/, '');

  F.job = {
    // What was remembered last.
    kept: read,

    // The panel's line: what the page was read as, so it can be checked before Submit.
    line(job) {
      return `Company: ${job.company || AUTOFILL_JOB_LINE_MISSING}  |  Job title: ${job.title || AUTOFILL_JOB_LINE_MISSING}`;
    },

    // Read the page now and remember what it says; a clue that says nothing keeps the older value.
    // Called while the form is on screen.
    remember() {
      const before = read();
      const company = F.company() || before.company;
      const record = F.clues.collect();
      const judged = F.clues.judgeTitle(record, company);
      F.decision.title(judged);
      const title = judged.title || before.title;
      // Nothing said: the job's own page is read (once), and the next call has it.
      if (!title) F.clues.fetchJobPage();
      // The decision log's record travels with the job to the popup (decision.js).
      const job = { company, title, url: jobUrl(), decision: F.decision.kept() };
      try { sessionStorage.setItem(KEPT, JSON.stringify(job)); } catch (_) { /* a locked frame */ }
      return job;
    },
  };
})(window.JcoFill);
