// chrome-extension/fill.js
// Autofill prototype, for any job application page. Answers come from the local server on this PC
// (autofill_prototype/server.py). It never submits and never overwrites an answer that is already there.
// It clicks options inside the dropdown it opened, and ticks required consent boxes.
// The panel appears on a page with a resume upload, on the next pages of a site where Fill was
// clicked (same tab), or when opened from the right-click menu.
// This file is only the panel; the work is in autofill/ (see autofill/base.js).
((F) => {
  // Runs inside a frame too: company career sites embed the application form in one.
  if (window.__fillLoaded || window.name === AUTOFILL_CLUE_FRAME_NAME) return;   // the frame that only reads the job page
  window.__fillLoaded = true;

  let opened = false;   // the user asked for the panel from the menu

  const panel = document.createElement('div');
  panel.id = F.PANEL_ID;
  const file = document.createElement('input');
  file.type = 'file';
  file.accept = '.pdf';
  file.addEventListener('change', () => { F.resume = file.files[0] || null; });
  const report = document.createElement('div');
  report.className = 'jco-fill-report';
  const button = (text, onClick) => {
    const el = document.createElement('button');
    el.type = 'button';
    el.textContent = text;
    el.addEventListener('click', onClick);
    return el;
  };

  const { keep, save } = F.watchAnswers(panel, report);

  const fill = button('Fill (never submits)', async () => {
    fill.disabled = true;
    F.arm();
    window.__fillRunning = true;   // field_scan.js must not open dropdowns meanwhile
    F.showStatus(panel, report, '', 'Filling... (new questions take about a second each)');
    const run = F.fillLog.begin();
    F.log('fill', `Fill clicked: ${F.fields().length} boxes seen, resume ${F.resume ? 'chosen' : 'not chosen'}, frame ${window.top === window ? 'top' : 'inner'}, path ${location.pathname}`);
    try {
      await F.waitFor(() => !window.__fieldScanReading);
      const results = await F.fillAll();
      F.fillLog.end(run, results);
      const failed = results.filter((r) => r.problem);
      const filled = results.filter((r) => !r.problem);
      F.log('fill', `finished in ${Math.round(performance.now() - run.started)} ms (server wait ${Math.round(run.clock.ms)} ms): ${filled.length} done, ${failed.length} left`
        + ` || ${F.describeResults(results).join(' | ')}`, failed.length ? 'warn' : 'info');
      const shape = failed.filter((r) => r.crashed || F.why.isShape(r.problem));
      if (shape.length) F.reportUnknown({ what: `fill: ${shape.length} not understood`, labels: shape.map((r) => r.safe || r.label),
        problems: shape.map((r) => ({ label: r.safe || r.label, problem: r.problem, evidence: r.evidence })) });
      F.showStatus(panel, report, '', [`Filled ${filled.length}: ${filled.map((r) => r.label).join(', ')}`,
        ...filled.filter((r) => r.how === 'consent').map((r) => `CONSENT given: ${r.label.slice(0, 90)}`),
        ...filled.filter((r) => r.how && r.how !== 'consent').map((r) => `CHECK ${r.label}\n  ${r.how}`),
        `Left for you ${failed.length}:`, ...failed.map((r) => `- ${r.label}: ${r.problem}`)].join('\n'));
    } catch (e) {
      F.log('fill', `Fill stopped: ${F.safeText(e.message)} | ${F.safeText(e.stack).slice(0, 300)}`, 'error');
      F.showStatus(panel, report, 'bad', F.problemText(e, 'Fill stopped'));
    } finally {
      window.__fillRunning = false;
      fill.disabled = false;
      keep(false).catch(() => {});
    }
  });

  // Which company and job title the page was read as; read again while the panel is up (the clues arrive late).
  const jobLine = document.createElement('div');
  jobLine.className = 'jco-job-line';
  setInterval(() => {
    if (panel.isConnected && F.fields().length) jobLine.textContent = F.job.line(F.job.remember());
  }, AUTOFILL_JOB_LINE_REFRESH_MS);

  panel.append(jobLine, 'Resume (PDF): ', file, fill, button('Save my answers (no submit)', save), report);
  // The page redraws itself after loading and can drop the panel, so it is put back whenever
  // that happens.
  // In a frame, "top right of the screen" means the top of a box several screens tall, far above
  // the form: there the panel sits in the page, just above the form.
  const framed = window.top !== window;
  panel.classList.toggle('jco-inline', framed);
  const attach = () => {
    if (panel.isConnected || !document.body) return;
    const box = F.resumeBox();
    if (!box && !opened && !(F.armed() && F.fields().length)) return;
    const form = framed && (box || F.fields()[0])?.closest('form');
    if (form) form.before(panel);
    else document.body.append(panel);
  };
  // Used by the right-click menu (background.js).
  window.__openFillPanel = () => {
    opened = true;
    F.arm();
    attach();
  };
  attach();
  new MutationObserver(attach).observe(document.documentElement, { childList: true, subtree: true });
})(window.JcoFill);
