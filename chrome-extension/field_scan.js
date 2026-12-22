// chrome-extension/field_scan.js
// Autofill, read-only stage (docs/autofill-design.md, section 5 step 1).
// Scans application forms as the page changes and stores what it found in extension storage.
// It reads what each field holds (never passwords or ID/card numbers) and keeps it in this browser;
// it never fills, submits or sends anything. The only clicks it
// makes are to open a dropdown, read its choices and close it without picking, while the user
// is not touching the page (also on demand with "Read choices").
// The parts: scan/read.js reads the boxes, scan/code.js notes how they are built, scan/lists.js
// opens dropdowns; this file decides when, keeps the reports and shows the panel.
(() => {
  if (window.__fieldScanLoaded || window.top !== window) return;
  window.__fieldScanLoaded = true;
  if (AUTOFILL_SCAN_SKIP_HOSTS.includes(location.hostname)) return;

  const S = window.JcoScan;
  const F = window.JcoFill;
  const { PANEL_ID } = S;
  const STORE_KEY = 'autofillScans';

  const attempted = new Set(); // step|field key already tried, so auto-read does not loop
  let autoTimer = null;
  let lastInput = 0;
  let interrupted = false;
  let storedCount = 0;
  let current = null;          // { report, elements }
  let lastSignature = '';
  let lastSnapshot = '';
  let saving = Promise.resolve();
  let reading = false;
  let dismissed = false;
  let status = '';

  const signatureOf = (report) => `${report.step}#${report.fields.map((f) => f.key).join('~')}`;

  const loadReports = async () => (await chrome.storage.local.get(STORE_KEY))[STORE_KEY] || [];

  const save = async (report) => {
    const signature = signatureOf(report);
    const reports = (await loadReports()).filter((r) => r.signature !== `${report.host}#${signature}`);
    // The code of the boxes is kept once per step, on its newest report: storage is limited.
    reports.filter((r) => r.host === report.host && r.step === report.step).forEach((r) => { delete r.shapes; delete r.adders; });
    reports.push({ ...report, signature: `${report.host}#${signature}` });
    await chrome.storage.local.set({ [STORE_KEY]: reports.slice(-AUTOFILL_MAX_REPORTS) });
  };

  const button = (text, onClick) => {
    const el = document.createElement('button');
    el.type = 'button';
    el.textContent = text;
    el.addEventListener('click', onClick);
    return el;
  };

  const line = (text, className) => {
    const el = document.createElement('div');
    el.textContent = text;
    if (className) el.className = className;
    return el;
  };

  const render = () => {
    const old = document.getElementById(PANEL_ID);
    const scrolled = old?.querySelector('.jco-scan-list')?.scrollTop || 0;
    old?.remove();
    if (dismissed || !current || !(current.report.fields.length || storedCount)) return;
    const { report } = current;
    const panel = document.createElement('div');
    panel.id = PANEL_ID;
    panel.append(
      line(`Field scan (read-only): ${report.step || 'this page'}`, 'jco-scan-title'),
      line(`${report.totals.fields} fields: ${report.totals.filled} filled, `
        + `${report.totals.required_empty} required still empty, ${report.totals.changed} changed`),
    );
    const list = document.createElement('div');
    list.className = 'jco-scan-list';
    // Required but empty first: those are what still needs doing.
    const rank = (f) => (f.filled ? 2 : f.required ? 0 : 1);
    [...report.fields].sort((a, b) => rank(a) - rank(b)).forEach((f) => {
      const name = [f.group, f.label].filter(Boolean).join(' / ') || '(no label)';
      const count = f.options.length ? `, ${f.options.length} choices` : '';
      list.append(line(`${name}${f.entry > 1 ? ` #${f.entry}` : ''}${f.required ? ' *' : ''} [${f.type}${count}]`
        + ` — ${f.filled ? f.value || 'filled' : 'empty'}${f.changed ? ' (changed)' : ''}`,
      f.required && !f.filled ? 'jco-scan-missing' : ''));
    });
    const actions = document.createElement('div');
    actions.className = 'jco-scan-actions';
    actions.append(
      button('Read choices', () => { attempted.clear(); readChoices(); }),
      button('Copy all reports', copyReports),
      button('Clear', async () => {
        await chrome.storage.local.remove([STORE_KEY, AUTOFILL_REQUEST_LOG_KEY]);
        await F.stepLog.clear();
        storedCount = 0;
        status = 'Stored reports, click log and request log cleared.';
        render();
      }),
      button('Close', () => { dismissed = true; render(); }),
    );
    panel.append(list, actions, line(status, 'jco-scan-status'));
    document.body.append(panel);
    list.scrollTop = scrolled;
  };

  const rescan = async (force) => {
    if (reading) return;
    const found = S.extractFields();
    const signature = signatureOf(found.report);
    const snapshot = JSON.stringify(found.report.fields);
    if (!force && signature === lastSignature && snapshot === lastSnapshot) { current = found; return; }
    lastSnapshot = snapshot;
    if (signature !== lastSignature) { status = ''; dismissed = false; }
    lastSignature = signature;
    current = found;
    // One save at a time, so two quick changes cannot overwrite each other.
    if (found.report.fields.length) saving = saving.then(() => save(found.report));
    await saving;
    // Pages without fields (Review, Submit) still need the panel to copy the earlier reports.
    storedCount = (await loadReports()).length;
    render();
    if (AUTOFILL_AUTO_READ) scheduleAutoRead();
  };

  async function copyReports() {
    // pages: what each application page held; clicks: what each Next / Submit click did (never your answers);
    // requests: what the browser sent meanwhile (names and addresses only), matched to clicks by time
    const reports = await loadReports();
    const clicks = await F.stepLog.load();
    const requests = (await chrome.storage.local.get(AUTOFILL_REQUEST_LOG_KEY))[AUTOFILL_REQUEST_LOG_KEY] || [];
    try {
      await navigator.clipboard.writeText(JSON.stringify({ pages: reports, clicks, requests }, null, 2));
      status = `Copied ${reports.length} page report(s), ${clicks.length} click(s) and ${requests.length} request(s). Read before sharing.`;
    } catch (e) {
      status = 'Copy failed: click on the page, then try again.';
    }
    render();
  }

  async function readChoices() {
    if (reading || !current || window.__fillRunning) return;
    const { step } = current.report;
    const targets = S.unread(S.extractFields());
    if (!targets.length) { status = 'No unread dropdowns on this page.'; render(); return; }

    reading = true;
    window.__fieldScanReading = true;
    interrupted = false;
    const focused = document.activeElement;
    let done = 0;
    let problem = '';
    try {
      for (const { key, label } of targets) {
        if (window.__fillRunning) break;
        if (interrupted){ problem = ' Paused while you use the page.'; break; }
        const id = `${step}|${key}`;
        const result = await S.readOne(key, step);
        attempted.add(id);
        if (result.options) { S.choices.set(id, result.options.slice(0, AUTOFILL_MAX_OPTIONS)); done += 1; }
        S.notes.set(id, result.stuck ? 'list stayed open' : result.note);
        if (result.altered) {
          S.notes.set(id, 'value changed while reading');
          problem = ` Stopped: "${label}" changed while reading, please check it.`;
          break;
        }
        if (result.stuck) { problem = ` Stopped: "${label}" stayed open, close it by hand.`; break; }
        await F.sleep(AUTOFILL_OPTION_POLL_MS);
      }
    } finally {
      reading = false;
      window.__fieldScanReading = false;
      if (!interrupted && focused?.isConnected) focused.focus?.({ preventScroll: true });
    }
    status = `Read choices for ${done} of ${targets.length} dropdown(s).${problem}`;
    F.log('scan', `step "${step}": ${status}`, problem ? 'warn' : 'info');
    await rescan(true);
  }

  // Read new dropdowns on their own, but only while the user is not touching the page.
  const scheduleAutoRead = () => {
    clearTimeout(autoTimer);
    autoTimer = setTimeout(() => {
      if (reading || !current) return;
      const pending = S.unread(current).some((f) => !attempted.has(`${current.report.step}|${f.key}`));
      if (!pending) return;
      if (Date.now() - lastInput < AUTOFILL_IDLE_MS || S.openLists().length) { scheduleAutoRead(); return; }
      readChoices().catch((e) => { console.warn('reading choices failed:', e.message); F.log('scan', `reading choices failed: ${F.safeText(e.message)}`, 'error'); });
    }, AUTOFILL_IDLE_MS);
  };

  // Only real input counts: the script's own clicks are not "trusted" events.
  ['pointerdown', 'keydown', 'wheel'].forEach((type) => window.addEventListener(type, (event) => {
    if (!event.isTrusted || event.target.closest?.(`#${PANEL_ID}`)) return;
    lastInput = Date.now();
    interrupted = true;
    if (type === 'wheel') return;
    // Scan before the click takes effect: "Next" may remove the page with the last typed value.
    if (type === 'pointerdown') rescan(false).catch((e) => { console.warn('field scan failed:', e.message); F.log('scan', `field scan failed: ${F.safeText(e.message)}`, 'error'); });
    S.noteEdit();
  }, { capture: true, passive: true }));

  // Scan once the page goes quiet; steps can change without the address changing.
  let timer = null;
  let firstChange = 0;
  const schedule = () => {
    const now = Date.now();
    firstChange = firstChange || now;
    clearTimeout(timer);
    const delay = Math.max(0, Math.min(AUTOFILL_SCAN_SETTLE_MS, firstChange + AUTOFILL_SCAN_MAX_WAIT_MS - now));
    timer = setTimeout(() => {
      firstChange = 0;
      rescan(false).catch((e) => { console.warn('field scan failed:', e.message); F.log('scan', `field scan failed: ${F.safeText(e.message)}`, 'error'); });
    }, delay);
  };

  new MutationObserver((records) => {
    const ours = (node) => node.nodeType === 1 && node.id === PANEL_ID;
    const outside = records.some((r) => !(r.target.closest && r.target.closest(`#${PANEL_ID}`))
      && ![...r.addedNodes, ...r.removedNodes].every(ours));
    if (outside) schedule();
  }).observe(document.body, { childList: true, subtree: true });
  // Typing and ticking do not change the page structure, so listen for them too.
  ['input', 'change'].forEach((type) => document.addEventListener(type, schedule, true));
  schedule();
})();
