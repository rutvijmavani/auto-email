// The application log, storage side (background worker; loaded by ../background.js). The only code that
// writes it: the page scripts send what they saw (app-log.js), this puts it in the right application, step
// and click (app-log-tree.js). Uses _inTurn from autofill/background.js, so two messages never overwrite each other.
// Never kept: your answers (the click log hides them before sending), query strings, request bodies, cookies.

const _readApps = async () => (await chrome.storage.local.get(AUTOFILL_APPS_KEY))[AUTOFILL_APPS_KEY] || [];

// One message of app-log.js. Returns the list to store, or null when nothing changed.
function _applyAppMessage(apps, msg, sender, now) {
  const tab = sender.tab?.id;
  const url = sender.tab?.url || sender.url || '';
  if (msg.type === 'AUTOFILL_APP_PAGE') {
    AppLogTree.addPage(AppLogTree.appFor(apps, tab, url, now), msg.signature, msg.report, now);
    return apps;
  }
  if (msg.type === 'AUTOFILL_APP_CLICK_BEGIN') {
    const app = AppLogTree.appFor(apps, tab, url, now);
    AppLogTree.addClick(AppLogTree.currentStep(app, now), { id: msg.id, ...msg.row, frame: sender.frameId, judged: false });
    return apps;
  }
  if (msg.type === 'AUTOFILL_APP_CLICK_END') {
    const found = AppLogTree.findClick(apps, tab, msg.id);
    // the start was lost (a restart, the log cleared): the verdict still belongs to the page it came from
    const where = found || (() => {
      const app = AppLogTree.appFor(apps, tab, url, now);
      const step = AppLogTree.currentStep(app, now);
      return { app, step, click: AppLogTree.addClick(step, { id: msg.id, frame: sender.frameId }) };
    })();
    Object.assign(where.click, msg.row, { judged: true });
    where.app.lastAt = now;
    // a submit ends the application: the next page of this tab starts a new one
    if (msg.row.verdict === 'submit') where.app.ended = new Date(now).toISOString();
    return apps;
  }
  if (msg.type === 'AUTOFILL_APP_CLEAR') return [];
  return null;
}

chrome.runtime.onMessage.addListener((msg, sender, sendResponse) => {
  if (!String(msg.type).startsWith('AUTOFILL_APP_')) return false;
  if (sender.tab?.id === undefined) return false;   // only pages of tabs write here
  _inTurn(async () => {
    const next = _applyAppMessage(await _readApps(), msg, sender, Date.now());
    if (next) await chrome.storage.local.set({ [AUTOFILL_APPS_KEY]: next });
  })
    .then(() => sendResponse({ ok: true }))
    .catch((e) => sendResponse({ error: e.message }));
  return true;
});

// A closed tab ends its application.
chrome.tabs.onRemoved.addListener((tab) => _inTurn(async () => {
  const apps = await _readApps();
  const open = AppLogTree.openOf(apps, tab, Date.now());
  if (!open) return;
  open.ended = new Date().toISOString();
  await chrome.storage.local.set({ [AUTOFILL_APPS_KEY]: apps });
}).catch(() => {}));

// The three lists this replaced are dropped, not converted.
chrome.runtime.onInstalled.addListener(() => chrome.storage.local.remove(AUTOFILL_OLD_LOG_KEYS).catch(() => {}));
